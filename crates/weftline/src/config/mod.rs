//! Loads and validates YAML into [`crate::settings::Settings`].
//!
//! [`parse`] expands `${NAME}` and `${NAME:-default}` only inside string
//! values, after the document has been parsed. A token therefore cannot change
//! the shape of the YAML it appears in.

mod raw;
mod validate;

use std::fmt;
use std::path::Path;

use yaml_serde::Value;

use crate::settings::Settings;

use raw::RawConfig;

/// One validation failure, addressed by its location in the configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigProblem {
    /// Dotted path such as `plugins.discord.token`.
    pub path: String,
    pub message: String,
}

impl fmt::Display for ConfigProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}

/// Every problem found in one configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    problems: Vec<ConfigProblem>,
}

impl ConfigError {
    /// All problems, in the order they were found.
    pub fn problems(&self) -> &[ConfigProblem] {
        &self.problems
    }

    fn new(problems: Vec<ConfigProblem>) -> Self {
        debug_assert!(!problems.is_empty(), "an error needs at least one problem");
        Self { problems }
    }

    fn one(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(vec![ConfigProblem {
            path: path.into(),
            message: message.into(),
        }])
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, problem) in self.problems.iter().enumerate() {
            if index > 0 {
                f.write_str("\n")?;
            }
            write!(f, "{problem}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ConfigError {}

/// Reads `path` and validates it.
///
/// `database` and agent prompts are resolved relative to the file's directory.
pub fn load(path: &Path) -> Result<Settings, ConfigError> {
    let text = std::fs::read_to_string(path).map_err(|error| {
        ConfigError::one("config", format!("cannot read {}: {error}", path.display()))
    })?;
    let base_dir = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    parse(&text, base_dir, &|name| std::env::var(name).ok())
}

/// Validates `text` with `base_dir` as the root for relative paths.
///
/// The environment is read through `env`, never through the process
/// environment, so tests can control expansion.
pub fn parse(
    text: &str,
    base_dir: &Path,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Settings, ConfigError> {
    let mut problems = Vec::new();
    let mut value: Value = match yaml_serde::from_str(text) {
        Ok(value) => value,
        Err(error) => {
            return Err(ConfigError::one(
                "config",
                format!("invalid YAML: {}", redact(&error.to_string())),
            ));
        }
    };
    if matches!(value, Value::Null) {
        value = Value::Mapping(Default::default());
    }
    expand_value(&mut value, "", env, &mut problems);
    let raw: RawConfig = match yaml_serde::from_value(value) {
        Ok(raw) => raw,
        Err(error) => {
            problems.push(ConfigProblem {
                path: "config".to_owned(),
                message: format!("invalid configuration: {}", redact(&error.to_string())),
            });
            return Err(ConfigError::new(problems));
        }
    };
    let (settings, validation) = validate::validate(&raw, base_dir);
    problems.extend(validation);
    if problems.is_empty() {
        Ok(settings)
    } else {
        Err(ConfigError::new(problems))
    }
}

fn expand_value(
    value: &mut Value,
    path: &str,
    env: &dyn Fn(&str) -> Option<String>,
    problems: &mut Vec<ConfigProblem>,
) {
    match value {
        Value::String(text) => *text = expand_string(text, path, env, problems),
        Value::Sequence(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                expand_value(item, &join(path, &index.to_string()), env, problems);
            }
        }
        Value::Mapping(map) => {
            for (key, item) in map.iter_mut() {
                let key = key.as_str().unwrap_or("<non-string>");
                expand_value(item, &join(path, key), env, problems);
            }
        }
        Value::Tagged(tagged) => expand_value(&mut tagged.value, path, env, problems),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn expand_string(
    text: &str,
    path: &str,
    env: &dyn Fn(&str) -> Option<String>,
    problems: &mut Vec<ConfigProblem>,
) -> String {
    if !text.contains('$') {
        return text.to_owned();
    }
    let mut result = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(index) = rest.find('$') {
        result.push_str(&rest[..index]);
        let tail = &rest[index + 1..];
        if let Some(rest_after) = tail.strip_prefix('$') {
            result.push('$');
            rest = rest_after;
            continue;
        }
        if let Some(inner) = tail.strip_prefix('{') {
            if let Some(end) = inner.find('}') {
                let expression = &inner[..end];
                rest = &inner[end + 1..];
                result.push_str(&expand_expression(expression, path, env, problems));
                continue;
            }
            problems.push(ConfigProblem {
                path: path.to_owned(),
                message: "has an unterminated `${` reference".to_owned(),
            });
            result.push('$');
            rest = tail;
            continue;
        }
        result.push('$');
        rest = tail;
    }
    result.push_str(rest);
    result
}

fn expand_expression(
    expression: &str,
    path: &str,
    env: &dyn Fn(&str) -> Option<String>,
    problems: &mut Vec<ConfigProblem>,
) -> String {
    let (name, default) = match expression.split_once(":-") {
        Some((name, default)) => (name, Some(default)),
        None => (expression, None),
    };
    if !is_env_name(name) {
        problems.push(ConfigProblem {
            path: path.to_owned(),
            message: "has an invalid environment variable reference".to_owned(),
        });
        return String::new();
    }
    match env(name) {
        Some(value) if default.is_none() || !value.is_empty() => value,
        _ => match default {
            Some(default) => default.to_owned(),
            None => {
                problems.push(ConfigProblem {
                    path: path.to_owned(),
                    message: format!("environment variable {name} is not set"),
                });
                String::new()
            }
        },
    }
}

fn is_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

fn join(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

/// Removes quoted payloads from a deserializer message. Those payloads can be
/// the configured value, which may be a secret or an expanded environment
/// variable; the surrounding message and its location stay readable.
fn redact(message: &str) -> String {
    let preserve_names = message.starts_with("unknown field ")
        || message.starts_with("missing field ")
        || message.starts_with("duplicate field ");
    let mut result = String::with_capacity(message.len());
    let mut chars = message.chars().peekable();
    let mut quote = None;
    while let Some(ch) = chars.next() {
        match quote {
            Some(delimiter) => {
                if delimiter == '"' && ch == '\\' {
                    chars.next();
                } else if ch == delimiter {
                    if delimiter == '\'' && chars.peek() == Some(&'\'') {
                        chars.next();
                    } else {
                        quote = None;
                        result.push(ch);
                    }
                }
            }
            None => {
                if ch == '`' && preserve_names {
                    result.push(ch);
                } else if matches!(ch, '"' | '\'' | '`') {
                    quote = Some(ch);
                    result.push(ch);
                    result.push_str("***");
                } else {
                    result.push(ch);
                }
            }
        }
    }
    result
}
