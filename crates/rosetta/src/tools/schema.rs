//! JSON Schema stripping for bound parameters and `wire_name` validation.
//!
//! `bind` is a security boundary: every bound parameter (including `Omit`) must
//! be removed from the schema the model sees. If a parameter does not exist in
//! the schema or cannot be removed with certainty, the tool is refused rather
//! than offered with a partially stripped schema.

use std::collections::{BTreeMap, BTreeSet};

use crate::settings::Bind;
use crate::types::{JsonObject, QualifiedTool};

/// Why a tool's schema could not be stripped safely for its `bind` rules.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaStripError {
    #[error("schema contains unsupported top-level keyword `{0}` that prevents certain stripping")]
    UncertainTopLevel(&'static str),
    #[error("schema `{0}` must be a JSON object")]
    ExpectedObject(&'static str),
    #[error("schema `{0}` must be a JSON array")]
    ExpectedArray(&'static str),
    #[error(
        "schema `{combinator}` branch {index} contains unsupported keyword `{keyword}` that prevents certain stripping"
    )]
    UncertainBranch {
        combinator: &'static str,
        index: usize,
        keyword: &'static str,
    },
    #[error("schema `{combinator}` branch {index} must be a JSON object")]
    BranchNotObject {
        combinator: &'static str,
        index: usize,
    },
    #[error("bound parameter `{0}` does not exist in tool schema")]
    MissingBoundParam(String),
}

const UNCERTAIN_TOP_LEVEL_KEYWORDS: &[&str] = &[
    "$ref",
    "$dynamicRef",
    "patternProperties",
    "dependencies",
    "dependentSchemas",
    "if",
    "then",
    "else",
    "not",
];

const UNCERTAIN_BRANCH_KEYWORDS: &[&str] = &[
    "$ref",
    "$dynamicRef",
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "if",
    "then",
    "else",
    "patternProperties",
    "dependencies",
    "dependentSchemas",
];

const COMBINATORS: &[&str] = &["allOf", "anyOf", "oneOf"];

/// Strips every key in `bind` (including `Omit`) from `schema`.
///
/// Removes bound keys from `properties`, `required`, and `dependentRequired` at
/// the top level and inside each branch of top-level `allOf`/`anyOf`/`oneOf`,
/// and drops whole-object `default` and `examples`, which may name them.
/// Fails if any bound key is not present in `properties` or if the schema uses
/// constructs (such as top-level `$ref` or nested combinators) that prevent
/// removing bound keys with certainty.
pub(crate) fn strip_bound_parameters(
    schema: &JsonObject,
    bind: &BTreeMap<String, Bind>,
) -> Result<JsonObject, SchemaStripError> {
    let mut out = schema.clone();
    if bind.is_empty() {
        return Ok(out);
    }

    for &kw in UNCERTAIN_TOP_LEVEL_KEYWORDS {
        if out.contains_key(kw) {
            return Err(SchemaStripError::UncertainTopLevel(kw));
        }
    }

    let mut found = BTreeSet::new();
    strip_object_fields(&mut out, bind, &mut found)?;

    for &combinator in COMBINATORS {
        let Some(value) = out.get_mut(combinator) else {
            continue;
        };
        let Some(branches) = value.as_array_mut() else {
            return Err(SchemaStripError::ExpectedArray(combinator));
        };
        for (index, branch) in branches.iter_mut().enumerate() {
            let Some(branch_obj) = branch.as_object_mut() else {
                return Err(SchemaStripError::BranchNotObject { combinator, index });
            };
            for &kw in UNCERTAIN_BRANCH_KEYWORDS {
                if branch_obj.contains_key(kw) {
                    return Err(SchemaStripError::UncertainBranch {
                        combinator,
                        index,
                        keyword: kw,
                    });
                }
            }
            strip_object_fields(branch_obj, bind, &mut found)?;
        }
    }

    for key in bind.keys() {
        if !found.contains(key) {
            return Err(SchemaStripError::MissingBoundParam(key.clone()));
        }
    }

    Ok(out)
}

fn strip_object_fields(
    obj: &mut JsonObject,
    bind: &BTreeMap<String, Bind>,
    found: &mut BTreeSet<String>,
) -> Result<(), SchemaStripError> {
    obj.remove("default");
    obj.remove("examples");

    if let Some(props_val) = obj.get_mut("properties") {
        let Some(props) = props_val.as_object_mut() else {
            return Err(SchemaStripError::ExpectedObject("properties"));
        };
        for key in bind.keys() {
            if props.remove(key).is_some() {
                found.insert(key.clone());
            }
        }
    }

    if let Some(req_val) = obj.get_mut("required") {
        let Some(req) = req_val.as_array_mut() else {
            return Err(SchemaStripError::ExpectedArray("required"));
        };
        req.retain(|v| v.as_str().is_none_or(|s| !bind.contains_key(s)));
    }

    if let Some(dep_val) = obj.get_mut("dependentRequired") {
        let Some(deps) = dep_val.as_object_mut() else {
            return Err(SchemaStripError::ExpectedObject("dependentRequired"));
        };
        for key in bind.keys() {
            deps.remove(key);
        }
        for req_list in deps.values_mut() {
            if let Some(arr) = req_list.as_array_mut() {
                arr.retain(|v| v.as_str().is_none_or(|s| !bind.contains_key(s)));
            }
        }
    }

    Ok(())
}

/// Formats `server__tool` and validates `^[a-zA-Z0-9_-]{1,64}$`.
pub(crate) fn wire_name_for(tool: &QualifiedTool) -> Option<String> {
    let name = format!("{}__{}", tool.server, tool.tool);
    if is_valid_wire_name(&name) {
        Some(name)
    } else {
        None
    }
}

pub(crate) fn is_valid_wire_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
