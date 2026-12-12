#![allow(dead_code)]

//! Minimal HTTP/1.1 client for exercising the fakes without `reqwest`.
//!
//! The testkit `Cargo.toml` is frozen and has no HTTP client dependency, so
//! the acceptance tests speak HTTP over `tokio::net::TcpStream` directly.

use std::collections::HashMap;
use std::net::SocketAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub struct Response {
    pub status: u16,
    pub headers: HashMap<String, String>,
    stream: TcpStream,
    buffer: Vec<u8>,
    sse_buffer: String,
    chunked: bool,
    remaining: Option<usize>,
    finished: bool,
}

pub async fn post(addr: SocketAddr, path: &str, headers: &[(&str, &str)], body: &str) -> Response {
    let mut stream = TcpStream::connect(addr)
        .await
        .unwrap_or_else(|error| panic!("connect to {addr}: {error}"));
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        request.push_str(name);
        request.push_str(": ");
        request.push_str(value);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream
        .write_all(request.as_bytes())
        .await
        .expect("write HTTP request");

    let mut response = Response {
        status: 0,
        headers: HashMap::new(),
        stream,
        buffer: Vec::new(),
        sse_buffer: String::new(),
        chunked: false,
        remaining: None,
        finished: false,
    };
    response.read_head().await;
    response
}

pub async fn post_json(addr: SocketAddr, path: &str, body: &str) -> Response {
    post(
        addr,
        path,
        &[
            ("content-type", "application/json"),
            ("accept", "text/event-stream"),
        ],
        body,
    )
    .await
}

pub async fn post_mcp(addr: SocketAddr, path: &str, body: &str) -> Response {
    post(
        addr,
        path,
        &[
            ("content-type", "application/json"),
            ("accept", "application/json, text/event-stream"),
            ("mcp-protocol-version", "2025-03-26"),
        ],
        body,
    )
    .await
}

pub fn endpoint(url: &str) -> (SocketAddr, String) {
    let rest = url.strip_prefix("http://").expect("http URL");
    let (authority, path) = rest.split_once('/').expect("URL path");
    (
        authority.parse().expect("socket address"),
        format!("/{path}"),
    )
}

impl Response {
    async fn read_head(&mut self) {
        let end = loop {
            if let Some(position) = find(&self.buffer, b"\r\n\r\n") {
                break position;
            }
            assert!(
                self.fill().await,
                "connection closed before the HTTP response headers"
            );
        };
        let head: Vec<u8> = self.buffer.drain(..end + 4).collect();
        let head = String::from_utf8_lossy(&head);
        let mut lines = head.split("\r\n");
        let status_line = lines.next().expect("status line");
        self.status = status_line
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .expect("numeric status code");
        for line in lines {
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                self.headers
                    .insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
            }
        }
        self.chunked = self
            .headers
            .get("transfer-encoding")
            .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"));
        self.remaining = self
            .headers
            .get("content-length")
            .and_then(|value| value.parse().ok());
    }

    async fn fill(&mut self) -> bool {
        let mut buffer = [0u8; 8192];
        match self.stream.read(&mut buffer).await {
            Ok(0) => false,
            Ok(read) => {
                self.buffer.extend_from_slice(&buffer[..read]);
                true
            }
            Err(error) => panic!("read HTTP response: {error}"),
        }
    }

    async fn take(&mut self, length: usize) -> Option<Vec<u8>> {
        while self.buffer.len() < length {
            if !self.fill().await {
                self.finished = true;
                return None;
            }
        }
        Some(self.buffer.drain(..length).collect())
    }

    async fn read_line(&mut self) -> Option<String> {
        loop {
            if let Some(position) = find(&self.buffer, b"\r\n") {
                let line: Vec<u8> = self.buffer.drain(..position + 2).collect();
                return Some(String::from_utf8_lossy(&line[..position]).into_owned());
            }
            if !self.fill().await {
                self.finished = true;
                return None;
            }
        }
    }

    pub async fn next_chunk(&mut self) -> Option<Vec<u8>> {
        if self.finished {
            return None;
        }
        if self.chunked {
            let line = self.read_line().await?;
            let size = line.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(size, 16)
                .unwrap_or_else(|_| panic!("invalid chunk size {size:?}"));
            if size == 0 {
                while let Some(trailer) = self.read_line().await {
                    if trailer.is_empty() {
                        break;
                    }
                }
                self.finished = true;
                return None;
            }
            let data = self.take(size).await.expect("chunk data");
            let terminator = self.take(2).await.expect("chunk terminator");
            assert_eq!(terminator, b"\r\n", "chunk must end with CRLF");
            Some(data)
        } else if let Some(remaining) = self.remaining {
            if remaining == 0 {
                self.finished = true;
                return None;
            }
            if self.buffer.is_empty() && !self.fill().await {
                self.finished = true;
                return None;
            }
            let take = remaining.min(self.buffer.len());
            let data = self.buffer.drain(..take).collect();
            self.remaining = Some(remaining - take);
            Some(data)
        } else {
            while self.fill().await {}
            self.finished = true;
            if self.buffer.is_empty() {
                None
            } else {
                Some(std::mem::take(&mut self.buffer))
            }
        }
    }

    pub async fn read_all(&mut self) -> Vec<u8> {
        let mut body = Vec::new();
        while let Some(chunk) = self.next_chunk().await {
            body.extend_from_slice(&chunk);
        }
        body
    }

    pub async fn text(&mut self) -> String {
        String::from_utf8_lossy(&self.read_all().await).into_owned()
    }

    pub async fn next_sse(&mut self) -> Option<String> {
        loop {
            if let Some((event, rest)) = split_event(&self.sse_buffer) {
                self.sse_buffer = rest;
                let data = sse_data(&event);
                if !data.is_empty() {
                    return Some(data);
                }
                continue;
            }
            match self.next_chunk().await {
                Some(chunk) => self.sse_buffer.push_str(&String::from_utf8_lossy(&chunk)),
                None => {
                    let rest = std::mem::take(&mut self.sse_buffer);
                    if rest.trim().is_empty() {
                        return None;
                    }
                    let data = sse_data(&rest);
                    if data.is_empty() {
                        return None;
                    }
                    return Some(data);
                }
            }
        }
    }

    pub async fn read_sse_all(&mut self) -> Vec<String> {
        let mut events = Vec::new();
        while let Some(event) = self.next_sse().await {
            events.push(event);
        }
        events
    }
}

fn sse_data(event: &str) -> String {
    event
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|line| line.strip_prefix(' ').unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n")
}

fn split_event(buffer: &str) -> Option<(String, String)> {
    let (position, separator) = if let Some(position) = buffer.find("\n\n") {
        (position, 2)
    } else {
        (buffer.find("\r\n\r\n")?, 4)
    };
    Some((
        buffer[..position].to_owned(),
        buffer[position + separator..].to_owned(),
    ))
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}
