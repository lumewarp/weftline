use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use weftline::llm::OpenAiClient;
use weftline::ports::{LlmClient, LlmError};
use weftline::settings::{ModelSettings, Secret};
use weftline::types::{
    ChatMessage, ChatRequest, JsonObject, ModelToolCall, QualifiedTool, ToolSpec, Usage,
};

// ---------------------------------------------------------------- fake server

#[derive(Clone, Debug)]
struct CapturedRequest {
    headers: Vec<(String, String)>,
    body: String,
}

impl CapturedRequest {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).expect("captured request body should be valid JSON")
    }
}

enum Step {
    Write(Vec<u8>),
    Sleep(Duration),
    Notify(Arc<Notify>),
    Wait(Arc<Notify>),
    /// Drop the connection abruptly without clean shutdown.
    Abort,
}

type DynamicResponder = Box<dyn Fn(&CapturedRequest) -> Vec<u8> + Send + Sync>;

enum Handler {
    /// Read request, write exact bytes, then cleanly close.
    Raw(Vec<u8>),
    /// Read request, then execute scripted steps.
    Steps(Vec<Step>),
    /// Accept TCP connection, notify, and hang until released (for cancel/timeout tests).
    Hang {
        accepted: Arc<Notify>,
        release: Arc<Notify>,
    },
    /// Read request, inspect it dynamically, and return exact response bytes.
    Dynamic(DynamicResponder),
}

struct FakeServer {
    base_url: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    hits: Arc<AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl FakeServer {
    async fn start(handlers: Vec<Handler>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake server");
        let addr = listener.local_addr().expect("local addr");
        let base_url = format!("http://{addr}/v1");

        let queue = Arc::new(Mutex::new(VecDeque::from(handlers)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let hits = Arc::new(AtomicUsize::new(0));

        let reqs_clone = Arc::clone(&requests);
        let hits_clone = Arc::clone(&hits);

        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let handler = queue.lock().unwrap().pop_front();
                let Some(handler) = handler else {
                    break;
                };
                let reqs = Arc::clone(&reqs_clone);
                let hits = Arc::clone(&hits_clone);
                tokio::spawn(async move {
                    handle_conn(socket, handler, reqs, hits).await;
                });
            }
        });

        Self {
            base_url,
            requests,
            hits,
            _task: task,
        }
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn captured(&self) -> Vec<CapturedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

async fn handle_conn(
    mut socket: TcpStream,
    handler: Handler,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    hits: Arc<AtomicUsize>,
) {
    hits.fetch_add(1, Ordering::SeqCst);

    if let Handler::Hang { accepted, release } = handler {
        accepted.notify_one();
        release.notified().await;
        return;
    }

    let Some(req) = read_http_request(&mut socket).await else {
        return;
    };
    requests.lock().unwrap().push(req.clone());

    match handler {
        Handler::Raw(bytes) => {
            let _ = socket.write_all(&bytes).await;
            let _ = socket.flush().await;
            let _ = socket.shutdown().await;
        }
        Handler::Steps(steps) => {
            for step in steps {
                match step {
                    Step::Write(bytes) => {
                        if socket.write_all(&bytes).await.is_err() {
                            return;
                        }
                        if socket.flush().await.is_err() {
                            return;
                        }
                    }
                    Step::Sleep(dur) => tokio::time::sleep(dur).await,
                    Step::Notify(n) => n.notify_one(),
                    Step::Wait(n) => n.notified().await,
                    Step::Abort => {
                        drop(socket);
                        return;
                    }
                }
            }
            let _ = socket.shutdown().await;
        }
        Handler::Dynamic(func) => {
            let bytes = func(&req);
            let _ = socket.write_all(&bytes).await;
            let _ = socket.flush().await;
            let _ = socket.shutdown().await;
        }
        Handler::Hang { .. } => unreachable!(),
    }
}

async fn read_http_request(socket: &mut TcpStream) -> Option<CapturedRequest> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let head = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_owned();
            let val = v.trim().to_owned();
            if key.eq_ignore_ascii_case("content-length") {
                content_length = val.parse().unwrap_or(0);
            }
            headers.push((key, val));
        }
    }

    while buf.len() - header_end < content_length {
        let n = socket.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    let body = String::from_utf8_lossy(&buf[header_end..header_end + content_length]).into_owned();
    Some(CapturedRequest { headers, body })
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn sse_response(body: &str) -> Vec<u8> {
    format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{body}")
        .into_bytes()
}

fn http_response(status: &str, headers: &[(&str, &str)], body: &str) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 {status}\r\n");
    for (k, v) in headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ));
    out.into_bytes()
}

fn chunked_head() -> Vec<u8> {
    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
        .to_vec()
}

fn http_chunk(data: &[u8]) -> Vec<u8> {
    let mut out = format!("{:x}\r\n", data.len()).into_bytes();
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    out
}

fn http_chunk_end() -> Vec<u8> {
    b"0\r\n\r\n".to_vec()
}

fn make_settings(base_url: String) -> ModelSettings {
    ModelSettings {
        base_url,
        api_key: None,
        model: "test-model".to_owned(),
        echo_reasoning: false,
        vision: false,
        idle_timeout: Duration::from_secs(5),
        total_timeout: Duration::from_secs(15),
        max_retries: 3,
    }
}

fn make_client(settings: ModelSettings) -> OpenAiClient {
    let mut models = BTreeMap::new();
    models.insert("default".to_owned(), settings);
    OpenAiClient::new(models)
        .expect("build client")
        .with_retry_base_delay(Duration::from_millis(10))
}

fn simple_request() -> ChatRequest {
    ChatRequest {
        model: "default".to_owned(),
        messages: vec![ChatMessage::User("hello".to_owned())],
        tools: vec![],
    }
}

// ---------------------------------------------------------------- streaming & text

#[tokio::test]
async fn text_only_stream() {
    let sse = concat!(
        "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n",
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello, \"},\"finish_reason\":null}]}\n\n",
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world!\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let pieces = Arc::new(Mutex::new(Vec::<String>::new()));
    let pieces_cb = Arc::clone(&pieces);
    let reply = client
        .chat(
            simple_request(),
            &move |s| pieces_cb.lock().unwrap().push(s.to_owned()),
            &CancellationToken::new(),
        )
        .await
        .expect("chat ok");

    assert_eq!(reply.text.as_deref(), Some("Hello, world!"));
    assert!(reply.calls.is_empty());
    assert_eq!(*pieces.lock().unwrap(), vec!["Hello, ", "world!"]);
}

#[tokio::test]
async fn multibyte_utf8_split_across_tcp_writes() {
    // Frame containing 4-byte emoji and 3-byte CJK split mid-codepoint across writes.
    let frame = "data: {\"choices\":[{\"delta\":{\"content\":\"hi 😀中文\"}}]}\n\ndata: [DONE]\n\n";
    let bytes = frame.as_bytes();
    let emoji_start = frame.find('😀').unwrap();
    let split1 = emoji_start + 2; // middle of 4-byte 😀
    let split2 = frame.find('中').unwrap() + 1; // middle of 3-byte 中

    let server = FakeServer::start(vec![Handler::Steps(vec![
        Step::Write(chunked_head()),
        Step::Write(http_chunk(&bytes[..split1])),
        Step::Sleep(Duration::from_millis(5)),
        Step::Write(http_chunk(&bytes[split1..split2])),
        Step::Sleep(Duration::from_millis(5)),
        Step::Write(http_chunk(&bytes[split2..])),
        Step::Write(http_chunk_end()),
    ])])
    .await;

    let client = make_client(make_settings(server.base_url.clone()));
    let got = Arc::new(Mutex::new(String::new()));
    let got_cb = Arc::clone(&got);
    let reply = client
        .chat(
            simple_request(),
            &move |s| got_cb.lock().unwrap().push_str(s),
            &CancellationToken::new(),
        )
        .await
        .expect("chat ok");

    assert_eq!(reply.text.as_deref(), Some("hi 😀中文"));
    assert_eq!(*got.lock().unwrap(), "hi 😀中文");
}

#[tokio::test]
async fn crlf_cr_line_endings_and_multiline_data() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\r\n",
        "data: \"content\":\"alpha\"}}]}\r\n\r\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\" beta\"}}]}\r\r",
        "data: [DONE]\r\n\r\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(reply.text.as_deref(), Some("alpha beta"));
}

#[tokio::test]
async fn sse_comments_and_keepalive_events_ignored() {
    let sse = concat!(
        ": keepalive comment\n",
        "event: keepalive\n",
        "data: ping\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n",
        ": another comment\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(reply.text.as_deref(), Some("ok"));
}

// ---------------------------------------------------------------- tool-call merging

#[tokio::test]
async fn tool_call_split_across_three_chunks() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"city\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"Paris\\\"\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(
        reply.calls,
        vec![ModelToolCall {
            id: "call_1".to_owned(),
            name: "get_weather".to_owned(),
            arguments: r#"{"city":"Paris"}"#.to_owned(),
        }]
    );
}

#[tokio::test]
async fn parallel_tool_calls_interleaved_preserves_appearance_order() {
    // Also test non-zero first index appearing before index 0.
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"c_first\",\"function\":{\"name\":\"first\",\"arguments\":\"{\\\"x\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c_second\",\"function\":{\"name\":\"second\",\"arguments\":\"{\\\"y\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"function\":{\"arguments\":\"1}\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"2}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(
        reply.calls,
        vec![
            ModelToolCall {
                id: "c_first".to_owned(),
                name: "first".to_owned(),
                arguments: r#"{"x":1}"#.to_owned(),
            },
            ModelToolCall {
                id: "c_second".to_owned(),
                name: "second".to_owned(),
                arguments: r#"{"y":2}"#.to_owned(),
            },
        ]
    );
}

#[tokio::test]
async fn tool_call_empty_id_then_real_id() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"\",\"function\":{\"name\":\"search\",\"arguments\":\"{\\\"q\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_real\",\"function\":{\"arguments\":\"\\\"rust\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(reply.calls.len(), 1);
    assert_eq!(reply.calls[0].id, "call_real");
    assert_eq!(reply.calls[0].name, "search");
    assert_eq!(reply.calls[0].arguments, r#"{"q":"rust"}"#);
}

#[tokio::test]
async fn tool_call_no_index_stable_id_gemini_style() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"g1\",\"function\":{\"name\":\"a\",\"arguments\":\"{\\\"k\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"g2\",\"function\":{\"name\":\"b\",\"arguments\":\"{\\\"m\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"g1\",\"function\":{\"arguments\":\"1}\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"id\":\"g2\",\"function\":{\"arguments\":\"2}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(
        reply.calls,
        vec![
            ModelToolCall {
                id: "g1".to_owned(),
                name: "a".to_owned(),
                arguments: r#"{"k":1}"#.to_owned(),
            },
            ModelToolCall {
                id: "g2".to_owned(),
                name: "b".to_owned(),
                arguments: r#"{"m":2}"#.to_owned(),
            },
        ]
    );
}

#[tokio::test]
async fn tool_call_no_index_no_id_last_slot_and_new_name_splits() {
    let sse = concat!(
        // Call 1: name on first fragment, args split across two fragments.
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"name\":\"foo\",\"arguments\":\"{\\\"a\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"arguments\":\"1}\"}}]}}]}\n\n",
        // Call 2: different non-empty name starts a new call.
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"name\":\"bar\",\"arguments\":\"{\\\"b\\\":2}\"}}]}}]}\n\n",
        // Call 3: same name `bar` after call 2 is already complete starts a third call.
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"name\":\"bar\",\"arguments\":\"{\\\"b\\\":3}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(reply.calls.len(), 3);
    assert_eq!(reply.calls[0].id, "call_0");
    assert_eq!(reply.calls[0].name, "foo");
    assert_eq!(reply.calls[0].arguments, r#"{"a":1}"#);
    assert_eq!(reply.calls[1].id, "call_1");
    assert_eq!(reply.calls[1].name, "bar");
    assert_eq!(reply.calls[1].arguments, r#"{"b":2}"#);
    assert_eq!(reply.calls[2].id, "call_2");
    assert_eq!(reply.calls[2].name, "bar");
    assert_eq!(reply.calls[2].arguments, r#"{"b":3}"#);
}

#[tokio::test]
async fn tool_call_index_gap_vllm_style() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"c1\",\"function\":{\"name\":\"only\",\"arguments\":\"{\\\"ok\\\":true}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(
        reply.calls,
        vec![ModelToolCall {
            id: "c1".to_owned(),
            name: "only".to_owned(),
            arguments: r#"{"ok":true}"#.to_owned(),
        }]
    );
}

#[tokio::test]
async fn tool_call_repeated_id_name_and_duplicate_summary_chunk() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"{\\\"city\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"\\\"Paris\\\"}\"}}]}}]}\n\n",
        // Duplicate summary chunk repeating the full arguments:
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"{\\\"city\\\":\\\"Paris\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(
        reply.calls,
        vec![ModelToolCall {
            id: "call_1".to_owned(),
            name: "get_weather".to_owned(),
            arguments: r#"{"city":"Paris"}"#.to_owned(),
        }]
    );
}

#[tokio::test]
async fn tool_call_whole_in_one_chunk_and_finish_reason_stop() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c_one\",\"function\":{\"name\":\"ping\",\"arguments\":\"{\\\"n\\\":1}\"}}]},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    assert_eq!(reply.calls.len(), 1);
    assert_eq!(reply.calls[0].name, "ping");
    assert_eq!(reply.calls[0].arguments, r#"{"n":1}"#);
}

// ---------------------------------------------------------------- finish, EOF, usage, lenient parsing

#[tokio::test]
async fn clean_eof_without_done_and_null_finish_reason_succeeds_with_valid_json() {
    let sse = "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"f\",\"arguments\":\"{\\\"a\\\":1}\"}}]},\"finish_reason\":null}]}\n\n";
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("clean EOF with valid JSON should succeed");

    assert_eq!(reply.calls.len(), 1);
    assert_eq!(reply.calls[0].arguments, r#"{"a":1}"#);
}

#[tokio::test]
async fn missing_final_blank_line_truncates_arguments_and_fails() {
    // The second frame lacks its trailing blank line, so eventsource-stream discards it,
    // leaving truncated JSON with neither finish_reason nor [DONE].
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"f\",\"arguments\":\"{\\\"a\\\":\"}}]},\"finish_reason\":null}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"1}\"}}]},\"finish_reason\":null}]}",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("truncated arguments without finish_reason or [DONE] must fail");

    assert!(matches!(err, LlmError::Failed(_)), "got {err:?}");
}

#[tokio::test]
async fn finish_reason_length_with_tool_calls_fails() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"f\",\"arguments\":\"{\\\"a\\\":1}\"}}]},\"finish_reason\":\"length\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("finish_reason=length with tool calls must fail");

    assert!(matches!(err, LlmError::Failed(_)), "got {err:?}");
}

#[tokio::test]
async fn proper_finish_passes_invalid_json_unchanged_and_empty_args_become_object() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c_bad\",\"function\":{\"name\":\"bad\",\"arguments\":\"{not json\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"c_empty\",\"function\":{\"name\":\"empty\",\"arguments\":\"\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("proper finish should succeed");

    assert_eq!(reply.calls.len(), 2);
    assert_eq!(reply.calls[0].arguments, "{not json");
    assert_eq!(reply.calls[1].arguments, "{}");
}

#[tokio::test]
async fn unknown_finish_reason_and_extra_fields_ignored() {
    let sse = concat!(
        "data: {\"provider_meta\":{\"x\":1},\"choices\":[{\"delta\":{\"content\":\"hi\",\"extra_field\":42},\"finish_reason\":\"provider_custom_reason\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("unknown fields and finish_reason must not fail");

    assert_eq!(reply.text.as_deref(), Some("hi"));
}

#[tokio::test]
async fn usage_chunk_empty_choices_and_usage_only_stream() {
    let sse_with_usage = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":5,\"total_tokens\":17}}\n\n",
        "data: [DONE]\n\n",
    );
    let sse_usage_only = concat!(
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":0}}\n\n",
        "data: [DONE]\n\n",
    );
    let sse_no_usage = "data: {\"choices\":[{\"delta\":{\"content\":\"no usage\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";

    let server = FakeServer::start(vec![
        Handler::Raw(sse_response(sse_with_usage)),
        Handler::Raw(sse_response(sse_usage_only)),
        Handler::Raw(sse_response(sse_no_usage)),
    ])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));

    let r1 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        r1.usage,
        Some(Usage {
            prompt_tokens: Some(12),
            completion_tokens: Some(5),
            cached_tokens: None,
            reasoning_tokens: None,
        })
    );

    let r2 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(r2.text, None);
    assert!(r2.calls.is_empty());
    assert_eq!(
        r2.usage,
        Some(Usage {
            prompt_tokens: Some(3),
            completion_tokens: Some(0),
            cached_tokens: None,
            reasoning_tokens: None,
        })
    );

    let r3 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(r3.usage, None);
}

// ---------------------------------------------------------------- reasoning & request shape

#[tokio::test]
async fn reasoning_never_sent_to_on_text_and_echo_reasoning_controls_request() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think 1 \"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"reasoning\":\"think 2\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"visible\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );

    let server = FakeServer::start(vec![
        // Request 1: echo_reasoning = true -> must include reasoning_content.
        Handler::Dynamic(Box::new(|req| {
            let body = req.json();
            let assistant = &body["messages"][1];
            assert_eq!(assistant["reasoning_content"], json!("prior thought"));
            sse_response(sse)
        })),
        // Request 2: echo_reasoning = false (Mistral style) -> must omit reasoning_content.
        Handler::Dynamic(Box::new(|req| {
            let body = req.json();
            let assistant = &body["messages"][1];
            if assistant.get("reasoning_content").is_some() {
                return http_response(
                    "422 Unprocessable Entity",
                    &[("Content-Type", "application/json")],
                    r#"{"error":{"message":"extra field reasoning_content not permitted"}}"#,
                );
            }
            sse_response(sse)
        })),
    ])
    .await;

    let mut echo_settings = make_settings(server.base_url.clone());
    echo_settings.echo_reasoning = true;
    let no_echo_settings = make_settings(server.base_url.clone());

    let mut models = BTreeMap::new();
    models.insert("echo".to_owned(), echo_settings);
    models.insert("no_echo".to_owned(), no_echo_settings);
    let client = OpenAiClient::new(models).unwrap();

    let messages = vec![
        ChatMessage::User("hi".to_owned()),
        ChatMessage::Assistant {
            text: None,
            reasoning: Some("prior thought".to_owned()),
            calls: vec![ModelToolCall {
                id: "call_1".to_owned(),
                name: "t".to_owned(),
                arguments: "{}".to_owned(),
            }],
        },
        ChatMessage::Tool {
            call_id: "call_1".to_owned(),
            text: "ok".to_owned(),
        },
    ];

    let streamed = Arc::new(Mutex::new(String::new()));
    let streamed_cb = Arc::clone(&streamed);
    let reply = client
        .chat(
            ChatRequest {
                model: "echo".to_owned(),
                messages: messages.clone(),
                tools: vec![],
            },
            &move |s| streamed_cb.lock().unwrap().push_str(s),
            &CancellationToken::new(),
        )
        .await
        .expect("echo_reasoning=true ok");

    assert_eq!(reply.text.as_deref(), Some("visible"));
    assert_eq!(reply.reasoning.as_deref(), Some("think 1 think 2"));
    assert_eq!(*streamed.lock().unwrap(), "visible");

    let reply2 = client
        .chat(
            ChatRequest {
                model: "no_echo".to_owned(),
                messages,
                tools: vec![],
            },
            &|_| {},
            &CancellationToken::new(),
        )
        .await
        .expect("echo_reasoning=false ok");
    assert_eq!(reply2.text.as_deref(), Some("visible"));
}

#[tokio::test]
async fn tools_omitted_when_empty_and_present_when_non_empty() {
    let ok_sse = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let server = FakeServer::start(vec![
        Handler::Raw(sse_response(ok_sse)),
        Handler::Raw(sse_response(ok_sse)),
    ])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));

    client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap();

    let mut params = JsonObject::new();
    params.insert("type".to_owned(), json!("object"));
    client
        .chat(
            ChatRequest {
                model: "default".to_owned(),
                messages: vec![ChatMessage::User("hi".to_owned())],
                tools: vec![ToolSpec {
                    tool: QualifiedTool {
                        server: "music".to_owned(),
                        tool: "play".to_owned(),
                    },
                    wire_name: "music__play".to_owned(),
                    description: "Play a song".to_owned(),
                    parameters: params,
                }],
            },
            &|_| {},
            &CancellationToken::new(),
        )
        .await
        .unwrap();

    let captured = server.captured();
    assert_eq!(captured.len(), 2);
    assert!(
        captured[0].json().get("tools").is_none(),
        "empty tools must be omitted"
    );
    let tools = captured[1].json()["tools"].as_array().unwrap().clone();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["function"]["name"], json!("music__play"));
}

// ---------------------------------------------------------------- retries & HTTP errors

#[tokio::test]
async fn http_429_retry_after_seconds_and_date() {
    let ok_sse = "data: {\"choices\":[{\"delta\":{\"content\":\"recovered\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let past_date = (Utc::now() - chrono::Duration::seconds(2)).to_rfc2822();

    let server = FakeServer::start(vec![
        Handler::Raw(http_response(
            "429 Too Many Requests",
            &[
                ("Retry-After", "0.05"),
                ("Content-Type", "application/json"),
            ],
            r#"{"error":{"code":"rate_limit_exceeded","message":"slow down"}}"#,
        )),
        Handler::Raw(http_response(
            "429 Too Many Requests",
            &[
                ("Retry-After", &past_date),
                ("Content-Type", "application/json"),
            ],
            r#"{"error":{"code":"rate_limit_exceeded","message":"still busy"}}"#,
        )),
        Handler::Raw(sse_response(ok_sse)),
    ])
    .await;

    let client = make_client(make_settings(server.base_url.clone()));
    let start = Instant::now();
    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("should retry and succeed");

    assert_eq!(reply.text.as_deref(), Some("recovered"));
    assert_eq!(server.hits(), 3);
    assert!(
        start.elapsed() >= Duration::from_millis(40),
        "expected Retry-After delay to be honoured"
    );
}

#[tokio::test]
async fn http_429_quota_exhausted_not_retried() {
    let server = FakeServer::start(vec![Handler::Raw(http_response(
        "429 Too Many Requests",
        &[("Retry-After", "0"), ("Content-Type", "application/json")],
        r#"{"error":{"code":"insufficient_quota","message":"You exceeded your current quota"}}"#,
    ))])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));

    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("quota exhausted must fail");

    assert!(matches!(err, LlmError::Failed(ref m) if m.contains("429")));
    assert_eq!(server.hits(), 1, "must not retry quota exhaustion");
}

#[tokio::test]
async fn http_500_502_503_504_retried() {
    let ok_sse = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let server = FakeServer::start(vec![
        Handler::Raw(http_response(
            "503 Service Unavailable",
            &[("Retry-After", "0")],
            "overloaded",
        )),
        Handler::Raw(http_response("500 Internal Server Error", &[], "oops")),
        Handler::Raw(http_response("502 Bad Gateway", &[], "bad gw")),
        Handler::Raw(http_response("504 Gateway Timeout", &[], "timeout")),
        Handler::Raw(sse_response(ok_sse)),
    ])
    .await;

    let mut settings = make_settings(server.base_url.clone());
    settings.max_retries = 4;
    let client = make_client(settings);

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("should succeed after 5xx retries");
    assert_eq!(reply.text.as_deref(), Some("ok"));
    assert_eq!(server.hits(), 5);
}

#[tokio::test]
async fn http_400_context_too_long_mapped_and_not_retried() {
    let server = FakeServer::start(vec![
        Handler::Raw(http_response(
            "400 Bad Request",
            &[("Content-Type", "application/json")],
            r#"{"error":{"code":"context_length_exceeded","message":"too long"}}"#,
        )),
        Handler::Raw(http_response(
            "400 Bad Request",
            &[("Content-Type", "application/json")],
            r#"{"error":{"message":"This model's maximum context length is 8192 tokens."}}"#,
        )),
    ])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));

    let err1 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err1, LlmError::ContextTooLong(_)), "got {err1:?}");

    let err2 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err2, LlmError::ContextTooLong(_)), "got {err2:?}");

    assert_eq!(server.hits(), 2, "400 must never be retried");
}

#[tokio::test]
async fn http_400_orphan_and_missing_tool_response_surfaced_without_retry() {
    let server = FakeServer::start(vec![
        Handler::Raw(http_response(
            "400 Bad Request",
            &[("Content-Type", "application/json")],
            r#"{"error":{"message":"Invalid parameter: 'tool_call_id' of 'call_orphan' not found"}}"#,
        )),
        Handler::Raw(http_response(
            "400 Bad Request",
            &[("Content-Type", "application/json")],
            r#"{"error":{"message":"An assistant message with 'tool_calls' must be followed by tool messages: call_missing"}}"#,
        )),
    ])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));

    let err1 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err1, LlmError::Failed(ref m) if m.contains("call_orphan")));

    let err2 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err2, LlmError::Failed(ref m) if m.contains("call_missing")));
    assert_eq!(server.hits(), 2);
}

#[tokio::test]
async fn mid_stream_disconnect_before_delta_retries_and_after_delta_does_not() {
    let ok_sse = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";

    // Case 1: disconnect before any delta -> retries and succeeds.
    let server1 = FakeServer::start(vec![
        Handler::Steps(vec![Step::Write(chunked_head()), Step::Abort]),
        Handler::Raw(sse_response(ok_sse)),
    ])
    .await;
    let client1 = make_client(make_settings(server1.base_url.clone()));
    let reply = client1
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("disconnect before any delta should retry");
    assert_eq!(reply.text.as_deref(), Some("ok"));
    assert_eq!(server1.hits(), 2);

    // Case 2: disconnect after text delta -> NO retry.
    let server2 = FakeServer::start(vec![Handler::Steps(vec![
        Step::Write(chunked_head()),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
        )),
        Step::Abort,
    ])])
    .await;
    let client2 = make_client(make_settings(server2.base_url.clone()));
    let err = client2
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("disconnect after text delta must fail");
    assert!(matches!(err, LlmError::Failed(_)));
    assert_eq!(server2.hits(), 1);

    // Case 3: disconnect after reasoning delta -> NO retry.
    let server3 = FakeServer::start(vec![Handler::Steps(vec![
        Step::Write(chunked_head()),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"hmm\"}}]}\n\n",
        )),
        Step::Abort,
    ])])
    .await;
    let client3 = make_client(make_settings(server3.base_url.clone()));
    let err = client3
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("disconnect after reasoning delta must fail");
    assert!(matches!(err, LlmError::Failed(_)));
    assert_eq!(server3.hits(), 1);

    // Case 4: disconnect after tool fragment -> NO retry.
    let server4 = FakeServer::start(vec![Handler::Steps(vec![
        Step::Write(chunked_head()),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"f\",\"arguments\":\"{\"}}]}}]}\n\n",
        )),
        Step::Abort,
    ])])
    .await;
    let client4 = make_client(make_settings(server4.base_url.clone()));
    let err = client4
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("disconnect after tool fragment must fail");
    assert!(matches!(err, LlmError::Failed(_)));
    assert_eq!(server4.hits(), 1);
}

#[tokio::test]
async fn stream_that_ends_before_saying_anything_is_retried_not_an_empty_answer() {
    let role_only = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n";
    let ok_sse =
        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n";
    let server = FakeServer::start(vec![
        Handler::Raw(sse_response("")),
        Handler::Raw(sse_response(role_only)),
        Handler::Raw(sse_response(ok_sse)),
    ])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));
    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("an empty stream should be retried");
    assert_eq!(reply.text.as_deref(), Some("ok"));
    assert_eq!(server.hits(), 3);
}

#[tokio::test]
async fn non_sse_200_json_body_fails_clearly() {
    let server = FakeServer::start(vec![Handler::Raw(http_response(
        "200 OK",
        &[("Content-Type", "application/json")],
        r#"{"error":{"message":"gateway returned json instead of sse"}}"#,
    ))])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));

    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("200 application/json must fail");

    match err {
        LlmError::Failed(msg) => {
            assert!(
                msg.contains("text/event-stream") || msg.contains("not SSE"),
                "expected clear non-SSE message, got: {msg}"
            );
            assert!(msg.contains("gateway returned json"));
        }
        other => panic!("expected Failed, got {other:?}"),
    }
    assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn in_stream_error_object_fails_immediately() {
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
        "data: {\"error\":{\"code\":\"server_error\",\"message\":\"upstream exploded\"}}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("in-stream error must fail");

    assert!(
        matches!(err, LlmError::Failed(ref m) if m.contains("upstream exploded")),
        "got {err:?}"
    );
    assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn errors_never_leak_api_key_or_headers() {
    let secret_key = "sk-super-secret-api-key-12345";
    let server = FakeServer::start(vec![Handler::Raw(http_response(
        "401 Unauthorized",
        &[("Content-Type", "application/json")],
        r#"{"error":{"message":"invalid key"}}"#,
    ))])
    .await;

    let mut settings = make_settings(server.base_url.clone());
    settings.api_key = Some(Secret::new(secret_key));
    let client = make_client(settings);

    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap_err();

    let rendered = err.to_string();
    assert!(rendered.contains("401"), "got: {rendered}");
    assert!(rendered.contains("invalid key"), "got: {rendered}");
    assert!(!rendered.contains(secret_key), "API key leaked: {rendered}");
    assert!(
        !rendered.to_ascii_lowercase().contains("authorization"),
        "Authorization header leaked: {rendered}"
    );

    // Confirm the server actually received the Bearer header.
    let captured = server.captured();
    assert!(
        captured[0]
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("authorization")
                && v == &format!("Bearer {secret_key}"))
    );
}

// ---------------------------------------------------------------- cancel & timeouts

#[tokio::test]
async fn cancel_during_connect_or_headers() {
    let accepted = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let server = FakeServer::start(vec![Handler::Hang {
        accepted: Arc::clone(&accepted),
        release: Arc::clone(&release),
    }])
    .await;

    let client = make_client(make_settings(server.base_url.clone()));
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();

    tokio::spawn(async move {
        accepted.notified().await;
        cancel_trigger.cancel();
    });

    let start = Instant::now();
    let err = client
        .chat(simple_request(), &|_| {}, &cancel)
        .await
        .unwrap_err();
    release.notify_one();

    assert_eq!(err, LlmError::Cancelled);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "cancel should abort promptly"
    );
}

#[tokio::test]
async fn cancel_during_stream() {
    let sent_first = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let server = FakeServer::start(vec![Handler::Steps(vec![
        Step::Write(chunked_head()),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n",
        )),
        Step::Notify(Arc::clone(&sent_first)),
        Step::Wait(Arc::clone(&release)),
    ])])
    .await;

    let client = make_client(make_settings(server.base_url.clone()));
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();

    tokio::spawn(async move {
        sent_first.notified().await;
        cancel_trigger.cancel();
    });

    let start = Instant::now();
    let err = client
        .chat(simple_request(), &|_| {}, &cancel)
        .await
        .unwrap_err();
    release.notify_one();

    assert_eq!(err, LlmError::Cancelled);
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn cancel_during_backoff() {
    let server = FakeServer::start(vec![Handler::Raw(http_response(
        "429 Too Many Requests",
        &[("Retry-After", "5")],
        "slow down",
    ))])
    .await;

    let client = make_client(make_settings(server.base_url.clone()));
    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();

    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        cancel_trigger.cancel();
    });

    let start = Instant::now();
    let err = client
        .chat(simple_request(), &|_| {}, &cancel)
        .await
        .unwrap_err();

    assert_eq!(err, LlmError::Cancelled);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "cancel during 30s backoff must abort promptly"
    );
    assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn idle_timeout_triggers_on_silence_but_not_on_active_stream() {
    // 1. Silence longer than idle_timeout -> fails promptly.
    let release = Arc::new(Notify::new());
    let server1 = FakeServer::start(vec![Handler::Steps(vec![
        Step::Write(chunked_head()),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\n",
        )),
        Step::Wait(Arc::clone(&release)),
    ])])
    .await;

    let mut settings1 = make_settings(server1.base_url.clone());
    settings1.idle_timeout = Duration::from_millis(120);
    let client1 = make_client(settings1);

    let start = Instant::now();
    let err = client1
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("should hit idle timeout");
    release.notify_one();

    assert!(matches!(err, LlmError::Failed(ref m) if m.contains("idle timeout")));
    assert!(start.elapsed() < Duration::from_secs(2));

    // 2. Active stream sending chunks every 40ms for 200ms with idle_timeout=120ms -> succeeds!
    let server2 = FakeServer::start(vec![Handler::Steps(vec![
        Step::Write(chunked_head()),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"1\"}}]}\n\n",
        )),
        Step::Sleep(Duration::from_millis(40)),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"2\"}}]}\n\n",
        )),
        Step::Sleep(Duration::from_millis(40)),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"3\"}}]}\n\n",
        )),
        Step::Sleep(Duration::from_millis(40)),
        Step::Write(http_chunk(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"4\"}}]}\n\n",
        )),
        Step::Sleep(Duration::from_millis(40)),
        Step::Write(http_chunk(b"data: [DONE]\n\n")),
        Step::Write(http_chunk_end()),
    ])])
    .await;

    let mut settings2 = make_settings(server2.base_url.clone());
    settings2.idle_timeout = Duration::from_millis(120);
    let client2 = make_client(settings2);

    let reply = client2
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("active stream must not hit idle timeout");
    assert_eq!(reply.text.as_deref(), Some("1234"));
}

#[tokio::test]
async fn total_timeout_covers_all_attempts() {
    let server = FakeServer::start(vec![
        Handler::Raw(http_response(
            "429 Too Many Requests",
            &[("Retry-After", "0.2")],
            "busy",
        )),
        Handler::Raw(http_response(
            "429 Too Many Requests",
            &[("Retry-After", "0.2")],
            "busy",
        )),
    ])
    .await;

    let mut settings = make_settings(server.base_url.clone());
    settings.total_timeout = Duration::from_millis(100);
    settings.max_retries = 3;
    let client = make_client(settings);

    let start = Instant::now();
    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("must fail on total_timeout");

    assert!(matches!(err, LlmError::Failed(ref m) if m.contains("total timeout")));
    assert!(start.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn connect_error_retries_and_fails() {
    // Bind and immediately drop a listener to get a refused port.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let mut settings = make_settings(format!("http://{addr}/v1"));
    settings.max_retries = 2;
    let client = make_client(settings);

    let err = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect_err("closed port must fail");

    assert!(
        matches!(err, LlmError::Failed(ref m) if m.contains("3 attempt(s)")),
        "expected 3 attempts (1 + 2 retries), got: {err:?}"
    );
}

#[tokio::test]
async fn tool_call_index_minus_one_means_no_index() {
    let sse = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":-1,\"id\":\"c1\",\"function\":{\"name\":\"a\",\"arguments\":\"{\\\"k\\\":\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":-1,\"function\":{\"arguments\":\"1}\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":-1,\"id\":\"c2\",\"function\":{\"name\":\"a\",\"arguments\":\"{\\\"k\\\":2}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let server = FakeServer::start(vec![Handler::Raw(sse_response(sse))]).await;
    let client = make_client(make_settings(server.base_url.clone()));

    let reply = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .expect("chat ok");

    let calls: Vec<_> = reply
        .calls
        .iter()
        .map(|c| (c.id.as_str(), c.name.as_str(), c.arguments.as_str()))
        .collect();
    assert_eq!(
        calls,
        [("c1", "a", r#"{"k":1}"#), ("c2", "a", r#"{"k":2}"#)]
    );
}

#[tokio::test]
async fn usage_details_cached_reasoning_zero_vs_null_and_missing() {
    let sse_full = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":25,\"prompt_tokens_details\":{\"cached_tokens\":40,\"audio_tokens\":0},\"completion_tokens_details\":{\"reasoning_tokens\":10}}}\n\n",
        "data: [DONE]\n\n",
    );
    let sse_zeros_and_nulls = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"b\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":null,\"prompt_tokens_details\":{\"cached_tokens\":0},\"completion_tokens_details\":{\"reasoning_tokens\":null}}}\n\n",
        "data: [DONE]\n\n",
    );
    let sse_null_details = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"c\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens_details\":null,\"completion_tokens_details\":null}}\n\n",
        "data: [DONE]\n\n",
    );

    let server = FakeServer::start(vec![
        Handler::Raw(sse_response(sse_full)),
        Handler::Raw(sse_response(sse_zeros_and_nulls)),
        Handler::Raw(sse_response(sse_null_details)),
    ])
    .await;
    let client = make_client(make_settings(server.base_url.clone()));

    let r1 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        r1.usage,
        Some(Usage {
            prompt_tokens: Some(100),
            completion_tokens: Some(25),
            cached_tokens: Some(40),
            reasoning_tokens: Some(10),
        })
    );

    let r2 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        r2.usage,
        Some(Usage {
            prompt_tokens: Some(0),
            completion_tokens: None,
            cached_tokens: Some(0),
            reasoning_tokens: None,
        })
    );

    let r3 = client
        .chat(simple_request(), &|_| {}, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        r3.usage,
        Some(Usage {
            prompt_tokens: None,
            completion_tokens: None,
            cached_tokens: None,
            reasoning_tokens: None,
        })
    );
}
