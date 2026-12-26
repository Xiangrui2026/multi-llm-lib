#![cfg(feature = "test-support")]

use multi_llm_lib::{
    Error, Event, Fallback, Input, Kind, Model, Options, Received, Thinking, Unsupported,
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    time::sleep,
};

const JSON: &str = r#"{"choices":[{"message":{"content":"yes"},"finish_reason":"stop"}]}"#;
const STOP: &str =
    "data: {\"choices\":[{\"delta\":{\"content\":\"yes\"},\"finish_reason\":\"stop\"}]}\n\n";
const KEY: &str = "test-key123";
struct Reply {
    code: u16,
    parts: Vec<String>,
    delay: Duration,
}
fn reply(code: u16, data: &str) -> Reply {
    Reply {
        code,
        parts: vec![data.into()],
        delay: Duration::ZERO,
    }
}
fn delayed(ms: u64, code: u16, data: &[&str]) -> Reply {
    Reply {
        code,
        parts: data.iter().map(|s| s.to_string()).collect(),
        delay: Duration::from_millis(ms),
    }
}
fn ok() -> Reply {
    reply(200, &format!("{STOP}data: [DONE]\n\n"))
}
struct Request {
    headers: String,
    body: Value,
}
struct Run {
    result: Result<Received, Error>,
    events: Vec<Event>,
    requests: Vec<Request>,
}

async fn run(provider: &str, options: Options, replies: Vec<Reply>) -> Run {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let mut replies = replies.into_iter();
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            while !raw.ends_with(b"\r\n\r\n") {
                raw.push(sock.read_u8().await.unwrap());
            }
            let headers = String::from_utf8(raw).unwrap().to_lowercase();
            let n = headers
                .lines()
                .find_map(|s| s.strip_prefix("content-length: "))
                .unwrap()
                .parse()
                .unwrap();
            let mut bytes = vec![0; n];
            sock.read_exact(&mut bytes).await.unwrap();
            tx.send(Request {
                headers,
                body: serde_json::from_slice(&bytes).unwrap(),
            })
            .unwrap();
            let r = replies
                .next()
                .unwrap_or_else(|| reply(500, "unexpected extra POST"));
            let head = format!(
                "HTTP/1.1 {} Test\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                r.code,
                r.parts.iter().map(String::len).sum::<usize>()
            );
            if sock.write_all(head.as_bytes()).await.is_err() {
                continue;
            }
            for data in r.parts {
                if !r.delay.is_zero() {
                    sleep(r.delay).await;
                }
                if sock.write_all(data.as_bytes()).await.is_err() {
                    break;
                }
            }
        }
    });
    let base = if matches!(provider, "custom" | "compatible") {
        "https://example.org/v1"
    } else {
        ""
    };
    let model = Model::new(provider, "fixture", KEY, base)
        .unwrap()
        .test_server(url.parse().unwrap());
    let mut events = vec![];
    let result = model
        .send("system", Input::text("hello"), &options, |e| {
            events.push(e);
            async {}
        })
        .await;
    task.abort();
    let mut requests = vec![];
    while let Ok(req) = rx.try_recv() {
        requests.push(req)
    }
    Run {
        result,
        events,
        requests,
    }
}

#[tokio::test]
async fn chat_auth_thinking_is_private_and_counted_as_utf8() {
    let frames = concat!(
        "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"秘密\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"reasoning\":\"abc\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"yes\"}}]}\n\ndata: [DONE]\n\n"
    );
    let r = run(
        "openai",
        Options::default().thinking(Thinking::High),
        vec![reply(200, frames)],
    )
    .await;
    assert_eq!(r.requests.len(), 1);
    let req = &r.requests[0];
    assert!(req.headers.contains("authorization: bearer test-key123"));
    assert!(req.headers.contains("cache-control: no-cache"));
    assert_eq!(req.body["reasoning_effort"], "high");
    assert!(
        r.events
            .iter()
            .any(|e| matches!(e, Event::Thinking { bytes: 9 }))
    );
    for secret in ["秘密", "abc", KEY] {
        assert!(!format!("{:?}", r.events).contains(secret));
    }
    assert_eq!(r.result.unwrap().text, "yes");
}

#[tokio::test]
async fn anthropic_headers_budget_and_thinking() {
    let frames = concat!(
        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"private\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"yes\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n"
    );
    let r = run(
        "anthropic",
        Options::default().thinking(Thinking::Budget(1234)),
        vec![reply(200, frames)],
    )
    .await;
    assert_eq!(r.requests.len(), 1);
    let req = &r.requests[0];
    assert!(req.headers.contains("x-api-key: test-key123"));
    assert!(req.headers.contains("anthropic-version: 2023-06-01"));
    assert!(!req.headers.contains("authorization:"));
    assert_eq!(
        req.body["thinking"],
        json!({"type":"enabled","budget_tokens":1234})
    );
    assert!(
        r.events
            .iter()
            .any(|e| matches!(e, Event::Thinking { bytes: 7 }))
    );
    assert!(!format!("{:?}", r.events).contains("private"));
    assert_eq!(r.result.unwrap().text, "yes");
    for n in [0, 1023, 2048, 2049] {
        let r = run(
            "anthropic",
            Options::default()
                .thinking(Thinking::Budget(n))
                .max_tokens(2048),
            vec![],
        )
        .await;
        assert!(r.requests.is_empty());
        assert_eq!(r.result.err().unwrap().kind, Kind::Configuration);
    }
}

#[tokio::test]
async fn deepseek_has_no_implicit_thinking_and_rejects_conflict_before_sending() {
    for level in [
        Thinking::Default,
        Thinking::Off,
        Thinking::Medium,
        Thinking::Budget(2048),
    ] {
        let options = Options::default().thinking(level);
        let r = run("deepseek", options.clone(), vec![ok()]).await;
        let req = &r.requests[0].body;
        assert_eq!(
            req["thinking"]["type"],
            match level {
                Thinking::Off => json!("disabled"),
                Thinking::Default => Value::Null,
                _ => json!("enabled"),
            }
        );
        let r = run(
            "deepseek",
            options.json_object().allow_fallback(Fallback::compatible()),
            vec![ok()],
        )
        .await;
        if matches!(level, Thinking::Default | Thinking::Off) {
            assert_eq!(r.requests[0].body["response_format"]["type"], "json_object");
            assert!(r.requests[0].body.get("thinking").is_none());
        } else {
            assert!(r.requests.is_empty());
            assert_eq!(r.result.err().unwrap().kind, Kind::Configuration);
        }
    }
}

#[tokio::test]
async fn passive_gateway_compatibility_is_not_resubmission() {
    for data in [JSON, STOP] {
        for passive in [false, true] {
            let opt = if passive {
                Options::default().allow_gateway_response()
            } else {
                Options::default()
            };
            let r = run("compatible", opt, vec![reply(200, data)]).await;
            assert_eq!(r.requests.len(), 1);
            if passive {
                let got = r.result.unwrap();
                assert_eq!(got.streamed, data == STOP);
                assert!(got.degraded.is_empty());
                assert_eq!(got.text, "yes");
            } else if data == JSON {
                assert_eq!(r.result.err().unwrap().kind, Kind::InvalidOutput);
            } else {
                assert!(r.result.is_err());
            }
        }
    }
    let data = r#"{"content":[{"type":"thinking","text":"private"},{"type":"text","text":"yes"}],"stop_reason":"end_turn"}"#;
    let r = run(
        "anthropic",
        Options::default().allow_gateway_response(),
        vec![reply(200, data)],
    )
    .await;
    assert_eq!(r.result.unwrap().text, "yes");
    assert!(!format!("{:?}", r.events).contains("private"));
}

fn full() -> Options {
    Options::default().thinking(Thinking::Low).json_object()
}
fn fallback() -> Options {
    full().allow_fallback(Fallback {
        strip_json_object: true,
        ..Fallback::compatible()
    })
}

#[tokio::test]
async fn bounded_diagnostics_and_strict_single_request() {
    for provider in ["openai", "compatible", "custom"] {
        for code in [400, 422, 501] {
            for (msg, feature) in [
                (
                    "Unsupported parameter: reasoning_effort",
                    Unsupported::Thinking,
                ),
                ("unknown field response_format", Unsupported::JsonObject),
                ("不支持流式输出", Unsupported::Streaming),
            ] {
                let data = json!({"error":{"message":format!("{msg} {KEY}")}}).to_string();
                let r = run(provider, full(), vec![reply(code, &data)]).await;
                assert_eq!(r.requests.len(), 1);
                let e = r.result.err().unwrap();
                assert_eq!(e.kind, Kind::Http(code));
                assert_eq!(e.unsupported(), Some(feature));
                assert!(!e.message.contains(KEY));
            }
        }
        let r = run(
            provider,
            fallback(),
            vec![reply(400, "maximum context length: unsupported stream")],
        )
        .await;
        assert_eq!(r.requests.len(), 1);
        let e = r.result.err().unwrap();
        assert!(e.can_split() && e.unsupported().is_none());
    }
}

#[tokio::test]
async fn strips_exactly_one_sent_feature_per_rejection() {
    let r = run(
        "compatible",
        fallback(),
        vec![
            reply(422, "unsupported reasoning_effort"),
            reply(400, "unsupported json_object"),
            reply(501, "stream not implemented"),
            reply(200, JSON),
        ],
    )
    .await;
    let expected = vec![
        Unsupported::Thinking,
        Unsupported::JsonObject,
        Unsupported::Streaming,
    ];
    assert_eq!(r.requests.len(), 4);
    let mut body = r.requests[0].body.clone();
    assert_eq!(body["reasoning_effort"], "low");
    assert_eq!(body["response_format"]["type"], "json_object");
    body.as_object_mut().unwrap().remove("reasoning_effort");
    assert_eq!(r.requests[1].body, body);
    body.as_object_mut().unwrap().remove("response_format");
    assert_eq!(r.requests[2].body, body);
    body["stream"] = json!(false);
    assert_eq!(r.requests[3].body, body);
    assert!(r.requests[3].headers.contains("accept: application/json"));
    let got = r.result.unwrap();
    assert!(!got.streamed);
    assert_eq!(got.degraded, expected);
    assert_eq!(
        r.events
            .iter()
            .filter_map(|e| if let Event::Degraded { feature } = e {
                Some(*feature)
            } else {
                None
            })
            .collect::<Vec<_>>(),
        expected
    );
    let r = run(
        "compatible",
        full().allow_fallback(Fallback::compatible()),
        vec![reply(422, "unknown parameter: response_format")],
    )
    .await;
    assert!(r.result.is_err());
    assert_eq!(r.requests.len(), 1);
}

#[tokio::test]
async fn non_rejections_must_never_trigger_replay() {
    for code in [
        301, 302, 307, 308, 401, 402, 403, 404, 408, 413, 429, 500, 502, 503, 504, 599,
    ] {
        let r = run(
            "openai",
            fallback(),
            vec![reply(code, "unsupported stream")],
        )
        .await;
        assert_eq!(r.requests.len(), 1);
        assert_eq!(r.result.err().unwrap().unsupported(), None);
    }
    for msg in [
        "upstream invalid",
        "unexpected downstream",
        "stream was accepted",
        "invalid model",
        "invalid model when streaming",
        "unsupported thinking or stream",
        "unsupported upstream connection",
        &format!("unsupported stream{}", " ".repeat(16384)),
    ] {
        let r = run("openai", fallback(), vec![reply(400, msg)]).await;
        assert_eq!(r.requests.len(), 1);
        assert_eq!(r.result.err().unwrap().unsupported(), None);
    }
    for bad in [
        "event: error\r\ndata: {\"description\":\"unsupported stream\"}\r\n\r\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
        "data: {\"choices\":[{\"finish_reason\":\"length\"}]}\n\n",
        "data: {\"choices\":[{\"finish_reason\":\"content_filter\"}]}\n\n",
        "data: {\"error\":\"stream unsupported\"}\n\n",
    ] {
        let r = run("openai", fallback(), vec![reply(200, bad)]).await;
        assert_eq!(r.requests.len(), 1);
        assert!(r.result.is_err());
    }
    let r = run(
        "openai",
        Options::default().allow_fallback(Fallback::compatible()),
        vec![reply(400, "unsupported thinking")],
    )
    .await;
    assert_eq!(r.requests.len(), 1);
    assert_eq!(r.result.err().unwrap().unsupported(), None);
    let r = run(
        "openai",
        fallback(),
        vec![
            reply(400, "unsupported thinking"),
            reply(400, "unsupported thinking"),
        ],
    )
    .await;
    assert_eq!(r.requests.len(), 2);
    assert_eq!(r.result.err().unwrap().unsupported(), None);
}

#[tokio::test]
async fn secret_echo_never_reaches_events_even_across_chunks() {
    let a = "data: {\"choices\":[{\"delta\":{\"content\":\"safe test-ke\"}}]}\n\n";
    let b = "data: {\"choices\":[{\"delta\":{\"content\":\"y123\"}}]}\n\ndata: [DONE]\n\n";
    for bad in [
        delayed(10, 200, &[a, b]),
        reply(200, &JSON.replace("yes", KEY)),
    ] {
        let r = run("openai", fallback().allow_gateway_response(), vec![bad]).await;
        assert_eq!(r.requests.len(), 1);
        let e = r.result.err().unwrap();
        assert_eq!(e.kind, Kind::InvalidOutput);
        assert!(!format!("{e:?}{:?}", r.events).contains("test-ke"));
        assert!(!r.events.iter().any(|e| matches!(e, Event::Received { .. })));
    }
}

#[tokio::test]
async fn deadlines_cover_rejections_chunks_and_keepalives() {
    let total = Duration::from_millis(450);
    let r = run(
        "openai",
        fallback().timeout(total),
        vec![
            delayed(275, 400, &["unsupported stream"]),
            delayed(275, 200, &[JSON]),
        ],
    )
    .await;
    assert_eq!(r.requests.len(), 2);
    assert_eq!(r.result.err().unwrap().kind, Kind::Transport);
    let r = run(
        "openai",
        fallback()
            .timeout(total)
            .idle_timeout(Duration::from_millis(225)),
        vec![delayed(90, 200, &[": ping\n\n"; 10])],
    )
    .await;
    assert!(r.result.err().unwrap().message.contains("超时"));
    assert_eq!(r.requests.len(), 1);
    let r = run(
        "openai",
        fallback().idle_timeout(Duration::from_millis(75)),
        vec![delayed(300, 400, &["unsupported stream"])],
    )
    .await;
    assert!(r.result.err().unwrap().message.contains("超时"));
    assert_eq!(r.requests.len(), 1);
}
