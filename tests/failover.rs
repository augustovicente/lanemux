//! Failover on upstream rate limits: a 429 moves to the next candidate in the
//! mode's order instead of sleeping on its retry-after, and an all-429 pool
//! fails fast with every exhausted upstream listed.
//!
//! Every upstream here is a loopback fake; nothing touches a real provider.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::task::JoinHandle;

use common::{KEY, model, spawn, start_proxy};

const OK_BODY: &[u8] = br#"{"id":"chatcmpl-failover","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":2}}"#;

#[derive(Clone, Copy)]
enum Behaviour {
    Ok,
    Always429(u64),
}

#[derive(Clone)]
struct Upstream {
    models: Vec<Value>,
    calls: Arc<AtomicUsize>,
    behaviour: Behaviour,
}

impl Upstream {
    async fn spawn(
        models: Vec<Value>,
        behaviour: Behaviour,
    ) -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let upstream = Upstream {
            models,
            calls: calls.clone(),
            behaviour,
        };
        let app = Router::new()
            .route("/v1/models", get(models_handler))
            .route("/v1/chat/completions", post(chat_handler))
            .with_state(upstream);
        let (base, handle) = spawn(app).await;
        (base, calls, handle)
    }
}

async fn models_handler(State(upstream): State<Upstream>) -> Json<Value> {
    Json(json!({"data": upstream.models}))
}

async fn chat_handler(State(upstream): State<Upstream>) -> Response {
    upstream.calls.fetch_add(1, Ordering::SeqCst);
    match upstream.behaviour {
        Behaviour::Ok => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(OK_BODY))
            .expect("ok response"),
        Behaviour::Always429(seconds) => Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(header::RETRY_AFTER, seconds.to_string())
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"error":{"message":"rate limit reached","type":"rate_limit"}}"#,
            ))
            .expect("429 response"),
    }
}

fn config(first: &str, second: &str, max_attempts: u32) -> String {
    format!(
        r#"
[router]
default_mode = "free"
max_attempts = {max_attempts}

[providers.a]
base_url = "{first}/v1"
auth = {{ type = "none" }}
free = {{ kind = "pricing_zero" }}

[providers.b]
base_url = "{second}/v1"
auth = {{ type = "none" }}
free = {{ kind = "pricing_zero" }}
"#
    )
}

fn chat_request() -> Value {
    json!({
        "model": "free",
        "messages": [{"role": "user", "content": "hello"}],
        "max_tokens": 32,
        "stream": false
    })
}

async fn chat(proxy: &str) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&chat_request())
        .send()
        .await
        .expect("proxy request")
}

fn header(response: &reqwest::Response, name: &str) -> String {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

/// A 429 on the first provider switches to the second and the response says so.
#[tokio::test]
async fn a_429_switches_to_the_next_provider() {
    let (first, first_calls, _first) = Upstream::spawn(
        vec![model("a-model", 131_072, true, true)],
        Behaviour::Always429(3_600),
    )
    .await;
    let (second, second_calls, _second) =
        Upstream::spawn(vec![model("b-model", 131_072, true, true)], Behaviour::Ok).await;
    let (proxy, _proxy, _state) = start_proxy(&config(&first, &second, 3)).await;

    let started = Instant::now();
    let response = chat(&proxy).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "a retry-after must never be slept on"
    );

    assert_eq!(
        first_calls.load(Ordering::SeqCst),
        1,
        "the first provider is tried once"
    );
    assert_eq!(
        second_calls.load(Ordering::SeqCst),
        1,
        "the second provider serves it"
    );

    let decision = header(&response, "x-lanemux-decision");
    assert!(decision.starts_with("b/b-model"), "{decision}");
    assert!(decision.contains("failover"), "{decision}");
    assert_eq!(header(&response, "x-lanemux-failover"), "a/a-model");
}

/// A cooling provider is skipped on the next request, with no delay.
#[tokio::test]
async fn retry_after_cools_a_provider_down_without_sleeping() {
    let (first, first_calls, _first) = Upstream::spawn(
        vec![model("a-model", 131_072, true, true)],
        Behaviour::Always429(3_600),
    )
    .await;
    let (second, second_calls, _second) =
        Upstream::spawn(vec![model("b-model", 131_072, true, true)], Behaviour::Ok).await;
    let (proxy, _proxy, _state) = start_proxy(&config(&first, &second, 3)).await;

    let first_response = chat(&proxy).await;
    assert_eq!(first_response.status(), StatusCode::OK);

    let started = Instant::now();
    let second_response = chat(&proxy).await;
    assert_eq!(second_response.status(), StatusCode::OK);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "a cooling provider must be skipped, not waited for"
    );
    assert_eq!(
        first_calls.load(Ordering::SeqCst),
        1,
        "a cooling provider is not retried"
    );
    assert_eq!(second_calls.load(Ordering::SeqCst), 2);
}

/// Every candidate 429s: fail fast, list each upstream and its retry-after.
#[tokio::test]
async fn all_429_fails_fast_with_the_exhausted_list() {
    let (first, first_calls, _first) = Upstream::spawn(
        vec![model("a-model", 131_072, true, true)],
        Behaviour::Always429(120),
    )
    .await;
    let (second, second_calls, _second) = Upstream::spawn(
        vec![model("b-model", 131_072, true, true)],
        Behaviour::Always429(240),
    )
    .await;
    let (proxy, _proxy, _state) = start_proxy(&config(&first, &second, 3)).await;

    let started = Instant::now();
    let response = chat(&proxy).await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the pool must fail fast instead of sleeping on the retry-after"
    );
    assert_eq!(first_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        second_calls.load(Ordering::SeqCst),
        1,
        "the second provider must be tried before giving up"
    );
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(header(&response, "retry-after"), "120");

    let body: Value = response.json().await.expect("error json");
    let message = body["error"]["message"].as_str().expect("message");
    for expected in ["a/a-model", "b/b-model", "120s", "240s"] {
        assert!(message.contains(expected), "missing {expected}: {message}");
    }
    assert_eq!(body["error"]["code"], "upstreams_exhausted");
    let excluded = body["error"]["excluded"].to_string();
    assert!(
        excluded.contains("\"a\"") && excluded.contains("\"b\""),
        "{excluded}"
    );
}

/// Free mode keeps its meaning: a paid endpoint is never used as failover.
#[tokio::test]
async fn free_mode_never_fails_over_to_a_paid_model() {
    let (first, _first_calls, _first) = Upstream::spawn(
        vec![model("a-model", 131_072, true, true)],
        Behaviour::Always429(120),
    )
    .await;
    let (second, second_calls, _second) = Upstream::spawn(
        vec![model("paid-model", 131_072, false, true)],
        Behaviour::Ok,
    )
    .await;
    let (proxy, _proxy, _state) = start_proxy(&config(&first, &second, 3)).await;

    let response = chat(&proxy).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        second_calls.load(Ordering::SeqCst),
        0,
        "free mode must not spend a paid upstream"
    );
}
