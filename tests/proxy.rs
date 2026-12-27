mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde_json::{Value, json};

use common::{
    KEY, config_for, endless_stream, json_response, model, models_router, slow_stream, spawn, sse,
    start_proxy, wait_for,
};

const FIXED_BODY: &[u8] = br#"{"id":"chatcmpl-test", "object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1}}"#;

async fn fixed_chat() -> Response {
    json_response(Bytes::from_static(FIXED_BODY))
}

async fn models_standard() -> Json<Value> {
    Json(json!({
        "data": [model("fake-model", 131_072, true, true)]
    }))
}

/// 1. Non-stream passthrough is byte-identical to upstream.
#[tokio::test]
async fn non_stream_passthrough_is_byte_identical() {
    let upstream = models_router(vec![model("fake-model", 131_072, true, true)])
        .route("/v1/chat/completions", post(fixed_chat));
    let (upstream_base, _upstream) = spawn(upstream).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "acme/fake-model",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": false
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::OK);
    let decision = response
        .headers()
        .get("x-lanemux-decision")
        .expect("decision header")
        .to_str()
        .expect("header text")
        .to_owned();
    assert_eq!(decision, "acme/fake-model mode=pin score=1.000 why=pinned");

    let body = response.bytes().await.expect("response body");
    assert_eq!(&body[..], FIXED_BODY);
}

/// 2. Stream chunks reach the client before the upstream finishes.
#[tokio::test]
async fn stream_chunks_reach_the_client_before_upstream_finishes() {
    let gate = Arc::new(common::StreamGate::default());
    let upstream: Router<Arc<common::StreamGate>> = Router::new()
        .route("/v1/models", get(models_standard))
        .route("/v1/chat/completions", post(slow_stream));
    let (upstream_base, _upstream) = spawn(upstream.with_state(gate.clone())).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "acme/fake-model",
            "messages": [{"role": "user", "content": "stream"}],
            "stream": true
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );

    let mut body = response.bytes_stream();
    let first = tokio::time::timeout(Duration::from_secs(4), body.next())
        .await
        .expect("first chunk timed out")
        .expect("first chunk")
        .expect("first chunk bytes");
    assert!(String::from_utf8_lossy(&first).contains("\"n\":1"));
    assert!(
        !gate.finished.load(Ordering::SeqCst),
        "the proxy buffered the first chunk until the upstream finished"
    );

    gate.release.notify_one();

    let rest = tokio::time::timeout(Duration::from_secs(4), async {
        let mut collected = Vec::new();
        while let Some(chunk) = body.next().await {
            collected.extend_from_slice(&chunk.expect("later chunk"));
        }
        collected
    })
    .await
    .expect("stream did not finish");
    assert!(String::from_utf8_lossy(&rest).contains("[DONE]"));
    assert!(gate.finished.load(Ordering::SeqCst));
}

/// 3. Tool calls survive a round trip: request tools go upstream and the
/// upstream's `tool_calls` reach the client unchanged.
#[tokio::test]
async fn tool_calls_survive_the_round_trip() {
    let seen = Arc::new(Mutex::new(None::<Value>));

    async fn tool_chat(
        State(seen): State<Arc<Mutex<Option<Value>>>>,
        Json(body): Json<Value>,
    ) -> Response {
        *seen.lock().expect("seen lock") = Some(body);
        const SSE: &[u8] = b"data: {\"id\":\"chatcmpl-tool\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_time\",\"arguments\":\"{\\\"timezone\\\":\\\"UTC\\\"}\"}}]},\"finish_reason\":null}]}\n\ndata: [DONE]\n\n";
        sse(Body::from(Bytes::from_static(SSE)))
    }

    let upstream: Router<Arc<Mutex<Option<Value>>>> = Router::new()
        .route("/v1/models", get(models_standard))
        .route("/v1/chat/completions", post(tool_chat));
    let (upstream_base, _upstream) = spawn(upstream.with_state(seen.clone())).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let tools = json!([{
        "type": "function",
        "function": {
            "name": "get_time",
            "description": "Return the current time",
            "parameters": {"type": "object", "properties": {"timezone": {"type": "string"}}}
        }
    }]);

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "what time is it?"}],
            "tools": tools,
            "stream": true
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.bytes().await.expect("body");
    let text = String::from_utf8_lossy(&body);

    let data = text
        .lines()
        .find(|line| line.starts_with("data: {"))
        .expect("SSE data line")
        .trim_start_matches("data: ");
    let chunk: Value = serde_json::from_str(data).expect("SSE JSON");
    assert_eq!(
        chunk["choices"][0]["delta"]["tool_calls"][0]["function"]["name"],
        "get_time"
    );
    assert_eq!(
        chunk["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
        "{\"timezone\":\"UTC\"}"
    );

    let forwarded = seen
        .lock()
        .expect("seen lock")
        .clone()
        .expect("upstream saw the request");
    assert_eq!(forwarded["model"], "fake-model");
    assert_eq!(forwarded["tools"][0]["function"]["name"], "get_time");
}

/// 4. Client abort cancels the upstream request.
#[tokio::test]
async fn client_abort_cancels_the_upstream_request() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let upstream: Router<Arc<AtomicUsize>> = Router::new()
        .route("/v1/models", get(models_standard))
        .route("/v1/chat/completions", post(endless_stream));
    let (upstream_base, _upstream) = spawn(upstream.with_state(dropped.clone())).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "acme/slow-model",
            "messages": [{"role": "user", "content": "never ends"}],
            "stream": true
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.bytes_stream();
    let first = tokio::time::timeout(Duration::from_secs(4), body.next())
        .await
        .expect("first chunk timed out")
        .expect("first chunk");
    drop(first);
    drop(body);

    assert!(
        wait_for(&dropped, 1).await,
        "the fake upstream did not observe the client abort"
    );
}

/// 5. A literal key in config is rejected with the documented fix.
#[test]
fn literal_key_in_config_is_rejected() {
    let error = lanemux::config::Config::parse(
        r#"
        [providers.openrouter]
        base_url = "https://openrouter.ai/api/v1"
        auth = { type = "bearer", key = "sk-or-v1-this-is-a-literal-secret" }
        free = { kind = "pricing_zero" }
        "#,
    )
    .expect_err("literal key must fail");

    let message = error.to_string();
    assert!(message.contains("literal secret"), "{message}");
    assert!(message.contains("lanemux providers add"), "{message}");
    assert!(!message.contains("sk-or-v1-this-is-a-literal-secret"));
}

/// 5b. `free` mode cannot select a non-zero-price model, and the
/// `X-Lanemux-Mode` header overrides the default mode.
#[tokio::test]
async fn free_mode_rejects_paid_models_and_header_overrides_the_mode() {
    let paid = json!({
        "id": "a-paid-model",
        "context_length": 200_000,
        "pricing": {"prompt": "0.0000002", "completion": "0.0000002"},
        "supported_parameters": ["tools"]
    });
    let free = model("z-free-model", 200_000, true, true);
    let upstream = models_router(vec![paid, free]).route("/v1/chat/completions", post(fixed_chat));
    let (upstream_base, _upstream) = spawn(upstream).await;

    let config = format!(
        r#"
[router]
default_mode = "low"

[providers.acme]
base_url = "{upstream_base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "pricing_zero" }}
"#
    );
    let (proxy, _proxy, _state) = start_proxy(&config).await;
    let client = reqwest::Client::new();

    // The default mode is `low`, and this paid model fits its ceiling.
    let low_response = client
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .expect("low request");
    assert_eq!(low_response.status(), StatusCode::OK);
    let low_decision = low_response
        .headers()
        .get("x-lanemux-decision")
        .and_then(|value| value.to_str().ok())
        .expect("low decision")
        .to_owned();
    // `low` ranks by expected cost, so the free model wins even though the
    // paid model fits the ceiling.
    assert!(
        low_decision.starts_with("acme/z-free-model mode=low "),
        "{low_decision}"
    );

    // Overriding the mode to `free` must skip the paid model.
    let free_response = client
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .header("x-lanemux-mode", "free")
        .json(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .expect("free request");
    assert_eq!(free_response.status(), StatusCode::OK);
    let free_decision = free_response
        .headers()
        .get("x-lanemux-decision")
        .and_then(|value| value.to_str().ok())
        .expect("free decision")
        .to_owned();
    assert!(
        free_decision.starts_with("acme/z-free-model mode=free "),
        "{free_decision}"
    );

    // Explicit `free` model id with only a paid model must be a 503, not a
    // silent spend.
    let paid_only = models_router(vec![json!({
        "id": "paid-only",
        "context_length": 200_000,
        "pricing": {"prompt": "0.0000002", "completion": "0.0000002"},
        "supported_parameters": ["tools"]
    })])
    .route("/v1/chat/completions", post(fixed_chat));
    let (paid_only_base, _paid_only) = spawn(paid_only).await;
    let paid_only_config = format!(
        r#"
[router]
default_mode = "free"

[providers.acme]
base_url = "{paid_only_base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "pricing_zero" }}
"#
    );
    let (paid_only_proxy, _paid_only_proxy, _state) = start_proxy(&paid_only_config).await;
    let rejected = client
        .post(format!("{paid_only_proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "free",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .expect("paid-only request");
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = rejected.json().await.expect("JSON error");
    assert_eq!(body["error"]["code"], "no_eligible_model");
    assert!(
        body["error"]["message"]
            .as_str()
            .expect("message")
            .contains("mode `free`")
    );
}

/// 6. `auto` with no eligible model returns 503 listing every provider and why.
#[tokio::test]
async fn auto_with_no_eligible_model_returns_503_listing_providers() {
    let upstream = models_router(vec![
        model("paid-model", 200_000, false, true),
        model("tiny-model", 4_096, true, true),
    ]);
    let (upstream_base, _upstream) = spawn(upstream).await;
    let dead = common::dead_base_url().await;

    let config = format!(
        r#"
[router]
default_mode = "free"

[providers.a]
base_url = "{upstream_base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "pricing_zero" }}

[providers.dead]
base_url = "{dead}"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    );
    let (proxy, _proxy, _state) = start_proxy(&config).await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "needs tools and context"}]
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = response.json().await.expect("JSON error");
    assert_eq!(body["error"]["code"], "no_eligible_model");

    let excluded = body["error"]["excluded"]
        .as_array()
        .expect("excluded array");
    assert!(
        excluded
            .iter()
            .any(|entry| entry["provider"] == "a" && entry["models"].is_array()),
        "provider a must be listed with its excluded models: {excluded:?}"
    );
    assert!(
        excluded.iter().any(|entry| {
            entry["provider"] == "dead"
                && entry["why"]
                    .as_str()
                    .is_some_and(|why| why.contains("unreachable"))
        }),
        "dead provider must be listed with a reason: {excluded:?}"
    );

    let message = body["error"]["message"].as_str().expect("error message");
    assert!(message.contains("a/paid-model"), "{message}");
    assert!(message.contains("a/tiny-model"), "{message}");
    assert!(message.contains("dead"), "{message}");
}

/// 7. A pinned model on a dead upstream maps to a clear error, not a panic.
#[tokio::test]
async fn pinned_model_on_a_dead_upstream_returns_a_clear_error() {
    let dead = common::dead_base_url().await;
    let (proxy, _proxy, _state) =
        start_proxy(&config_for("dead", &dead, r#"{ kind = "all" }"#)).await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "dead/model-x",
            "messages": [{"role": "user", "content": "hello"}]
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        response
            .headers()
            .get("x-lanemux-decision")
            .and_then(|value| value.to_str().ok()),
        Some("dead/model-x mode=pin score=1.000 why=pinned")
    );

    let body: Value = response.json().await.expect("JSON error");
    assert_eq!(body["error"]["code"], "upstream_network_error");
    let message = body["error"]["message"].as_str().expect("error message");
    assert!(message.contains("dead/model-x"), "{message}");
}

/// 8. A provider added purely by config is routable, through the same path a
/// preset uses. This is ADR-004's proof.
#[tokio::test]
async fn provider_added_only_by_config_is_routable() {
    assert!(
        lanemux::presets::get("acme").is_none(),
        "the test provider must not be a preset"
    );

    async fn custom_chat() -> Response {
        json_response(Bytes::from_static(
            br#"{"id":"chatcmpl-custom","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"from acme"},"finish_reason":"stop"}]}"#,
        ))
    }

    let upstream = models_router(vec![model("custom-model", 131_072, true, true)])
        .route("/v1/chat/completions", post(custom_chat));
    let (upstream_base, _upstream) = spawn(upstream).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "auto",
            "messages": [{"role": "user", "content": "hello"}]
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::OK);
    let decision = response
        .headers()
        .get("x-lanemux-decision")
        .expect("decision header")
        .to_str()
        .expect("header text");
    assert!(
        decision.starts_with("acme/custom-model "),
        "unexpected decision: {decision}"
    );
    let body: Value = response.json().await.expect("JSON body");
    assert_eq!(body["choices"][0]["message"]["content"], "from acme");
}

/// Extra coverage for the other two routes and local auth.
#[tokio::test]
async fn models_and_admin_routes_are_authenticated() {
    let upstream = models_router(vec![model("fake-model", 131_072, true, true)]);
    let (upstream_base, _upstream) = spawn(upstream).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;
    let client = reqwest::Client::new();

    let unauthorized = client
        .get(format!("{proxy}/models"))
        .send()
        .await
        .expect("unauthenticated request");
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let models: Value = client
        .get(format!("{proxy}/models"))
        .bearer_auth(KEY)
        .send()
        .await
        .expect("models request")
        .json()
        .await
        .expect("models JSON");
    let ids = models["data"]
        .as_array()
        .expect("model list")
        .iter()
        .filter_map(|entry| entry["id"].as_str())
        .collect::<Vec<_>>();
    for virtual_id in [
        "auto",
        "free",
        "free-fast",
        "free-smart",
        "free-long",
        "free-vision",
        "low",
        "low-fast",
        "low-smart",
        "low-long",
        "low-vision",
    ] {
        assert!(ids.contains(&virtual_id), "missing {virtual_id}: {ids:?}");
    }
    assert!(ids.contains(&"acme/fake-model"), "missing pin: {ids:?}");

    let root = proxy.trim_end_matches("/v1");

    let health: Value = client
        .get(format!("{root}/_system/health"))
        .bearer_auth(KEY)
        .send()
        .await
        .expect("health request")
        .json()
        .await
        .expect("health JSON");
    assert_eq!(health["providers"][0]["id"], "acme");
    assert_eq!(health["providers"][0]["reachable"], true);

    let catalog: Value = client
        .get(format!("{root}/_system/catalog"))
        .bearer_auth(KEY)
        .send()
        .await
        .expect("catalog request")
        .json()
        .await
        .expect("catalog JSON");
    assert_eq!(catalog["models"][0]["pinned_id"], "acme/fake-model");
    assert_eq!(catalog["models"][0]["free"], true);
    assert_eq!(catalog["models"][0]["capabilities"]["tools"], true);
}

/// 14. Zen's nested model shape reaches the router: a free request with only
/// the `opencode` preset configured picks a parsed free model when it is
/// explicitly allowlisted (opencode is metered/quota-limited by default).
#[tokio::test]
async fn free_mode_routes_to_a_zen_free_model_when_only_opencode_is_configured() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/zen_models.json")).expect("zen fixture");
    let models = fixture["data"].as_array().cloned().unwrap_or_default();
    let upstream = models_router(models).route("/v1/chat/completions", post(fixed_chat));
    let (upstream_base, _upstream) = spawn(upstream).await;

    let config = format!(
        r#"
[router]
default_mode = "free"
# opencode is metered/quota-limited for free mode by default; allow explicitly.
free_metered_allow = ["opencode/*"]

[providers.opencode]
preset = "opencode"
base_url = "{upstream_base}/v1"
"#
    );
    // SAFETY: this variable is only read by the preset under test.
    unsafe { std::env::set_var("OPENCODE_API_KEY", "zen-test-key-1234") };
    let started = start_proxy(&config).await;
    unsafe { std::env::remove_var("OPENCODE_API_KEY") };
    let (proxy, _proxy, state) = started;

    let catalog = state.catalog();
    let provider = catalog.provider("opencode").expect("opencode status");
    assert_eq!(provider.model_count, 4);
    assert_eq!(provider.free_count, 3);
    assert!(provider.error.is_none(), "{:?}", provider.error);

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "free",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .expect("free request");
    assert_eq!(response.status(), StatusCode::OK);
    let decision = response
        .headers()
        .get("x-lanemux-decision")
        .expect("decision header")
        .to_str()
        .expect("decision text")
        .to_owned();
    assert!(decision.starts_with("opencode/"), "{decision}");
    assert!(
        decision.contains("deepseek-v4.1-flash-free") || decision.contains("mimo-v2.6-flash-free"),
        "{decision}"
    );

    let pin = decision.split(' ').next().expect("pinned id");
    let model_id = pin.trim_start_matches("opencode/");
    let endpoint = catalog
        .endpoint("opencode", model_id)
        .expect("chosen endpoint");
    assert_eq!(endpoint.model.context_length, Some(200_000));
    assert_eq!(endpoint.model.max_output_tokens, Some(32_000));
    assert!(endpoint.model.capabilities.tools);
    assert_eq!(
        endpoint.price.map(|price| price.pricing),
        Some(lanemux::model::Pricing {
            prompt: 0.0,
            completion: 0.0
        })
    );
}

// ---- M11: wrapper artefacts never reach the caller ----------------------

const WRAPPED_BODY: &[u8] = br#"{"id":"chatcmpl-wrapped","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"<final_answer>first, unsent</final_answer><final_answer>the settled answer</final_answer>"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":4}}"#;

async fn wrapped_chat() -> Response {
    json_response(Bytes::from_static(WRAPPED_BODY))
}

async fn wrapped_stream() -> Response {
    let chunks = vec![
        Ok::<_, std::io::Error>(Bytes::from_static(
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"<final_\"}}]}\n\n",
        )),
        Ok(Bytes::from_static(
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer>the settled answer</final_answer>\"}}]}\n\n",
        )),
        Ok(Bytes::from_static(
            b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":4}}\n\n",
        )),
        Ok(Bytes::from_static(b"data: [DONE]\n\n")),
    ];
    sse(Body::from_stream(futures_util::stream::iter(chunks)))
}

#[tokio::test]
async fn wrapper_tags_are_stripped_from_non_streamed_replies() {
    let upstream = models_router(vec![model("fake-model", 131_072, true, true)])
        .route("/v1/chat/completions", post(wrapped_chat));
    let (upstream_base, _upstream) = spawn(upstream).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "acme/fake-model",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": false
        }))
        .send()
        .await
        .expect("proxy request");
    let body: Value = response.json().await.expect("json");
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "the settled answer"
    );
    assert_eq!(body["usage"]["completion_tokens"], 4);
}

#[tokio::test]
async fn wrapper_tags_are_stripped_from_streams_split_across_chunks() {
    let upstream = models_router(vec![model("fake-model", 131_072, true, true)])
        .route("/v1/chat/completions", post(wrapped_stream));
    let (upstream_base, _upstream) = spawn(upstream).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "acme/fake-model",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": true
        }))
        .send()
        .await
        .expect("proxy request");
    let text = response.text().await.expect("stream body");
    assert!(!text.contains("<final_"), "{text}");
    assert!(!text.contains("</final_answer>"), "{text}");
    assert!(text.contains("the settled answer"), "{text}");
    assert!(text.contains("\"usage\""), "{text}");
}

/// M12: a numeric request served by a non-reasoning model says so in the
/// response header, not only in the decision log.
#[tokio::test]
async fn a_numeric_request_without_a_reasoning_model_emits_a_warning_header() {
    let upstream = models_router(vec![model("plain-chat", 131_072, true, true)])
        .route("/v1/chat/completions", post(fixed_chat));
    let (upstream_base, _upstream) = spawn(upstream).await;
    let (proxy, _proxy, _state) = start_proxy(&config_for(
        "acme",
        &format!("{upstream_base}/v1"),
        r#"{ kind = "all" }"#,
    ))
    .await;

    let response = reqwest::Client::new()
        .post(format!("{proxy}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "free",
            "messages": [{
                "role": "user",
                "content": "Compare 12 USD per 100 contacts versus 15 USD per 90 contacts. Which is cheaper?"
            }],
            "stream": false
        }))
        .send()
        .await
        .expect("proxy request");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-lanemux-warning")
            .and_then(|value| value.to_str().ok()),
        Some("arithmetic-request-served-by-non-reasoning-model")
    );
    let decision = response
        .headers()
        .get("x-lanemux-decision")
        .and_then(|value| value.to_str().ok())
        .expect("decision header");
    assert!(
        decision.contains("numeric-heuristic,no-reasoning-capable"),
        "{decision}"
    );
}
