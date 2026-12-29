mod common;

// M4 setup/doctor/admission tests. Fake home, fake upstream and a recording
// command runner: no real service, Keychain, or network.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router as AxumRouter};
use serde_json::{Value, json};

use lanemux::admission::Evidence;
use lanemux::catalog::{self, AdmissionStatus};
use lanemux::clock::{Clock, ManualClock};
use lanemux::config::Config;
use lanemux::model::{Capabilities, UpstreamModel};
use lanemux::pricing::PriceBook;
use lanemux::provider::{HttpProvider, Provider, build_client};
use lanemux::quality::QualityTable;
use lanemux::router::Router;
use lanemux::setup::{
    AdmitOptions, CLIENT_KEY_ENV, CommandOutput, CommandRunner, DetectedAuth, DetectedProvider,
    InitOptions, SetupEnv, client_key_path, ensure_client_key, install_service, load_client_key,
    mask_key, patch_opencode_client_text, render_plist, run_admit, run_doctor, run_init, smoke,
    verify,
};
use lanemux::spec::{AuthStrategy, FreeRule, Limits, ProviderSpec};

const NOW: i64 = 1_767_225_600_000;

#[derive(Default)]
struct FakeRunner {
    calls: Mutex<Vec<(String, Vec<String>)>>,
    gh_token: Mutex<Option<String>>,
    launchctl: Mutex<Option<CommandOutput>>,
    systemctl: Mutex<Option<CommandOutput>>,
    journalctl: Mutex<Option<CommandOutput>>,
}

impl CommandRunner for FakeRunner {
    fn run(
        &self,
        program: &str,
        args: &[String],
        _stdin: Option<&str>,
    ) -> Result<CommandOutput, String> {
        self.calls
            .lock()
            .expect("calls")
            .push((program.to_owned(), args.to_vec()));
        if program == "gh" {
            if let Some(token) = self.gh_token.lock().expect("gh").as_ref() {
                return Ok(CommandOutput {
                    status: 0,
                    stdout: token.clone(),
                    stderr: String::new(),
                });
            }
            return Ok(CommandOutput {
                status: 1,
                stdout: String::new(),
                stderr: "not signed in".to_owned(),
            });
        }
        let canned = match program {
            "launchctl" => self.launchctl.lock().expect("launchctl").clone(),
            "systemctl" => self.systemctl.lock().expect("systemctl").clone(),
            "journalctl" => self.journalctl.lock().expect("journalctl").clone(),
            _ => None,
        };
        if let Some(output) = canned {
            return Ok(output);
        }
        Ok(CommandOutput {
            status: 0,
            stdout: String::new(),
            stderr: String::new(),
        })
    }
}

fn unique_home(tag: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("test-tmp")
        .join("m4");
    let index = COUNTER.fetch_add(1, Ordering::SeqCst);
    let home = root.join(format!("{tag}-{}-{index}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).expect("fake home");
    home
}

fn setup_env(home: &Path) -> (SetupEnv, Arc<FakeRunner>) {
    let runner = Arc::new(FakeRunner::default());
    let dead = "http://127.0.0.1:9/v1".to_owned();
    let local_urls = ["ollama", "lmstudio", "vllm", "llamacpp"]
        .into_iter()
        .map(|name| (name.to_owned(), dead.clone()))
        .collect();
    let env = SetupEnv {
        home: home.to_path_buf(),
        env: HashMap::new(),
        runner: runner.clone(),
        client: build_client().expect("client"),
        clock: Arc::new(ManualClock::new(NOW)) as Arc<dyn Clock>,
        base_urls: HashMap::new(),
        local_urls,
        commands_enabled: false,
        interactive: false,
        lanemux_bin: PathBuf::from("/usr/local/bin/lanemux"),
        config_path: home.join(".config/lanemux/lanemux.toml"),
        state_dir: home.join(".local/state/lanemux"),
    };
    (env, runner)
}

fn write_auth_store(home: &Path, entries: &[(&str, &str)]) {
    let path = home.join(".local/share/opencode/auth.json");
    std::fs::create_dir_all(path.parent().expect("parent")).expect("auth dir");
    let mut map = serde_json::Map::new();
    for (id, key) in entries {
        map.insert((*id).to_owned(), json!({"type": "api", "key": key}));
    }
    std::fs::write(
        path,
        serde_json::to_string_pretty(&Value::Object(map)).expect("json"),
    )
    .expect("auth write");
}

fn fake_model() -> Value {
    json!({
        "id": "free-glm",
        "context_length": 131_072,
        "max_output_tokens": 4096,
        "pricing": {"prompt": "0", "completion": "0"},
        "supported_parameters": ["tools", "response_format"]
    })
}

async fn fake_models() -> Json<Value> {
    Json(json!({"data": [fake_model()]}))
}

async fn fake_chat(Json(body): Json<Value>) -> Json<Value> {
    let has_tools = body.get("tools").is_some();
    let wants_json = body.get("response_format").is_some();
    if has_tools {
        Json(json!({
            "id": "chatcmpl-probe",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_probe",
                        "type": "function",
                        "function": {"name": "get_time", "arguments": "{\"timezone\":\"UTC\"}"}
                    }]
                },
                "finish_reason": "tool_calls"
            }]
        }))
    } else if wants_json {
        Json(json!({
            "id": "chatcmpl-probe",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "{\"ok\":true}"},
                "finish_reason": "stop"
            }]
        }))
    } else {
        Json(json!({
            "id": "chatcmpl-probe",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "ready"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 3, "completion_tokens": 1}
        }))
    }
}

async fn malformed_tools_chat(Json(body): Json<Value>) -> Json<Value> {
    if body.get("tools").is_some() {
        return Json(json!({
            "id": "chatcmpl-probe",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_probe",
                        "type": "function",
                        "function": {"name": "get_time", "arguments": "{not-json"}
                    }]
                },
                "finish_reason": "tool_calls"
            }]
        }));
    }
    fake_chat(Json(body)).await
}

#[derive(Default)]
struct RateLimitState {
    calls: AtomicUsize,
}

async fn limited_models() -> Json<Value> {
    let models = (0..5)
        .map(|index| {
            json!({
                "id": format!("free-glm-{index}"),
                "context_length": 131_072,
                "max_output_tokens": 4096,
                "pricing": {"prompt": "0", "completion": "0"},
                "supported_parameters": ["tools", "response_format"]
            })
        })
        .collect::<Vec<_>>();
    Json(json!({"data": models}))
}

async fn limited_chat(State(state): State<Arc<RateLimitState>>) -> Response {
    state.calls.fetch_add(1, Ordering::SeqCst);
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header("retry-after", "42")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            r#"{"error":{"message":"temporarily rate-limited upstream"}}"#,
        ))
        .expect("429 response")
}

async fn fake_upstream(malformed: bool) -> (String, tokio::task::JoinHandle<()>) {
    let tags = || async { Json(json!({"models": []})) };
    let router = if malformed {
        AxumRouter::new()
            .route("/v1/models", get(fake_models))
            .route("/api/tags", get(tags))
            .route("/v1/chat/completions", post(malformed_tools_chat))
    } else {
        AxumRouter::new()
            .route("/v1/models", get(fake_models))
            .route("/api/tags", get(tags))
            .route("/v1/chat/completions", post(fake_chat))
    };
    common::spawn(router).await
}

async fn status_upstream(status: u16) -> (String, tokio::task::JoinHandle<()>) {
    let handler = move || async move {
        axum::response::Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(format!(
                r#"{{"error":{{"message":"upstream said {status}"}}}}"#
            )))
            .expect("status response")
    };
    let router = AxumRouter::new().route("/v1/models", get(handler));
    common::spawn(router).await
}

/// 1. Detection reuses auth.json and never prints the key.
#[tokio::test]
async fn detection_reuses_auth_store_and_masks_keys() {
    let home = unique_home("detect");
    let (upstream, _upstream) = fake_upstream(false).await;
    write_auth_store(
        &home,
        &[
            ("openrouter", "sk-or-v1-super-secret-1234"),
            ("opencode", "opencode-secret-abcd"),
            ("opencode-go", "opencode-go-secret-wxyz"),
        ],
    );
    let (mut env, _runner) = setup_env(&home);
    for id in ["openrouter", "opencode", "opencode-go"] {
        env.base_urls
            .insert(id.to_owned(), format!("{upstream}/v1"));
    }
    let report = lanemux::setup::detect(&env, &[]).await;
    assert_eq!(report.providers.len(), 3, "{:?}", report.notes);
    for provider in &report.providers {
        let masked = provider.masked_key().expect("key");
        assert!(masked.starts_with('…'), "{masked}");
        assert_eq!(masked.chars().count(), 5);
        let rendered = format!("{provider:?}");
        assert!(!rendered.contains("super-secret"), "{rendered}");
        assert!(!rendered.contains("opencode-secret"), "{rendered}");
    }
    assert_eq!(mask_key("sk-or-v1-super-secret-1234"), "…1234");
}

/// Environment keys are detected, and an existing OpenCode base URL is reused.
#[tokio::test]
async fn env_keys_and_opencode_base_urls_are_detected() {
    let home = unique_home("envdetect");
    write_opencode(
        &home,
        r#"{"providers": {"openrouter": {"options": {"baseURL": "http://opencode.invalid/v1"}}}}"#,
    );
    let (mut env, _runner) = setup_env(&home);
    env.env.insert(
        "OPENROUTER_API_KEY".to_owned(),
        "sk-or-v1-env-secret-7777".to_owned(),
    );
    let report = lanemux::setup::detect(&env, &[]).await;
    let provider = report
        .providers
        .iter()
        .find(|provider| provider.id == "openrouter")
        .expect("env provider");
    assert_eq!(provider.source, "env:OPENROUTER_API_KEY");
    assert_eq!(provider.base_url, "http://opencode.invalid/v1");
    assert_eq!(provider.masked_key().as_deref(), Some("…7777"));
}

/// A 429 during admission is inconclusive, not a permanent failure, and it
/// stops the sweep instead of spraying the provider.
#[tokio::test]
async fn rate_limited_admission_is_unproven_and_stops_the_sweep() {
    let home = unique_home("ratelimit");
    let models = Arc::new(
        (0..5)
            .map(|index| {
                json!({
                    "id": format!("free-{index}"),
                    "context_length": 131_072,
                    "pricing": {"prompt": "0", "completion": "0"},
                    "supported_parameters": ["tools", "response_format"]
                })
            })
            .collect::<Vec<_>>(),
    );
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = AxumRouter::new()
        .route(
            "/v1/models",
            get({
                let models = models.clone();
                move || {
                    let models = models.clone();
                    async move { Json(json!({"data": *models})) }
                }
            }),
        )
        .route(
            "/v1/chat/completions",
            post({
                let calls = calls.clone();
                move || {
                    let calls = calls.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        axum::response::Response::builder()
                            .status(429)
                            .header("retry-after", "1")
                            .header("content-type", "application/json")
                            .body(axum::body::Body::from(
                                r#"{"error":{"message":"temporarily rate-limited upstream"}}"#,
                            ))
                            .expect("429")
                    }
                }
            }),
        );
    let (upstream, _upstream) = common::spawn(app).await;
    let (env, _runner) = setup_env(&home);
    let config = format!(
        r#"
[router]
default_mode = "free"

[providers.acme]
base_url = "{upstream}/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    );
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("dir");
    std::fs::write(&env.config_path, config).expect("config");
    let options = AdmitOptions {
        provider: None,
        all: true,
        dry_run: false,
        config_path: Some(env.config_path.clone()),
    };
    let outcomes = run_admit(&env, &options).await.expect("admit");
    assert!(outcomes >= 1);
    assert!(
        calls.load(Ordering::SeqCst) <= 2,
        "the sweep must stop after the first 429, calls={}",
        calls.load(Ordering::SeqCst)
    );

    let records = lanemux::store::load_evidence(&env.db_path()).expect("evidence");
    assert!(!records.is_empty());
    assert!(records.iter().all(|record| record.status == "inconclusive"));
    assert!(records.iter().all(|record| !record.passed));

    let evidence = Evidence::from_records(records);
    let spec = ProviderSpec {
        id: "acme".to_owned(),
        base_url: format!("{upstream}/v1"),
        auth: AuthStrategy::None,
        free: FreeRule::All,
        limits: Limits::default(),
        headers: Default::default(),
        pricing: Default::default(),
        metered: false,
        direct_token_fallback: false,
        manual_models: Vec::new(),
    };
    let provider: Arc<dyn Provider> =
        Arc::new(HttpProvider::new(spec, build_client().expect("client")));
    let providers = vec![provider];
    let mut catalog = catalog::discover(
        &providers,
        std::time::Duration::from_secs(5),
        &PriceBook::default(),
    )
    .await;
    lanemux::catalog::apply_evidence(&mut catalog, &evidence, true);
    assert!(catalog.endpoints.iter().all(|endpoint| matches!(
        endpoint.admission,
        lanemux::catalog::AdmissionStatus::Unproven(_)
    )));

    let router = Router::configured(
        vec![
            lanemux::mode::Mode::free(),
            lanemux::mode::Mode::low(),
            lanemux::mode::Mode::best(),
        ],
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    );
    let body = json!({"messages":[{"role":"user","content":"hello"}],"max_tokens":16});
    let request = router.request("free", None, &body).expect("request");
    let decision = router
        .choose_with(&request, &catalog, &lanemux::router::OpenState)
        .expect("an unproven model is still eligible");
    assert!(decision.why.contains(&"unproven".to_owned()));
}

/// 1 + 2. A 429 is inconclusive, never failed, and stops the sweep.
#[tokio::test]
async fn rate_limits_are_unproven_and_stop_the_sweep() {
    let state = Arc::new(RateLimitState::default());
    let upstream: AxumRouter<Arc<RateLimitState>> = AxumRouter::new()
        .route("/v1/models", get(limited_models))
        .route("/v1/chat/completions", post(limited_chat));
    let (upstream_base, _upstream) = common::spawn(upstream.with_state(state.clone())).await;
    let home = unique_home("rate-limit");
    let (env, _runner) = setup_env(&home);
    let config = format!(
        r#"
[providers.acme]
base_url = "{upstream_base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    );
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("dir");
    std::fs::write(&env.config_path, config).expect("config");

    let options = AdmitOptions {
        provider: None,
        all: true,
        dry_run: false,
        config_path: Some(env.config_path.clone()),
    };
    run_admit(&env, &options).await.expect("admit");

    let records = lanemux::store::load_evidence(&env.db_path()).expect("evidence");
    assert!(!records.is_empty());
    assert!(
        records.iter().all(|record| record.status == "inconclusive"),
        "{records:?}"
    );
    assert!(records.iter().all(|record| !record.passed), "{records:?}");
    let calls = state.calls.load(Ordering::SeqCst);
    assert!(
        calls <= 2,
        "sweep should stop after the first 429s, got {calls} calls"
    );
}

/// 5 + 6. A JSONC fixture keeps comments and order; the emitted block is V2.
#[test]
fn jsonc_patching_is_surgical_and_the_block_is_v2() {
    let fixture = r#"{
  // hand-maintained, keep this comment
  "model": "openai/gpt-5",
  "providers": {
    "zeta": { "package": "@zeta/provider" },
    /* keep the odd order */
    "alpha": { "settings": { "baseURL": "http://alpha.invalid/v1" } }
  },
  "theme": "dark"
}
"#;
    let patched = lanemux::setup::patch_opencode_client_text(fixture)
        .expect("patch")
        .expect("changed");
    assert!(patched.contains("hand-maintained, keep this comment"));
    assert!(patched.contains("keep the odd order"));
    assert!(
        patched.find("\"model\"").expect("model")
            < patched.find("\"providers\"").expect("providers")
    );
    assert!(patched.find("\"zeta\"").expect("zeta") < patched.find("\"alpha\"").expect("alpha"));
    assert!(patched.contains("\"package\": \"@opencode/ai/providers/openai-compatible\""));
    assert!(patched.contains("\"settings\": {"));
    assert!(!patched.contains("\"env\""));
    assert!(!patched.contains("\"npm\""));

    // Everything outside the inserted block is byte-identical.
    let old = fixture.as_bytes();
    let new = patched.as_bytes();
    let mut prefix = 0;
    while prefix < old.len() && prefix < new.len() && old[prefix] == new[prefix] {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < old.len().saturating_sub(prefix)
        && suffix < new.len().saturating_sub(prefix)
        && old[old.len() - 1 - suffix] == new[new.len() - 1 - suffix]
    {
        suffix += 1;
    }
    assert_eq!(&old[..prefix], &new[..prefix]);
    assert_eq!(&old[old.len() - suffix..], &new[new.len() - suffix..]);
    let inserted = &patched[prefix..new.len() - suffix];
    assert!(inserted.contains("\"lanemux\""), "{inserted}");
    assert!(
        lanemux::setup::patch_opencode_client_text(&patched)
            .expect("second patch")
            .is_none(),
        "the second patch must be a no-op"
    );
}

/// OpenCode V2 block, inserted surgically: comments and unusual key order
/// survive byte-for-byte.
#[test]
fn opencode_patch_is_surgical_and_v2() {
    let fixture = r#"{
  // top comment, do not reorder
  "model": "openrouter/auto",
  "providers": {
    "zeta": {"package": "zeta-provider"},
    // keep alpha exactly where it is
    "alpha": {"settings": {"baseURL": "http://alpha.invalid/v1"}}
  },
  "theme": "dark"
}
"#;
    let patched = patch_opencode_client_text(fixture)
        .expect("patch")
        .expect("inserted");
    assert!(patched.contains("// top comment, do not reorder"));
    assert!(patched.contains("// keep alpha exactly where it is"));
    assert!(patched.contains("zeta-provider"));
    assert!(patched.contains("\"model\": \"openrouter/auto\""));
    assert!(patched.contains("\"theme\": \"dark\""));
    assert!(patched.contains("\"name\": \"Lanemux\""));
    assert!(!patched.contains("\"env\""));
    assert!(!patched.contains("\"LANEMUX_KEY\""));
    assert!(patched.contains("\"package\": \"@opencode/ai/providers/openai-compatible\""));
    assert!(patched.contains("\"settings\""));
    assert!(patched.contains("http://127.0.0.1:8787/v1"));
    assert!(!patched.contains("\"npm\""));
    assert!(!patched.contains("\"options\""));

    // Everything outside the inserted block is the original byte string.
    let prefix = fixture
        .bytes()
        .zip(patched.bytes())
        .take_while(|(left, right)| left == right)
        .count();
    let suffix = fixture
        .bytes()
        .rev()
        .zip(patched.bytes().rev())
        .take_while(|(left, right)| left == right)
        .count();
    assert!(prefix > 0 && suffix > 0);
    let inserted = &patched[prefix..patched.len() - suffix];
    assert!(inserted.contains("\"lanemux\""), "{inserted}");
    assert!(inserted.contains("\"package\""), "{inserted}");

    // Idempotent: an already-correct block is not rewritten.
    assert!(
        patch_opencode_client_text(&patched)
            .expect("second patch")
            .is_none()
    );
}

/// M15b: init reconciles the old four-model block in place, adding the raw
/// twins and dropping the stale env reference, without re-serializing the file.
#[test]
fn an_existing_lanemux_block_is_upgraded_in_place() {
    let fixture = r#"{
  // top comment, keep it
  "model": "lanemux/low",
  "providers": {
    "zeta": { "package": "@zeta/provider" },
    "lanemux": {
      "env": ["LANEMUX_KEY"],
      "models": { "auto": {}, "best": {}, "free": {}, "low": {} },
      "name": "Lanemux",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": { "baseURL": "http://127.0.0.1:8787/v1" }
    }
  },
  "theme": "dark"
}
"#;
    let patched = patch_opencode_client_text(fixture)
        .expect("patch")
        .expect("changed");
    assert!(patched.contains("// top comment, keep it"), "{patched}");
    assert!(patched.contains("\"zeta\""), "{patched}");
    assert!(patched.contains("\"theme\": \"dark\""), "{patched}");
    assert!(!patched.contains("\"env\""), "{patched}");
    for id in [
        "auto", "free", "free-raw", "low", "low-raw", "best", "best-raw",
    ] {
        assert!(
            patched.contains(&format!("\"{id}\"")),
            "{id} missing from {patched}"
        );
    }
    assert!(!patched.contains("auto-raw"), "{patched}");
    assert!(
        patch_opencode_client_text(&patched)
            .expect("second patch")
            .is_none(),
        "the upgraded block must be stable"
    );
}

/// A machine with only a local runtime is a valid setup.
#[tokio::test]
async fn only_ollama_is_a_valid_setup() {
    let home = unique_home("ollama");
    let (upstream, _upstream) = fake_upstream(false).await;
    let (mut env, _runner) = setup_env(&home);
    env.local_urls
        .insert("ollama".to_owned(), format!("{upstream}/v1"));
    let options = InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        ..InitOptions::default()
    };
    let outcome = run_init(&env, &options).await.expect("ollama init");
    assert!(outcome.healthy, "{:?}", outcome.notes);
    let config = std::fs::read_to_string(&env.config_path).expect("config");
    assert!(config.contains("[providers.ollama]"), "{config}");
    assert!(
        config.contains("pricing = { source = \"all_free\" }"),
        "{config}"
    );
    assert!(config.contains("auth = { type = \"none\" }"), "{config}");
}

/// 2 + 4. Config is 0600 with keychain refs, and the second init is a no-op.
#[tokio::test]
async fn init_writes_private_config_and_is_idempotent() {
    let home = unique_home("init");
    let (upstream, _upstream) = fake_upstream(false).await;
    write_auth_store(&home, &[("openrouter", "sk-or-v1-test-secret-9876")]);
    let (mut env, runner) = setup_env(&home);
    env.base_urls
        .insert("openrouter".to_owned(), format!("{upstream}/v1"));
    write_opencode(&home, r#"{"providers": {}}"#);

    let options = InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        ..InitOptions::default()
    };
    let first = run_init(&env, &options).await.expect("first init");
    assert!(first.healthy, "{:?}", first.notes);
    let config = std::fs::read_to_string(&env.config_path).expect("config written");
    assert!(config.contains("keychain:lanemux/openrouter"), "{config}");
    assert!(!config.contains("sk-or-v1-test-secret"), "{config}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&env.config_path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
    assert!(runner.calls.lock().expect("calls").is_empty());

    let opencode = home.join(".config/opencode/opencode.jsonc");
    let first_client = std::fs::read_to_string(&opencode).expect("client config");
    assert!(first_client.contains("\"lanemux\""), "{first_client}");
    assert!(
        first_client.contains("\"package\": \"@opencode/ai/providers/openai-compatible\""),
        "{first_client}"
    );
    assert!(first_client.contains("\"settings\": {"), "{first_client}");
    assert!(!first_client.contains("\"env\""), "{first_client}");
    assert!(!first_client.contains("\"LANEMUX_KEY\""), "{first_client}");
    assert!(!first_client.contains("\"npm\""), "{first_client}");
    for id in [
        "auto", "free", "free-raw", "low", "low-raw", "best", "best-raw",
    ] {
        assert!(
            first_client.contains(&format!("\"{id}\"")),
            "{id} missing from {first_client}"
        );
    }
    let first_config = config.clone();

    let second = run_init(&env, &options).await.expect("second init");
    assert!(!second.config_changed);
    assert!(!second.wired);
    assert_eq!(
        std::fs::read_to_string(&env.config_path).expect("config"),
        first_config
    );
    assert_eq!(
        std::fs::read_to_string(&opencode).expect("client"),
        first_client
    );
    assert_eq!(
        std::fs::read_to_string(opencode.with_extension("jsonc.bak")).expect("backup"),
        r#"{"providers": {}}"#
    );
}

fn write_opencode(home: &Path, contents: &str) {
    let path = home.join(".config/opencode/opencode.jsonc");
    std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
    std::fs::write(path, contents).expect("opencode write");
}

/// M17.5. An OpenCode client selects loopback trust and the warning is part of
/// the init summary.
#[tokio::test]
async fn init_selects_loopback_trust_when_opencode_is_present() {
    let home = unique_home("m17-opencode");
    let (upstream, _upstream) = fake_upstream(false).await;
    write_auth_store(&home, &[("openrouter", "sk-or-v1-m17-secret-1234")]);
    let (mut env, _runner) = setup_env(&home);
    env.base_urls
        .insert("openrouter".to_owned(), format!("{upstream}/v1"));
    write_opencode(&home, r#"{"providers": {}}"#);

    let options = InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        ..InitOptions::default()
    };
    let outcome = run_init(&env, &options).await.expect("init");
    assert!(outcome.healthy, "{:?}", outcome.notes);

    let text = std::fs::read_to_string(&env.config_path).expect("config");
    assert!(text.contains("[server]"), "{text}");
    assert!(text.contains("auth = \"none\""), "{text}");

    let notes = outcome.notes.join("\n");
    assert!(notes.contains("server.auth = \"none\""), "{notes}");
    assert!(notes.contains("without a key"), "{notes}");
    assert!(notes.contains("switch back"), "{notes}");
    assert!(notes.contains("trade-off"), "{notes}");
}

/// M17.5. With no OpenCode config the fresh install keeps the secure default.
#[tokio::test]
async fn init_leaves_bearer_when_no_opencode_config_exists() {
    let home = unique_home("m17-noopencode");
    let (upstream, _upstream) = fake_upstream(false).await;
    write_auth_store(&home, &[("openrouter", "sk-or-v1-m17-secret-5678")]);
    let (mut env, _runner) = setup_env(&home);
    env.base_urls
        .insert("openrouter".to_owned(), format!("{upstream}/v1"));

    let options = InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        ..InitOptions::default()
    };
    run_init(&env, &options).await.expect("init");

    let text = std::fs::read_to_string(&env.config_path).expect("config");
    assert!(text.contains("[server]"), "{text}");
    assert!(!text.contains("auth = \"none\""), "{text}");
    // No explicit mode means the default. `config` unit tests pin that to bearer.
    assert!(!text.contains("auth = \"bearer\""), "{text}");
}

/// M17.6. A mode the owner wrote explicitly is never silently replaced.
#[tokio::test]
async fn init_preserves_an_explicit_bearer_auth() {
    let home = unique_home("m17-explicit-bearer");
    let (upstream, _upstream) = fake_upstream(false).await;
    write_auth_store(&home, &[("openrouter", "sk-or-v1-m17-secret-9012")]);
    let (mut env, _runner) = setup_env(&home);
    env.base_urls
        .insert("openrouter".to_owned(), format!("{upstream}/v1"));
    write_opencode(&home, r#"{"providers": {}}"#);
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("config dir");
    std::fs::write(
        &env.config_path,
        "[server]\nport = 8787\nbind = \"127.0.0.1\"\nauth = \"bearer\"\n",
    )
    .expect("existing config");

    let options = InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        ..InitOptions::default()
    };
    let outcome = run_init(&env, &options).await.expect("init");
    assert!(outcome.healthy, "{:?}", outcome.notes);

    let text = std::fs::read_to_string(&env.config_path).expect("config");
    assert!(text.contains("auth = \"bearer\""), "{text}");
    assert!(!text.contains("auth = \"none\""), "{text}");
    assert!(
        outcome
            .notes
            .iter()
            .any(|note| note.contains("kept because the existing config")),
        "{:?}",
        outcome.notes
    );

    // Bearer auth keeps the env reference in the client block.
    let client = std::fs::read_to_string(home.join(".config/opencode/opencode.jsonc"))
        .expect("client config");
    assert!(client.contains("\"env\""), "{client}");
    assert!(client.contains("LANEMUX_KEY"), "{client}");
    assert!(client.contains("\"free-raw\""), "{client}");
}

/// 3. A literal key is rejected with the documented message.
#[test]
fn a_literal_key_is_rejected() {
    let error = Config::parse(
        r#"
[providers.bad]
base_url = "http://127.0.0.1:9/v1"
key = "sk-live-literal-secret"
free = { kind = "all" }
"#,
    )
    .expect_err("literal key");
    let message = error.to_string();
    assert!(message.contains("literal secret"), "{message}");
    assert!(!message.contains("sk-live-literal-secret"), "{message}");
}

/// 5. Verify classifies 401, 402, 404 and network failures distinctly.
#[tokio::test]
async fn verify_classifies_the_onboarding_failures() {
    let (auth, _) = status_upstream(401).await;
    let (quota, _) = status_upstream(402).await;
    let (not_found, _) = status_upstream(404).await;
    let dead = common::dead_base_url().await;

    let detected = vec![
        detected("auth", &format!("{auth}/v1")),
        detected("quota", &format!("{quota}/v1")),
        detected("notfound", &format!("{not_found}/v1")),
        detected("network", &dead),
    ];
    let verified = verify(&detected).await;
    assert_eq!(verified.len(), 4);
    let mut kinds = HashMap::new();
    for provider in &verified {
        kinds.insert(
            provider.detected.id.clone(),
            provider
                .failure
                .as_ref()
                .map(|failure| failure.kind())
                .unwrap_or("ok"),
        );
    }
    assert_eq!(kinds["auth"], "401 auth", "{kinds:?}");
    assert_eq!(kinds["quota"], "402 quota", "{kinds:?}");
    assert_eq!(kinds["notfound"], "404 base URL", "{kinds:?}");
    assert_eq!(kinds["network"], "network", "{kinds:?}");
}

fn detected(id: &str, base_url: &str) -> DetectedProvider {
    DetectedProvider {
        id: id.to_owned(),
        base_url: base_url.to_owned(),
        source: "test".to_owned(),
        auth: DetectedAuth::Bearer,
        secret: Some(lanemux::secret::Secret::new("test-key-1234")),
        free: FreeRule::PricingZero,
        limits: Limits::default(),
        pricing: lanemux::pricing::PricePreference::Provider,
        metered: false,
        preset: None,
    }
}

/// 6. Service install writes the platform unit and never invokes launchctl.
#[test]
fn service_install_writes_a_unit_without_invoking_launchctl() {
    let home = unique_home("service");
    let (env, runner) = setup_env(&home);
    let outcome = install_service(&env, false, false);
    let path = outcome.path.expect("service path");
    assert!(path.exists(), "{}", path.display());
    let contents = std::fs::read_to_string(&path).expect("unit");
    #[cfg(target_os = "macos")]
    {
        assert!(contents.contains("dev.lanemux.serve"));
        assert!(contents.contains("<key>KeepAlive</key><true/>"));
        assert!(contents.contains("Library/Logs/lanemux"));
    }
    #[cfg(not(target_os = "macos"))]
    {
        assert!(contents.contains("Restart=always"));
        assert!(contents.contains("ExecStart="));
    }
    assert!(
        runner.calls.lock().expect("calls").is_empty(),
        "tests must not invoke launchctl/systemctl"
    );
}

/// 7. Doctor exits non-zero when the configured key is rejected.
#[tokio::test]
async fn doctor_is_unhealthy_when_the_key_is_rejected() {
    let home = unique_home("doctor");
    let (upstream, _upstream) = status_upstream(401).await;
    let (env, _runner) = setup_env(&home);
    let config = format!(
        r#"
[server]
port = 8787
bind = "127.0.0.1"

[providers.bad]
base_url = "{upstream}/v1"
key = "env:LANEMUX_DOCTOR_KEY"
free = {{ kind = "none" }}
"#
    );
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("dir");
    std::fs::write(&env.config_path, config).expect("config");
    lanemux::store::Database::open(&env.db_path()).expect("db");

    // SAFETY: the variable name is unique to this test.
    unsafe { std::env::set_var("LANEMUX_DOCTOR_KEY", "doctor-test-key-1234") };
    let report = run_doctor(&env).await.expect("doctor");
    unsafe { std::env::remove_var("LANEMUX_DOCTOR_KEY") };
    assert!(!report.healthy, "{:?}", report.lines);
    assert!(
        report.lines.iter().any(|line| line.contains("401")),
        "{:?}",
        report.lines
    );
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("compression enabled")),
        "doctor must print the effective compression value: {:?}",
        report.lines
    );
}

/// 8. A malformed tool call is recorded as not tool-capable and eligibility
/// respects it.
#[tokio::test]
async fn admit_marks_malformed_tools_and_eligibility_respects_it() {
    let home = unique_home("admit");
    let (upstream, _upstream) = fake_upstream(true).await;
    let (env, _runner) = setup_env(&home);
    let config = format!(
        r#"
[router]
default_mode = "free"

[providers.acme]
base_url = "{upstream}/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    );
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("dir");
    std::fs::write(&env.config_path, config).expect("config");

    let options = AdmitOptions {
        provider: None,
        all: true,
        dry_run: false,
        config_path: Some(env.config_path.clone()),
    };
    let count = run_admit(&env, &options).await.expect("admit");
    assert_eq!(count, 1);

    let records = lanemux::store::load_evidence(&env.db_path()).expect("evidence");
    let evidence = Evidence::from_records(records);
    let version = lanemux::admission::model_version(&upstream_model());
    let probes = evidence.get("acme", "free-glm", &version).expect("probes");
    assert!(probes.smoke_passed());
    assert!(
        !probes.tools_passed(),
        "malformed arguments must fail tools"
    );
    assert!(probes.json_passed());

    let spec = ProviderSpec {
        id: "acme".to_owned(),
        base_url: format!("{upstream}/v1"),
        auth: AuthStrategy::None,
        free: FreeRule::All,
        limits: Limits::default(),
        headers: Default::default(),
        pricing: Default::default(),
        metered: false,
        direct_token_fallback: false,
        manual_models: Vec::new(),
    };
    let provider: Arc<dyn Provider> =
        Arc::new(HttpProvider::new(spec, build_client().expect("client")));
    let providers = vec![provider];
    let mut catalog = catalog::discover(
        &providers,
        std::time::Duration::from_secs(5),
        &PriceBook::default(),
    )
    .await;
    catalog::apply_evidence(&mut catalog, &evidence, true);
    let endpoint = &catalog.endpoints[0];
    assert_eq!(endpoint.admission, AdmissionStatus::Passed);
    assert!(!endpoint.model.capabilities.tools);

    let router = Router::configured(
        vec![
            lanemux::mode::Mode::free(),
            lanemux::mode::Mode::low(),
            lanemux::mode::Mode::best(),
        ],
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    );
    let tools_body = json!({
        "messages": [{"role": "user", "content": "time?"}],
        "tools": [{"type": "function", "function": {"name": "get_time", "parameters": {"type": "object"}}}],
        "max_tokens": 64
    });
    let request = router.request("free", None, &tools_body).expect("request");
    let error = router
        .choose_with(&request, &catalog, &lanemux::router::OpenState)
        .expect_err("tools route must reject a failed tool probe");
    match error {
        lanemux::router::RouteError::NoEligible { excluded, .. } => assert!(
            excluded
                .iter()
                .any(|entry| entry.reason.contains("tool calling")),
            "{excluded:?}"
        ),
        other => panic!("unexpected error: {other:?}"),
    }

    let fast_body = json!({
        "messages": [{"role": "user", "content": "hello"}],
        "max_tokens": 64
    });
    let request = router
        .request("free-fast", None, &fast_body)
        .expect("fast request");
    let decision = router
        .choose_with(&request, &catalog, &lanemux::router::OpenState)
        .expect("free-fast must route without tools");
    assert_eq!(decision.model_id, "free-glm");
}

fn upstream_model() -> UpstreamModel {
    UpstreamModel {
        id: "free-glm".to_owned(),
        family: None,
        context_length: Some(131_072),
        max_output_tokens: Some(4_096),
        text_output: true,
        pricing: Some(lanemux::model::Pricing {
            prompt: 0.0,
            completion: 0.0,
        }),
        supported_parameters: vec!["tools".to_owned(), "response_format".to_owned()],
        capabilities: Capabilities {
            tools: true,
            vision: false,
            json_schema: true,
        },
    }
}

/// 9. Dry run touches nothing in the fake home.
#[tokio::test]
async fn dry_run_writes_nothing() {
    let home = unique_home("dryrun");
    let (upstream, _upstream) = fake_upstream(false).await;
    write_auth_store(&home, &[("openrouter", "sk-or-v1-dry-secret-5555")]);
    write_opencode(&home, r#"{"providers": {}}"#);
    let (mut env, _runner) = setup_env(&home);
    env.base_urls
        .insert("openrouter".to_owned(), format!("{upstream}/v1"));

    let options = InitOptions {
        yes: true,
        dry_run: true,
        no_service: true,
        no_probe: true,
        ..InitOptions::default()
    };
    let outcome = run_init(&env, &options).await.expect("dry run");
    assert!(!outcome.config_changed);
    assert!(!env.config_path.exists(), "config written during dry run");
    assert!(!home.join(".local/state/lanemux/lanemux.db").exists());
    assert!(!home.join(".config/opencode/opencode.jsonc.bak").exists());
    assert!(
        !home
            .join("Library/LaunchAgents/dev.lanemux.serve.plist")
            .exists()
    );
    assert_eq!(
        std::fs::read_to_string(home.join(".config/opencode/opencode.jsonc")).expect("client"),
        r#"{"providers": {}}"#
    );
}

// M8: the Apple bridge is an HTTP provider with no credentials. These tests
// use a fake loopback bridge, never FoundationModels.

async fn fake_apple_bridge(available: bool) -> String {
    let app = AxumRouter::new()
        .route(
            "/health",
            get(move || async move {
                if available {
                    Json(json!({
                        "status": "available",
                        "model": "apple-intelligence",
                        "context_window": 3800,
                        "input_limit": 3500
                    }))
                } else {
                    Json(json!({
                        "status": "unavailable",
                        "reason": "appleIntelligenceNotEnabled",
                        "message": "Apple Intelligence is not enabled in System Settings"
                    }))
                }
            }),
        )
        .route(
            "/v1/models",
            get(move || async move {
                if available {
                    Json(json!({
                        "data": [{
                            "id": "apple-intelligence",
                            "context_length": 3800,
                            "max_output_tokens": 1024,
                            "pricing": {"prompt": "0", "completion": "0"},
                            "supported_parameters": []
                        }]
                    }))
                } else {
                    Json(json!({"data": []}))
                }
            }),
        );
    let (base, _handle) = common::spawn(app).await;
    format!("{base}/v1")
}

#[tokio::test]
async fn init_and_doctor_report_an_available_apple_bridge_without_credentials() {
    let home = unique_home("apple-available");
    let (mut env, _runner) = setup_env(&home);
    let apple = fake_apple_bridge(true).await;
    env.base_urls.insert("apple".to_owned(), apple.clone());
    let options = InitOptions {
        yes: true,
        dry_run: true,
        no_service: true,
        no_probe: true,
        print_config: true,
        providers: vec!["apple".to_owned()],
        allow_paid: false,
        copilot_direct: false,
        force: false,
        config_path: None,
    };
    let outcome = run_init(&env, &options).await.expect("init");
    let verified = outcome
        .verified
        .iter()
        .find(|provider| provider.detected.id == "apple")
        .expect("apple provider");
    assert!(verified.failure.is_none(), "{:?}", verified.failure);
    assert_eq!(verified.auth_note.as_deref(), Some("available"));
    assert_eq!(verified.models, 1);

    let config = lanemux::setup::render_config(&outcome.verified, false, false, None);
    assert!(config.contains("[providers.apple]"), "{config}");
    assert!(
        config.contains(&format!("base_url = \"{apple}\"")),
        "{config}"
    );
    assert!(config.contains("auth = { type = \"none\" }"), "{config}");

    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("config dir");
    std::fs::write(&env.config_path, config).expect("config");
    lanemux::store::Database::open(&env.db_path()).expect("db");
    let report = run_doctor(&env).await.expect("doctor");
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("apple: available")),
        "{:?}",
        report.lines
    );
}

#[tokio::test]
async fn init_and_doctor_report_unavailable_apple_with_its_reason() {
    let home = unique_home("apple-unavailable");
    let (mut env, _runner) = setup_env(&home);
    let apple = fake_apple_bridge(false).await;
    env.base_urls.insert("apple".to_owned(), apple.clone());

    let options = InitOptions {
        yes: true,
        dry_run: true,
        no_service: true,
        no_probe: true,
        print_config: true,
        providers: vec!["apple".to_owned()],
        allow_paid: false,
        copilot_direct: false,
        force: false,
        config_path: None,
    };
    let outcome = run_init(&env, &options).await.expect("init");
    let verified = outcome
        .verified
        .iter()
        .find(|provider| provider.detected.id == "apple")
        .expect("apple provider");
    let failure = verified.failure.as_ref().expect("unavailable");
    assert_eq!(failure.kind(), "unavailable");
    assert!(
        failure.message().contains("appleIntelligenceNotEnabled"),
        "{}",
        failure.message()
    );

    let config = format!(
        r#"
[providers.apple]
base_url = "{apple}"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    );
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("config dir");
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("config dir");
    std::fs::write(&env.config_path, config).expect("config");
    lanemux::store::Database::open(&env.db_path()).expect("db");
    let report = run_doctor(&env).await.expect("doctor");
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("apple: unavailable")),
        "{:?}",
        report.lines
    );
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("appleIntelligenceNotEnabled")),
        "{:?}",
        report.lines
    );
}

#[cfg(target_os = "macos")]
#[test]
fn apple_service_install_writes_a_keepalive_launchagent() {
    let home = unique_home("apple-service");
    let (env, runner) = setup_env(&home);
    let helper = home.join(".local/bin/lanemux-apple");
    std::fs::create_dir_all(helper.parent().expect("parent")).expect("helper dir");
    std::fs::write(&helper, "#!/bin/sh\nexit 0\n").expect("helper");
    let outcome = lanemux::setup::install_apple_service(&env, false, false);
    let path = outcome.path.expect("plist path");
    assert_eq!(
        path,
        home.join("Library/LaunchAgents/dev.lanemux.apple.plist")
    );
    let text = std::fs::read_to_string(&path).expect("plist");
    assert!(
        text.contains("<string>dev.lanemux.apple</string>"),
        "{text}"
    );
    assert!(text.contains("<key>KeepAlive</key><true/>"), "{text}");
    assert!(text.contains(&helper.display().to_string()), "{text}");
    assert!(
        runner.calls.lock().expect("calls").is_empty(),
        "commands disabled"
    );
}

#[test]
fn providers_add_apple_writes_a_credential_free_provider() {
    let home = unique_home("providers-add-apple");
    let path = home.join("lanemux.toml");
    assert!(lanemux::setup::add_provider_preset(&path, "apple").expect("add"));
    assert!(!lanemux::setup::add_provider_preset(&path, "apple").expect("idempotent"));
    let text = std::fs::read_to_string(&path).expect("config");
    assert!(text.contains("[providers.apple]"), "{text}");
    assert!(text.contains("preset = \"apple\""), "{text}");
    assert!(!text.contains("key"), "{text}");
    let config = Config::parse(&text).expect("config parses");
    let apple = config
        .providers
        .iter()
        .find(|provider| provider.id == "apple")
        .expect("apple provider");
    assert!(matches!(apple.auth, AuthStrategy::None));
}

// ---- M10: install truth --------------------------------------------------

fn mode_of(path: &Path) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777
    }
    #[cfg(not(unix))]
    {
        0o600
    }
}

/// 1. A generated plist fixture sets PATH with the Homebrew prefix first.
#[test]
fn a_generated_plist_puts_homebrew_first_on_path() {
    let home = unique_home("plist-path");
    let (mut env, _runner) = setup_env(&home);
    env.env.insert(
        "PATH".to_owned(),
        "/usr/bin:/bin:/custom/dev/bin:/opt/homebrew/bin:/Users/x/.nix-profile/bin:/Users/x/go/bin:/opt/local/bin:/usr/local/sbin".to_owned(),
    );
    let text = render_plist(&env, Some("test-client-key"));
    let path_line = text
        .lines()
        .find(|line| line.contains("<key>PATH</key>"))
        .expect("PATH entry");
    assert!(
        path_line.contains(&format!("<string>{}:", lanemux::setup::SERVICE_PATH_BASE)),
        "{path_line}"
    );
    assert!(
        path_line.starts_with("    <key>PATH</key><string>/opt/homebrew/bin:"),
        "Homebrew must be first: {path_line}"
    );
    // A longer inherited PATH keeps its extra directories after the base,
    // without duplicates.
    assert!(path_line.contains("/custom/dev/bin"), "{path_line}");
    assert!(path_line.contains("/Users/x/go/bin"), "{path_line}");
    assert_eq!(
        path_line.matches("/opt/homebrew/bin").count(),
        1,
        "{path_line}"
    );
}

/// 3. `init` provisions a key, writes it once, and a second run reuses it.
#[tokio::test]
async fn init_generates_and_reuses_the_client_key() {
    let home = unique_home("client-key");
    let (upstream, _upstream) = fake_upstream(false).await;
    write_auth_store(&home, &[("openrouter", "sk-or-v1-test-secret-9876")]);
    let (mut env, _runner) = setup_env(&home);
    env.base_urls
        .insert("openrouter".to_owned(), format!("{upstream}/v1"));
    write_opencode(&home, r#"{"providers": {}}"#);

    let options = InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        ..InitOptions::default()
    };
    let first = run_init(&env, &options).await.expect("first init");
    assert!(first.healthy, "{:?}", first.notes);
    let key_path = client_key_path(&env);
    let first_text = std::fs::read_to_string(&key_path).expect("key file");
    assert_eq!(
        first_text.matches("LANEMUX_KEY=").count(),
        1,
        "one key, written once: {first_text}"
    );
    let first_key = load_client_key(&env).expect("key").expose().to_owned();
    assert_eq!(first_key.len(), 64, "{first_key}");
    assert_eq!(mode_of(&key_path), 0o600);

    run_init(&env, &options).await.expect("second init");
    let second_text = std::fs::read_to_string(&key_path).expect("key file");
    let second_key = load_client_key(&env).expect("key").expose().to_owned();
    assert_eq!(first_key, second_key, "init must not rotate the key");
    assert_eq!(first_text, second_text);
}

/// 2/4. The service definition carries the key and is 0600.
#[test]
fn a_generated_service_definition_carries_the_client_key() {
    let home = unique_home("service-key");
    let (env, _runner) = setup_env(&home);
    let key = ensure_client_key(&env).expect("client key");
    let outcome = install_service(&env, false, false);
    let path = outcome.path.expect("service path");
    assert_eq!(mode_of(&path), 0o600, "{}", path.display());
    let text = std::fs::read_to_string(&path).expect("service definition");
    #[cfg(target_os = "macos")]
    {
        assert!(
            text.contains(&format!(
                "<key>{CLIENT_KEY_ENV}</key><string>{}</string>",
                key.secret.expose()
            )),
            "{text}"
        );
    }
    #[cfg(not(target_os = "macos"))]
    {
        assert!(text.contains("EnvironmentFile="), "{text}");
        assert!(
            text.contains(&format!(
                "Environment={CLIENT_KEY_ENV}={}",
                key.secret.expose()
            )),
            "{text}"
        );
        assert_eq!(
            std::fs::read_to_string(client_key_path(&env)).expect("env file"),
            format!(
                "# lanemux client key. Read with `lanemux key`; systemd loads it as LANEMUX_KEY.\nLANEMUX_KEY={}\n",
                key.secret.expose()
            )
        );
        assert_eq!(mode_of(&client_key_path(&env)), 0o600);
    }
}

/// 2b. A rotated key must reload the LaunchAgent: `bootstrap` alone leaves the
/// old environment in place, so the served key would be stale.
#[cfg(target_os = "macos")]
#[test]
fn rewriting_the_plist_boots_the_agent_out_before_bootstrapping_it() {
    let home = unique_home("service-reload");
    let (mut env, runner) = setup_env(&home);
    env.commands_enabled = true;
    let key_path = client_key_path(&env);
    std::fs::create_dir_all(key_path.parent().expect("parent")).expect("key dir");

    std::fs::write(&key_path, "LANEMUX_KEY=key-a\n").expect("key a");
    let outcome = install_service(&env, false, false);
    let path = outcome.path.expect("service path");
    assert!(outcome.started, "{:?}", outcome.note);
    assert!(
        std::fs::read_to_string(&path)
            .expect("plist")
            .contains("key-a")
    );

    runner.calls.lock().expect("calls").clear();
    std::fs::write(&key_path, "LANEMUX_KEY=key-b\n").expect("key b");
    let outcome = install_service(&env, false, false);
    assert!(outcome.started, "{:?}", outcome.note);
    assert!(
        std::fs::read_to_string(&path)
            .expect("plist")
            .contains("key-b")
    );

    let calls = runner.calls.lock().expect("calls").clone();
    let launchctl = calls
        .iter()
        .filter(|(program, _)| program == "launchctl")
        .map(|(_, args)| args.clone())
        .collect::<Vec<_>>();
    assert_eq!(launchctl.len(), 2, "{calls:?}");
    assert_eq!(launchctl[0][0], "bootout");
    assert_eq!(launchctl[0][2], path.display().to_string());
    assert_eq!(launchctl[1][0], "bootstrap");
    assert_eq!(launchctl[1][2], path.display().to_string());
    assert!(!launchctl.iter().flatten().any(|arg| arg == "kickstart"));
}

/// 5. Doctor asks the gateway, not launchd/systemd. A dead service must show
/// the last exit code and the tail of the stderr log.
#[tokio::test]
async fn doctor_reports_not_serving_with_exit_code_and_log_tail() {
    let home = unique_home("doctor-dead");
    let (mut env, runner) = setup_env(&home);
    env.commands_enabled = true;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("unused port");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);

    let config = format!(
        r#"
[server]
port = {port}
bind = "127.0.0.1"

[providers.acme]
base_url = "http://127.0.0.1:9/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    );
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("dir");
    std::fs::write(&env.config_path, config).expect("config");
    lanemux::store::Database::open(&env.db_path()).expect("db");
    let key_path = client_key_path(&env);
    std::fs::create_dir_all(key_path.parent().expect("parent")).expect("key dir");
    std::fs::write(&key_path, "LANEMUX_KEY=doctor-key\n").expect("key");

    #[cfg(target_os = "macos")]
    {
        *runner.launchctl.lock().expect("launchctl") = Some(CommandOutput {
            status: 0,
            stdout: "state = not running\n\tlast exit code = 1\n".to_owned(),
            stderr: String::new(),
        });
        let log = home.join("Library/Logs/lanemux/serve.err.log");
        std::fs::create_dir_all(log.parent().expect("parent")).expect("log dir");
        std::fs::write(
            &log,
            "Error: loading config\n  0: provider `copilot` (`auth.token`): could not read a GitHub token\nError: LANEMUX_KEY is not set, so lanemux refuses to start.\n",
        )
        .expect("log");
    }
    #[cfg(not(target_os = "macos"))]
    {
        *runner.systemctl.lock().expect("systemctl") = Some(CommandOutput {
            status: 0,
            stdout: "ActiveState=failed\nMainPID=0\nExecMainStatus=1\n".to_owned(),
            stderr: String::new(),
        });
        *runner.journalctl.lock().expect("journalctl") = Some(CommandOutput {
            status: 0,
            stdout: "Error: LANEMUX_KEY is not set, so lanemux refuses to start.\n".to_owned(),
            stderr: String::new(),
        });
    }

    let report = run_doctor(&env).await.expect("doctor");
    let service = report
        .lines
        .iter()
        .find(|line| line.starts_with("service"))
        .expect("service line");
    assert!(service.contains("not serving"), "{:?}", report.lines);
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("last exit code 1")),
        "{:?}",
        report.lines
    );
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("LANEMUX_KEY is not set")),
        "doctor must show the stderr tail: {:?}",
        report.lines
    );
}

/// 5b. The same check prints `running` only when the gateway really answers.
#[tokio::test]
async fn doctor_reports_running_only_when_health_answers() {
    let home = unique_home("doctor-live");
    let (env, _runner) = setup_env(&home);
    let (base, _handle) = common::spawn(AxumRouter::new().route(
        "/_system/health",
        get(|| async { Json(json!({"status": "ok"})) }),
    ))
    .await;
    let port = base
        .trim_start_matches("http://")
        .rsplit(':')
        .next()
        .expect("port")
        .parse::<u16>()
        .expect("port number");
    let config = format!(
        r#"
[server]
port = {port}
bind = "127.0.0.1"
"#
    );
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("dir");
    std::fs::write(&env.config_path, config).expect("config");
    lanemux::store::Database::open(&env.db_path()).expect("db");
    let key_path = client_key_path(&env);
    std::fs::create_dir_all(key_path.parent().expect("parent")).expect("key dir");
    std::fs::write(&key_path, "LANEMUX_KEY=doctor-key\n").expect("key");

    let report = run_doctor(&env).await.expect("doctor");
    let service = report
        .lines
        .iter()
        .find(|line| line.starts_with("service"))
        .expect("service line");
    assert!(service.contains("running"), "{:?}", report.lines);
    assert!(!service.contains("not serving"), "{:?}", report.lines);
}

/// 6. Smoke tries up to three candidates; all-429 says there is no headroom
/// right now and writes nothing the breaker or the ledger could see.
#[tokio::test]
async fn smoke_tries_three_candidates_and_survives_an_all_rate_limited_pool() {
    let state = Arc::new(RateLimitState {
        calls: AtomicUsize::new(0),
    });
    let upstream = AxumRouter::new()
        .route("/v1/models", get(limited_models))
        .route("/v1/chat/completions", post(limited_chat))
        .with_state(state.clone());
    let (base, _handle) = common::spawn(upstream).await;

    let home = unique_home("smoke-headroom");
    let (env, _runner) = setup_env(&home);
    let config = Config::parse(&format!(
        r#"
[providers.acme]
base_url = "{base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    ))
    .expect("config");
    let client = build_client().expect("client");
    let providers = config
        .providers
        .iter()
        .map(|spec| Arc::new(HttpProvider::new(spec.clone(), client.clone())) as Arc<dyn Provider>)
        .collect::<Vec<_>>();

    let error = smoke(&env, &providers, &Evidence::default())
        .await
        .expect_err("every endpoint is rate limited");
    let message = error.to_string();
    assert!(
        message.contains("no provider with headroom right now"),
        "{message}"
    );
    assert!(message.contains("earliest reset"), "{message}");
    assert_eq!(
        state.calls.load(Ordering::SeqCst),
        3,
        "smoke must try three candidates, not the whole pool or just one"
    );
    assert!(
        !env.db_path().exists(),
        "smoke must not write the ledger or admission evidence"
    );
}
