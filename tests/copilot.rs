//! Copilot token exchange, refresh and redaction, all against local fixtures.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use lanemux::clock::{Clock, ManualClock, SystemClock};
use lanemux::copilot::{CopilotAuth, CopilotEndpoints, CopilotError, CopilotSource};
use lanemux::provider::{ChatRequest, HttpProvider, Provider};
use lanemux::secret::{Secret, SecretRef};
use lanemux::spec::{AuthStrategy, FreeRule, Limits, ProviderPricing, ProviderSpec};
use lanemux::state::{FailureKind, RuntimeState};

const GH_TOKEN: &str = "gho_test_github_token_1234567890";
const DERIVED_PREFIX: &str = "cop_tok_FIXTURE_SECRET_";

#[derive(Clone)]
struct Fixture {
    base: Arc<Mutex<String>>,
    entitlement: bool,
    expires_in: i64,
    now_ms: i64,
    seq: Arc<AtomicU64>,
    exchange_calls: Arc<AtomicU64>,
    models_calls: Arc<AtomicU64>,
    chat_calls: Arc<AtomicU64>,
    exchange_ok: bool,
    chat_unauthorized_times: u64,
    chat_fail_now: Arc<std::sync::atomic::AtomicBool>,
    last_auth: Arc<Mutex<Option<String>>>,
}

impl Fixture {
    fn new(entitlement: bool, expires_in: i64) -> Self {
        Self {
            base: Arc::new(Mutex::new(String::new())),
            entitlement,
            expires_in,
            now_ms: 1_700_000_000_000,
            seq: Arc::new(AtomicU64::new(0)),
            exchange_calls: Arc::new(AtomicU64::new(0)),
            models_calls: Arc::new(AtomicU64::new(0)),
            chat_calls: Arc::new(AtomicU64::new(0)),
            exchange_ok: true,
            chat_unauthorized_times: 0,
            chat_fail_now: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            last_auth: Arc::new(Mutex::new(None)),
        }
    }

    fn at(mut self, now_ms: i64) -> Self {
        self.now_ms = now_ms;
        self
    }

    fn with_chat_failures(mut self, times: u64) -> Self {
        self.chat_unauthorized_times = times;
        self
    }

    fn without_exchange(mut self) -> Self {
        self.exchange_ok = false;
        self
    }

    fn fail_chat(&self, fail: bool) {
        self.chat_fail_now
            .store(fail, std::sync::atomic::Ordering::SeqCst);
    }

    fn base(&self) -> String {
        self.base.lock().expect("fixture base").clone()
    }
}

async fn spawn_fixture(fixture: Fixture) -> String {
    let app = Router::new()
        .route("/copilot_internal/v2/token", get(exchange))
        .route("/copilot_internal/user", get(user))
        .route("/models", get(models))
        .route("/chat/completions", post(chat))
        .with_state(fixture.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fixture");
    let address = listener.local_addr().expect("fixture address");
    let base = format!("http://{address}");
    *fixture.base.lock().expect("fixture base") = base.clone();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve fixture");
    });
    base
}

async fn exchange(State(fixture): State<Fixture>, headers: HeaderMap) -> Response {
    fixture.exchange_calls.fetch_add(1, Ordering::SeqCst);
    *fixture.last_auth.lock().expect("last auth") = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);

    if !fixture.entitlement {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"message": "no copilot access"})),
        )
            .into_response();
    }
    if !fixture.exchange_ok {
        return (StatusCode::NOT_FOUND, Json(json!({"message": "Not Found"}))).into_response();
    }

    let sequence = fixture.seq.fetch_add(1, Ordering::SeqCst) + 1;
    let now = fixture.now_ms / 1_000;
    Json(json!({
        "token": format!("{DERIVED_PREFIX}{sequence}"),
        "expires_at": now + fixture.expires_in,
        "refresh_in": fixture.expires_in,
        "sku": "free_limited_copilot",
        "chat_enabled": true,
        "endpoints": {"api": fixture.base()},
    }))
    .into_response()
}

async fn user(State(fixture): State<Fixture>) -> Response {
    if !fixture.entitlement {
        return Json(json!({
            "chat_enabled": false,
            "access_type_sku": "no_copilot",
            "copilot_plan": "none",
            "quota_snapshots": {},
            "endpoints": {"api": fixture.base()},
        }))
        .into_response();
    }
    Json(json!({
        "chat_enabled": true,
        "access_type_sku": "free_limited_copilot",
        "copilot_plan": "individual",
        "quota_snapshots": {
            "chat": {
                "quota_remaining": 200,
                "entitlement": 200,
                "unlimited": false,
                "quota_reset_date": "2027-01-01",
            }
        },
        "endpoints": {"api": fixture.base()},
    }))
    .into_response()
}

async fn models(State(fixture): State<Fixture>) -> Json<Value> {
    fixture.models_calls.fetch_add(1, Ordering::SeqCst);
    Json(json!({
        "data": [
            {
                "id": "gpt-4.1",
                "policy": {"state": "enabled"},
                "capabilities": {
                    "type": "chat",
                    "limits": {"max_context_window_tokens": 128000, "max_output_tokens": 4096},
                    "supports": {"tool_calls": true, "vision": false},
                },
                "supported_endpoints": ["/chat/completions"],
            },
            {
                "id": "claude-disabled",
                "policy": {"state": "disabled"},
                "capabilities": {"type": "chat"},
                "supported_endpoints": ["/chat/completions"],
            },
            {
                "id": "text-embedding-3-small",
                "policy": {"state": "enabled"},
                "capabilities": {"type": "embeddings"},
            },
            {
                "id": "responses-only",
                "policy": {"state": "enabled"},
                "capabilities": {"type": "chat"},
                "supported_endpoints": ["/responses"],
            }
        ]
    }))
}

async fn chat(State(fixture): State<Fixture>) -> Response {
    let call = fixture.chat_calls.fetch_add(1, Ordering::SeqCst) + 1;
    if fixture.chat_fail_now.load(Ordering::SeqCst) || call <= fixture.chat_unauthorized_times {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": {"message": "stale token"}})),
        )
            .into_response();
    }
    let body = json!({
        "id": "chatcmpl-fixture",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "ok"},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1}
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .expect("chat response")
}

fn endpoints(base: &str) -> CopilotEndpoints {
    CopilotEndpoints {
        exchange_url: format!("{base}/copilot_internal/v2/token"),
        user_url: format!("{base}/copilot_internal/user"),
        api_base: base.to_owned(),
    }
}

fn provider(base: &str, auth: Arc<CopilotAuth>) -> HttpProvider {
    let spec = ProviderSpec {
        id: "copilot".to_owned(),
        base_url: base.to_owned(),
        auth: AuthStrategy::GitHubCopilot {
            token: SecretRef::from_resolved("gh:cli", Secret::new(GH_TOKEN)),
        },
        free: FreeRule::All,
        limits: Limits::default(),
        headers: Default::default(),
        pricing: ProviderPricing::default(),
        metered: false,
        direct_token_fallback: false,
        manual_models: Vec::new(),
    };
    HttpProvider::with_copilot(
        spec,
        lanemux::provider::build_client().expect("client"),
        auth,
    )
}

fn chat_request() -> ChatRequest {
    ChatRequest {
        body: json!({
            "model": "gpt-4.1",
            "messages": [{"role": "user", "content": "hi"}]
        }),
    }
}

#[tokio::test]
async fn fixture_exchange_yields_a_usable_token_with_its_expiry() {
    let fixture = Fixture::new(true, 1_800).at(1_700_000_000_000);
    let base = spawn_fixture(fixture.clone()).await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = CopilotAuth::with_endpoints(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock.clone(),
        endpoints(&base),
    );

    let token = auth.token().await.expect("exchange");
    assert_eq!(token.source(), CopilotSource::Exchanged);
    assert_eq!(token.expires_at(), clock.now_ms() + 1_800_000);
    assert_eq!(token.masked(), "…ET_1");
    assert!(!format!("{token:?}").contains(DERIVED_PREFIX));
}

#[tokio::test]
async fn a_token_inside_the_refresh_window_is_replaced_before_the_next_dispatch() {
    let fixture = Fixture::new(true, 600).at(1_700_000_000_000);
    let base = spawn_fixture(fixture.clone()).await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = CopilotAuth::with_endpoints(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock.clone(),
        endpoints(&base),
    );

    let first = auth.token().await.expect("first token");
    assert_eq!(fixture.exchange_calls.load(Ordering::SeqCst), 1);

    // Five minutes of the ten-minute token remain: inside the refresh window.
    clock.advance_secs(400);
    let second = auth.token().await.expect("refreshed token");
    assert_eq!(fixture.exchange_calls.load(Ordering::SeqCst), 2);
    assert_ne!(first.masked(), second.masked());
}

#[tokio::test]
async fn a_401_on_the_first_attempt_refreshes_once_and_retries() {
    let fixture = Fixture::new(true, 1_800).with_chat_failures(1);
    let base = spawn_fixture(fixture.clone()).await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = Arc::new(CopilotAuth::with_endpoints(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock,
        endpoints(&base),
    ));
    let provider = provider(&base, auth.clone());

    let response = provider.chat(chat_request()).await.expect("retry succeeds");
    assert_eq!(fixture.chat_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.exchange_calls.load(Ordering::SeqCst), 2);
    assert!(matches!(
        response.body,
        lanemux::provider::ChatBody::Full(_)
    ));
}

#[tokio::test]
async fn a_second_401_is_not_retried_and_does_not_duplicate_the_request() {
    let fixture = Fixture::new(true, 1_800).with_chat_failures(2);
    let base = spawn_fixture(fixture.clone()).await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = Arc::new(CopilotAuth::with_endpoints(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock,
        endpoints(&base),
    ));
    let provider = provider(&base, auth.clone());

    let error = match provider.chat(chat_request()).await {
        Ok(_) => panic!("401 twice must fail"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        lanemux::provider::UpstreamError::Auth { .. }
    ));
    assert_eq!(fixture.chat_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.exchange_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn an_account_without_entitlement_gets_the_actionable_message() {
    let fixture = Fixture::new(false, 1_800);
    let base = spawn_fixture(fixture.clone()).await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = CopilotAuth::with_endpoints(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock,
        endpoints(&base),
    );

    let error = auth.token().await.expect_err("no entitlement");
    assert!(matches!(error, CopilotError::NoEntitlement { .. }));
    assert!(
        error
            .to_string()
            .contains("no Copilot Chat entitlement on this account"),
        "{error}"
    );
}

#[tokio::test]
async fn a_403_is_either_a_monthly_reset_or_an_entitlement_problem() {
    let fixture = Fixture::new(true, 1_800).at(1_700_000_000_000);
    let base = spawn_fixture(fixture.clone()).await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = CopilotAuth::with_endpoints(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock,
        endpoints(&base),
    );
    auth.token().await.expect("token");

    let monthly = auth
        .classify_error(StatusCode::FORBIDDEN, "monthly quota exceeded")
        .expect("monthly");
    assert!(matches!(
        monthly,
        lanemux::provider::UpstreamError::Quota {
            retry_after: Some(_),
            ..
        }
    ));

    let entitlement = auth
        .classify_error(StatusCode::FORBIDDEN, "copilot is not enabled")
        .expect("entitlement");
    assert!(matches!(
        entitlement,
        lanemux::provider::UpstreamError::Auth { .. }
    ));
    assert!(
        entitlement
            .to_string()
            .contains("no Copilot Chat entitlement on this account")
    );
}

#[tokio::test]
async fn a_spent_monthly_allowance_excludes_the_provider_until_its_reset() {
    let now = 1_700_000_000_000;
    let clock = Arc::new(ManualClock::new(now));
    let config = lanemux::config::Config::parse(
        r#"
[providers.copilot]
base_url = "https://api.individual.githubcopilot.com"
auth = { type = "none" }
"#,
    )
    .expect("config");
    let runtime = RuntimeState::open(
        &unique_store_path("copilot-monthly"),
        &config,
        clock.clone(),
    )
    .expect("runtime");

    let reset = now + 10 * 24 * 60 * 60 * 1_000;
    runtime.seed_monthly_quota("copilot", 200, 200, reset);
    let reason = runtime.quota_exclusion("copilot").expect("excluded");
    assert!(reason.contains("monthly"), "{reason}");

    // A 403 monthly signal also opens the breaker for the reset window.
    runtime.observe_failure(
        "copilot",
        "gpt-4.1",
        FailureKind::Quota,
        Some(403),
        None,
        Some(std::time::Duration::from_secs(60 * 60)),
    );
    clock.set_ms(reset + 1);
    assert!(runtime.quota_exclusion("copilot").is_none());
}

#[tokio::test]
async fn exchange_failure_without_opt_in_is_unavailable_and_touches_no_account_host() {
    let fixture = Fixture::new(true, 1_800).without_exchange();
    let base = spawn_fixture(fixture.clone()).await;
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = Arc::new(CopilotAuth::with_endpoints(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock,
        endpoints(&base),
    ));
    let provider = provider(&base, auth);

    let error = match provider.list_models().await {
        Ok(_) => panic!("exchange failure must leave the provider unavailable"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("not available for this GitHub client"),
        "{error}"
    );
    assert!(!provider.is_available());
    assert_eq!(fixture.models_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.chat_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn direct_token_fallback_is_opt_in_and_warns_exactly_once() {
    let fixture = Fixture::new(true, 1_800).without_exchange();
    let base = spawn_fixture(fixture.clone()).await;
    let logs = init_logs();
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let auth = Arc::new(CopilotAuth::with_endpoints_and_fallback(
        Secret::new(GH_TOKEN),
        lanemux::provider::build_client().expect("client"),
        clock,
        endpoints(&base),
        true,
    ));
    let provider = provider(&base, auth.clone());

    let before = warning_count(&logs);
    auth.announce_direct_fallback();
    auth.announce_direct_fallback();
    assert_eq!(warning_count(&logs) - before, 1);

    let models = provider
        .list_models()
        .await
        .expect("direct fallback models");
    assert_eq!(models.len(), 1);
    assert_eq!(fixture.models_calls.load(Ordering::SeqCst), 1);
    assert!(provider.is_available());
    assert_eq!(auth.exchange_attempts(), 1);
}

#[test]
fn direct_token_fallback_is_not_read_from_ambient_env() {
    unsafe {
        std::env::set_var("LANEMUX_COPILOT_DIRECT_TOKEN_FALLBACK", "true");
        std::env::set_var("LANEMUX_DIRECT_TOKEN_FALLBACK", "true");
        std::env::set_var("COPILOT_TEST_ENV_TOKEN", GH_TOKEN);
    }
    let config = lanemux::config::Config::parse(
        r#"
[providers.copilot]
base_url = "https://api.githubcopilot.com"
auth = { type = "github_copilot", token = "env:COPILOT_TEST_ENV_TOKEN" }
"#,
    )
    .expect("config");
    assert!(!config.providers[0].direct_token_fallback);

    let config = lanemux::config::Config::parse(
        r#"
[providers.copilot]
base_url = "https://api.githubcopilot.com"
auth = { type = "github_copilot", token = "env:COPILOT_TEST_ENV_TOKEN" }
direct_token_fallback = true
"#,
    )
    .expect("config");
    assert!(config.providers[0].direct_token_fallback);
}

#[tokio::test]
async fn the_derived_token_never_reaches_logs_health_decisions_or_the_database() {
    let _guard = env_lock().lock().await;
    let logs = init_logs();
    let fixture = Fixture::new(true, 1_800);
    let base = spawn_fixture(fixture.clone()).await;
    let token = format!("{DERIVED_PREFIX}1");

    unsafe {
        std::env::set_var("COPILOT_TEST_GITHUB_TOKEN", GH_TOKEN);
        std::env::set_var(
            "LANEMUX_COPILOT_EXCHANGE_URL",
            format!("{base}/copilot_internal/v2/token"),
        );
        std::env::set_var(
            "LANEMUX_COPILOT_USER_URL",
            format!("{base}/copilot_internal/user"),
        );
        std::env::set_var("LANEMUX_COPILOT_BASE_URL", &base);
    }

    let config = format!(
        r#"
[router]
default_mode = "free"

[providers.copilot]
base_url = "{base}"
auth = {{ type = "github_copilot", token = "env:COPILOT_TEST_GITHUB_TOKEN" }}
free = {{ kind = "all" }}
"#
    );
    let options = lanemux::server::BootstrapOptions {
        clock: Arc::new(SystemClock),
        store_path: Some(unique_store_path("copilot-redaction")),
        models_dev: None,
        fetch_models_dev: false,
        admission: lanemux::server::AdmissionMode::Off,
        notifier: None,
    };
    let store_path = options.store_path.clone().expect("store path");
    let config = lanemux::config::Config::parse(&config).expect("config");
    let state = lanemux::server::bootstrap_with(config, Secret::new("client-key"), options)
        .await
        .expect("bootstrap");
    let app = lanemux::server::build_router(state.clone());
    let (base_url, handle) = spawn_app(app).await;

    let response = reqwest::Client::new()
        .post(format!("{base_url}/v1/chat/completions"))
        .bearer_auth("client-key")
        .json(&json!({
            "model": "copilot/gpt-4.1",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .expect("proxy request");
    assert!(response.status().is_success(), "{}", response.status());

    let health = reqwest::Client::new()
        .get(format!("{base_url}/_system/health"))
        .bearer_auth("client-key")
        .send()
        .await
        .expect("health")
        .text()
        .await
        .expect("health body");
    let decisions = reqwest::Client::new()
        .get(format!("{base_url}/_system/decisions"))
        .bearer_auth("client-key")
        .send()
        .await
        .expect("decisions")
        .text()
        .await
        .expect("decisions body");

    state.runtime.flush();
    let database = std::fs::read(&store_path).expect("database bytes");
    let database = String::from_utf8_lossy(&database);
    let logs = String::from_utf8_lossy(&logs.lock().expect("logs lock")).to_string();

    assert!(!health.contains(&token), "health leaked the token");
    assert!(!decisions.contains(&token), "decisions leaked the token");
    assert!(!database.contains(&token), "database leaked the token");
    assert!(!logs.contains(&token), "logs leaked the token");

    handle.abort();
}

#[tokio::test]
async fn init_reports_the_exchange_result_without_the_token() {
    let _guard = env_lock().lock().await;
    let fixture = Fixture::new(true, 1_800);
    let base = spawn_fixture(fixture.clone()).await;
    unsafe {
        std::env::set_var(
            "LANEMUX_COPILOT_EXCHANGE_URL",
            format!("{base}/copilot_internal/v2/token"),
        );
        std::env::set_var(
            "LANEMUX_COPILOT_USER_URL",
            format!("{base}/copilot_internal/user"),
        );
        std::env::set_var("LANEMUX_COPILOT_BASE_URL", &base);
    }

    struct Runner;
    impl lanemux::setup::CommandRunner for Runner {
        fn run(
            &self,
            program: &str,
            args: &[String],
            _stdin: Option<&str>,
        ) -> Result<lanemux::setup::CommandOutput, String> {
            if program == "gh" && args == ["auth", "token"] {
                return Ok(lanemux::setup::CommandOutput {
                    status: 0,
                    stdout: GH_TOKEN.to_owned(),
                    stderr: String::new(),
                });
            }
            Ok(lanemux::setup::CommandOutput {
                status: 1,
                stdout: String::new(),
                stderr: "not found".to_owned(),
            })
        }
    }

    let home = unique_store_path("copilot-init").with_extension("home");
    std::fs::create_dir_all(&home).expect("home");
    let env = lanemux::setup::SetupEnv {
        home: home.clone(),
        env: std::collections::HashMap::new(),
        runner: Arc::new(Runner),
        client: lanemux::provider::build_client().expect("client"),
        clock: Arc::new(ManualClock::new(1_700_000_000_000)),
        base_urls: std::collections::HashMap::new(),
        local_urls: std::collections::HashMap::new(),
        commands_enabled: true,
        interactive: false,
        lanemux_bin: std::path::PathBuf::from("/usr/local/bin/lanemux"),
        config_path: home.join("lanemux.toml"),
        state_dir: home.join("state"),
    };
    let options = lanemux::setup::InitOptions {
        yes: true,
        dry_run: true,
        no_service: true,
        no_probe: true,
        print_config: true,
        providers: vec!["copilot".to_owned()],
        allow_paid: false,
        copilot_direct: false,
        force: false,
        config_path: None,
    };
    let outcome = lanemux::setup::run_init(&env, &options)
        .await
        .expect("init");
    let verified = &outcome.verified[0];
    assert!(verified.failure.is_none(), "{:?}", verified.failure);
    assert_eq!(verified.models, 1);
    let note = verified.auth_note.as_deref().expect("auth note");
    assert!(note.contains("Copilot token expires"), "{note}");
    assert!(!note.contains(DERIVED_PREFIX));
}

#[tokio::test]
async fn doctor_reports_unavailable_by_default_and_labels_the_opt_in_path() {
    let _guard = env_lock().lock().await;
    let fixture = Fixture::new(true, 1_800).without_exchange();
    let base = spawn_fixture(fixture.clone()).await;
    unsafe {
        std::env::set_var(
            "LANEMUX_COPILOT_EXCHANGE_URL",
            format!("{base}/copilot_internal/v2/token"),
        );
        std::env::set_var(
            "LANEMUX_COPILOT_USER_URL",
            format!("{base}/copilot_internal/user"),
        );
        std::env::set_var("LANEMUX_COPILOT_BASE_URL", &base);
        std::env::set_var("COPILOT_DOCTOR_TOKEN", GH_TOKEN);
    }

    let home = unique_store_path("copilot-doctor").with_extension("home");
    std::fs::create_dir_all(&home).expect("home");
    let env = lanemux::setup::SetupEnv {
        home: home.clone(),
        env: std::collections::HashMap::new(),
        runner: Arc::new(NoCommands),
        client: lanemux::provider::build_client().expect("client"),
        clock: Arc::new(ManualClock::new(1_700_000_000_000)),
        base_urls: std::collections::HashMap::new(),
        local_urls: std::collections::HashMap::new(),
        commands_enabled: false,
        interactive: false,
        lanemux_bin: std::path::PathBuf::from("/usr/local/bin/lanemux"),
        config_path: home.join("lanemux.toml"),
        state_dir: home.join("state"),
    };
    lanemux::store::Database::open(&env.db_path()).expect("db");

    let base_config = format!(
        r#"
[providers.copilot]
base_url = "{base}"
auth = {{ type = "github_copilot", token = "env:COPILOT_DOCTOR_TOKEN" }}
free = {{ kind = "all" }}
"#
    );
    std::fs::write(&env.config_path, &base_config).expect("config");
    let report = lanemux::setup::run_doctor(&env).await.expect("doctor");
    assert!(!report.healthy, "{:?}", report.lines);
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.contains("not available for this GitHub client")),
        "{:?}",
        report.lines
    );

    std::fs::write(
        &env.config_path,
        format!("{base_config}\ndirect_token_fallback = true\n"),
    )
    .expect("opt-in config");
    let report = lanemux::setup::run_doctor(&env).await.expect("doctor");
    assert!(
        report.lines.iter().any(|line| line
            .contains("copilot: direct credential (client identity assumed: vscode-chat)")),
        "{:?}",
        report.lines
    );
}

#[derive(Clone, Default)]
struct CountingNotifier {
    calls: Arc<Mutex<Vec<(String, String)>>>,
}

impl lanemux::state::Notifier for CountingNotifier {
    fn notify(&self, title: &str, body: &str) {
        self.calls
            .lock()
            .expect("notifications lock")
            .push((title.to_owned(), body.to_owned()));
    }
}

impl CountingNotifier {
    fn count(&self) -> usize {
        self.calls.lock().expect("notifications lock").len()
    }

    fn text(&self) -> String {
        self.calls
            .lock()
            .expect("notifications lock")
            .iter()
            .map(|(title, body)| format!("{title}: {body}"))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

struct GhRunner;

impl lanemux::setup::CommandRunner for GhRunner {
    fn run(
        &self,
        program: &str,
        args: &[String],
        _stdin: Option<&str>,
    ) -> Result<lanemux::setup::CommandOutput, String> {
        let success = if program == "gh" && args == ["auth", "token"] {
            GH_TOKEN.to_owned()
        } else if matches!(program, "security" | "secret-tool") {
            String::new()
        } else {
            return Ok(lanemux::setup::CommandOutput {
                status: 1,
                stdout: String::new(),
                stderr: "not found".to_owned(),
            });
        };
        Ok(lanemux::setup::CommandOutput {
            status: 0,
            stdout: success,
            stderr: String::new(),
        })
    }
}

fn copilot_env(home: &std::path::Path, state_dir: std::path::PathBuf) -> lanemux::setup::SetupEnv {
    let dead = "http://127.0.0.1:9/v1".to_owned();
    lanemux::setup::SetupEnv {
        home: home.to_path_buf(),
        env: std::collections::HashMap::new(),
        runner: Arc::new(GhRunner),
        client: lanemux::provider::build_client().expect("client"),
        clock: Arc::new(ManualClock::new(1_700_000_000_000)),
        base_urls: std::collections::HashMap::new(),
        local_urls: ["ollama", "lmstudio", "vllm", "llamacpp"]
            .into_iter()
            .map(|name| (name.to_owned(), dead.clone()))
            .collect(),
        commands_enabled: true,
        interactive: false,
        lanemux_bin: std::path::PathBuf::from("/usr/local/bin/lanemux"),
        config_path: home.join(".config/lanemux/lanemux.toml"),
        state_dir,
    }
}

#[tokio::test]
async fn init_copilot_direct_writes_the_flag_once_and_stays_off_without_it() {
    let _guard = env_lock().lock().await;
    let fixture = Fixture::new(true, 1_800);
    let base = spawn_fixture(fixture.clone()).await;
    unsafe {
        std::env::set_var(
            "LANEMUX_COPILOT_EXCHANGE_URL",
            format!("{base}/copilot_internal/v2/token"),
        );
        std::env::set_var(
            "LANEMUX_COPILOT_USER_URL",
            format!("{base}/copilot_internal/user"),
        );
        std::env::set_var("LANEMUX_COPILOT_BASE_URL", &base);
    }

    let home = unique_store_path("copilot-direct-init").with_extension("home");
    std::fs::create_dir_all(&home).expect("home");
    let env = copilot_env(&home, home.join(".local/state/lanemux"));
    let options = lanemux::setup::InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        providers: vec!["copilot".to_owned()],
        copilot_direct: true,
        ..lanemux::setup::InitOptions::default()
    };
    lanemux::setup::run_init(&env, &options)
        .await
        .expect("init with direct fallback");
    let config = std::fs::read_to_string(&env.config_path).expect("config");
    assert_eq!(
        config.matches("direct_token_fallback = true").count(),
        1,
        "{config}"
    );

    // Re-running is idempotent: one line, still true.
    lanemux::setup::run_init(&env, &options)
        .await
        .expect("second init");
    let config = std::fs::read_to_string(&env.config_path).expect("config");
    assert_eq!(
        config.matches("direct_token_fallback = true").count(),
        1,
        "{config}"
    );

    // A fresh machine without the flag keeps M7's off default.
    let home = unique_store_path("copilot-direct-off").with_extension("home");
    std::fs::create_dir_all(&home).expect("home");
    let env = copilot_env(&home, home.join(".local/state/lanemux"));
    let options = lanemux::setup::InitOptions {
        yes: true,
        no_service: true,
        no_probe: true,
        providers: vec!["copilot".to_owned()],
        copilot_direct: false,
        ..lanemux::setup::InitOptions::default()
    };
    lanemux::setup::run_init(&env, &options)
        .await
        .expect("init");
    let config = std::fs::read_to_string(&env.config_path).expect("config");
    assert!(config.contains("direct_token_fallback = false"), "{config}");
    assert!(!config.contains("direct_token_fallback = true"), "{config}");
}

fn rejection_config(base: &str, notify: bool) -> String {
    format!(
        r#"
[router]
default_mode = "free"

[notify]
provider_rejected = {notify}

[providers.copilot]
base_url = "{base}"
auth = {{ type = "github_copilot", token = "env:COPILOT_SIGNAL_TOKEN" }}
free = {{ kind = "all" }}
direct_token_fallback = false
"#
    )
}

async fn send_pinned(base: &str) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{base}/v1/chat/completions"))
        .bearer_auth("client-key")
        .json(&json!({
            "model": "copilot/gpt-4.1",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .expect("proxy request")
}

#[tokio::test]
async fn a_copilot_401_notifies_once_rearms_after_success_and_never_leaks_the_token() {
    let _guard = env_lock().lock().await;
    let logs = init_logs();
    let fixture = Fixture::new(true, 1_800);
    let base = spawn_fixture(fixture.clone()).await;
    unsafe {
        std::env::set_var(
            "LANEMUX_COPILOT_EXCHANGE_URL",
            format!("{base}/copilot_internal/v2/token"),
        );
        std::env::set_var(
            "LANEMUX_COPILOT_USER_URL",
            format!("{base}/copilot_internal/user"),
        );
        std::env::set_var("LANEMUX_COPILOT_BASE_URL", &base);
        std::env::set_var("COPILOT_SIGNAL_TOKEN", GH_TOKEN);
    }

    let notifier = Arc::new(CountingNotifier::default());
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let store = unique_store_path("copilot-signal");
    let options = lanemux::server::BootstrapOptions {
        clock: clock.clone(),
        store_path: Some(store.clone()),
        models_dev: None,
        fetch_models_dev: false,
        admission: lanemux::server::AdmissionMode::Off,
        notifier: Some(notifier.clone()),
    };
    let config = lanemux::config::Config::parse(&rejection_config(&base, true)).expect("config");
    let state = lanemux::server::bootstrap_with(config, Secret::new("client-key"), options)
        .await
        .expect("bootstrap");
    let (proxy, handle) = spawn_app(lanemux::server::build_router(state.clone())).await;

    fixture.fail_chat(true);
    let before = rejection_warning_count(&logs);
    let response = send_pinned(&proxy).await;
    assert!(!response.status().is_success());
    for _ in 0..10 {
        let response = send_pinned(&proxy).await;
        assert!(!response.status().is_success());
    }
    assert_eq!(
        notifier.count(),
        1,
        "one notification per rejection episode"
    );
    assert_eq!(
        rejection_warning_count(&logs) - before,
        1,
        "one WARN per rejection episode"
    );

    let health = reqwest::Client::new()
        .get(format!("{proxy}/_system/health"))
        .bearer_auth("client-key")
        .send()
        .await
        .expect("health")
        .text()
        .await
        .expect("health body");
    assert!(health.contains("\"last_rejection\""), "{health}");
    assert!(health.contains("\"status\":401"), "{health}");
    assert!(health.contains("stale token"), "{health}");

    state.runtime.flush();
    let database = lanemux::store::Database::open_readonly(&store).expect("database");
    let rejection = database
        .load_rejections()
        .expect("rejections")
        .pop()
        .expect("one rejection");
    assert_eq!(rejection.status, 401);
    assert!(rejection.message.contains("stale token"), "{rejection:?}");

    assert!(
        !notifier.text().contains(GH_TOKEN),
        "notification leaked token"
    );
    assert!(!health.contains(GH_TOKEN), "health leaked token");
    assert!(
        !String::from_utf8_lossy(&logs.lock().expect("logs lock")).contains(GH_TOKEN),
        "logs leaked token"
    );

    // A success re-arms the signal, so the next rejection notifies again.
    fixture.fail_chat(false);
    let response = send_pinned(&proxy).await;
    assert!(response.status().is_success(), "{}", response.status());
    clock.advance_secs(1);
    fixture.fail_chat(true);
    let response = send_pinned(&proxy).await;
    assert!(!response.status().is_success());
    assert_eq!(notifier.count(), 2, "success must re-arm the signal");
    assert_eq!(rejection_warning_count(&logs) - before, 2);

    handle.abort();
}

#[tokio::test]
async fn notify_false_keeps_the_warn_and_the_doctor_line() {
    let _guard = env_lock().lock().await;
    let logs = init_logs();
    let fixture = Fixture::new(true, 1_800);
    let base = spawn_fixture(fixture.clone()).await;
    unsafe {
        std::env::set_var(
            "LANEMUX_COPILOT_EXCHANGE_URL",
            format!("{base}/copilot_internal/v2/token"),
        );
        std::env::set_var(
            "LANEMUX_COPILOT_USER_URL",
            format!("{base}/copilot_internal/user"),
        );
        std::env::set_var("LANEMUX_COPILOT_BASE_URL", &base);
        std::env::set_var("COPILOT_SIGNAL_TOKEN", GH_TOKEN);
    }

    let directory = unique_store_path("copilot-notify-off").with_extension("dir");
    std::fs::create_dir_all(&directory).expect("state dir");
    let store = directory.join("lanemux.db");
    let home = directory.join("home");
    std::fs::create_dir_all(&home).expect("home");
    let config_text = rejection_config(&base, false);
    let env = copilot_env(&home, directory.clone());
    std::fs::create_dir_all(env.config_path.parent().expect("parent")).expect("config dir");
    std::fs::write(&env.config_path, &config_text).expect("config");

    let notifier = Arc::new(CountingNotifier::default());
    let options = lanemux::server::BootstrapOptions {
        clock: env.clock.clone(),
        store_path: Some(store.clone()),
        models_dev: None,
        fetch_models_dev: false,
        admission: lanemux::server::AdmissionMode::Off,
        notifier: Some(notifier.clone()),
    };
    let config = lanemux::config::Config::parse(&config_text).expect("config");
    let state = lanemux::server::bootstrap_with(config, Secret::new("client-key"), options)
        .await
        .expect("bootstrap");
    let (proxy, handle) = spawn_app(lanemux::server::build_router(state.clone())).await;

    fixture.fail_chat(true);
    let before = rejection_warning_count(&logs);
    let response = send_pinned(&proxy).await;
    assert!(!response.status().is_success());
    assert_eq!(notifier.count(), 0, "notification must be suppressed");
    assert_eq!(rejection_warning_count(&logs) - before, 1, "WARN stays");
    state.runtime.flush();

    let report = lanemux::setup::run_doctor(&env).await.expect("doctor");
    let text = report.lines.join("\n");
    assert!(text.contains("last rejection"), "{text}");
    assert!(text.contains("HTTP 401"), "{text}");
    assert!(text.contains("stale token"), "{text}");
    assert!(text.contains("direct_token_fallback = false"), "{text}");
    assert!(!text.contains(GH_TOKEN), "doctor leaked token");

    handle.abort();
}

struct NoCommands;
impl lanemux::setup::CommandRunner for NoCommands {
    fn run(
        &self,
        _program: &str,
        _args: &[String],
        _stdin: Option<&str>,
    ) -> Result<lanemux::setup::CommandOutput, String> {
        Ok(lanemux::setup::CommandOutput {
            status: 1,
            stdout: String::new(),
            stderr: "commands disabled".to_owned(),
        })
    }
}

#[tokio::test]
async fn the_provider_factory_no_longer_reports_copilot_as_unimplemented() {
    let spec = ProviderSpec {
        id: "copilot".to_owned(),
        base_url: "https://api.githubcopilot.com".to_owned(),
        auth: AuthStrategy::GitHubCopilot {
            token: SecretRef::from_resolved("gh:cli", Secret::new(GH_TOKEN)),
        },
        free: FreeRule::All,
        limits: Limits::default(),
        headers: Default::default(),
        pricing: ProviderPricing::default(),
        metered: false,
        direct_token_fallback: false,
        manual_models: Vec::new(),
    };
    let provider =
        lanemux::server::build_provider(spec, lanemux::provider::build_client().expect("client"));
    assert!(provider.is_available());
}

fn unique_store_path(tag: &str) -> std::path::PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("test-tmp");
    std::fs::create_dir_all(&directory).expect("test tmp dir");
    let index = COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = directory.join(format!("{tag}-{}-{index}.db", std::process::id()));
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
    path
}

async fn spawn_app(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind app");
    let address = listener.local_addr().expect("app address");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve app");
    });
    (format!("http://{address}"), handle)
}

// A separate subscriber is enough because this test file is one binary.
static LOGS: std::sync::OnceLock<Arc<Mutex<Vec<u8>>>> = std::sync::OnceLock::new();

#[derive(Clone)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("logs lock").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
    type Writer = Capture;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn warning_count(logs: &Arc<Mutex<Vec<u8>>>) -> usize {
    String::from_utf8_lossy(&logs.lock().expect("logs lock"))
        .matches("Copilot direct-token fallback is enabled")
        .count()
}

fn rejection_warning_count(logs: &Arc<Mutex<Vec<u8>>>) -> usize {
    String::from_utf8_lossy(&logs.lock().expect("logs lock"))
        .matches("provider credential rejected")
        .count()
}

fn init_logs() -> Arc<Mutex<Vec<u8>>> {
    let logs = LOGS
        .get_or_init(|| Arc::new(Mutex::new(Vec::new())))
        .clone();
    let _ = tracing_subscriber::fmt()
        .with_writer(Capture(logs.clone()))
        .with_ansi(false)
        .try_init();
    logs
}

// Tests that mutate process environment must not race each other.
static ENV_LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();

fn env_lock() -> &'static tokio::sync::Mutex<()> {
    ENV_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}
