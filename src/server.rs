//! The front door: OpenAI-compatible routes, local bearer auth, streaming
//! passthrough, live state and the small admin surface.
//!
//! M2 adds measured state to the M1 skeleton: every outcome feeds the breaker,
//! every dispatch takes quota, every response charges the spend ledger at the
//! dispatch-time price, and eligibility reads all three.

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::header::{
    AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, ORIGIN, RETRY_AFTER, WWW_AUTHENTICATE,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router as AxumRouter};
use futures_util::Stream;
use futures_util::stream::{self, StreamExt};
use serde_json::{Value, json};
use tokio::time::timeout_at;
use tracing::{info, warn};

use crate::catalog::{self, Catalog};
use crate::clock::{self, Clock, SystemClock};
use crate::compression::{self, CompressionChoice, CompressionReport, CompressionSource};
use crate::config::{AuthMode, Config};
use crate::mode::Class;
use crate::model::Capabilities;
use crate::pricing::{ModelsDev, PriceBook};
use crate::provider::{
    ByteStream, ChatBody, ChatRequest, ChatResponse, HttpProvider, Provider, UnavailableProvider,
    UpstreamError, build_client,
};
use crate::router::{Decision, Excluded, RouteArm, RouteError, RouteRequest, Router};
use crate::secret::Secret;
use crate::spec::ProviderSpec;
use crate::state::{FailureKind, RuntimeState};
use crate::stats::{
    LastErrorView, ModeStatsView, ProviderStatsView, QuotaView, RPM_WINDOW_SECONDS, StatsResponse,
    TodayView, TotalsView,
};
use crate::store::{self, EndpointRecord, RequestRecord};
use crate::sync::Scheduler;

const DECISION_HEADER: &str = "x-lanemux-decision";
const WARNING_HEADER: &str = "x-lanemux-warning";
const FAILOVER_HEADER: &str = "x-lanemux-failover";
const COMPRESSION_HEADER: &str = "x-lanemux-compression";
const COMPRESSION_REQUEST_HEADER: &str = "x-lanemux-compression";
const MODE_HEADER: &str = "x-lanemux-mode";
const SESSION_HEADER: &str = "x-session-id";
const CATALOG_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
const USAGE_TAIL_BYTES: usize = 256 * 1024;
const SYNC_POLL: Duration = Duration::from_millis(500);

/// How [`bootstrap`] is parameterised. Production uses the defaults; tests
/// inject a manual clock and a temporary database so no network or real state
/// directory is touched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionMode {
    Enforce,
    Off,
}

impl AdmissionMode {
    pub fn enforce(self) -> bool {
        matches!(self, Self::Enforce)
    }
}

pub struct BootstrapOptions {
    pub clock: Arc<dyn Clock>,
    pub store_path: Option<PathBuf>,
    pub models_dev: Option<Arc<ModelsDev>>,
    /// Fetch models.dev once at startup. Never true in tests.
    pub fetch_models_dev: bool,
    /// M4 gates routing on observed evidence. Tests inject declared caps with
    /// `Off`; production defaults to `Enforce`.
    pub admission: AdmissionMode,
    /// Test seam for desktop notifications. `None` uses a no-op sink; `serve`
    /// injects the macOS `osascript` notifier explicitly.
    pub notifier: Option<Arc<dyn crate::state::Notifier>>,
}

impl Default for BootstrapOptions {
    fn default() -> Self {
        Self {
            clock: Arc::new(SystemClock),
            store_path: None,
            models_dev: None,
            fetch_models_dev: false,
            admission: AdmissionMode::Enforce,
            notifier: None,
        }
    }
}

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub providers: Arc<Vec<Arc<dyn Provider>>>,
    /// Hot-swapped by the sync loop; readers take a cheap Arc clone.
    pub catalog: Arc<RwLock<Arc<Catalog>>>,
    pub router: Arc<Router>,
    pub key: Arc<Secret>,
    pub runtime: Arc<RuntimeState>,
    pub pricing: Arc<RwLock<Arc<PriceBook>>>,
    pub sync: Arc<Mutex<Scheduler>>,
    pub client: reqwest::Client,
    /// Whether this process should refresh models.dev with the sync.
    pub refresh_models_dev: bool,
    pub evidence: Arc<RwLock<crate::admission::Evidence>>,
    pub admission_mode: AdmissionMode,
}

impl AppState {
    pub fn catalog(&self) -> Arc<Catalog> {
        self.catalog.read().expect("catalog lock").clone()
    }

    pub fn set_catalog(&self, catalog: Catalog) {
        *self.catalog.write().expect("catalog lock") = Arc::new(catalog);
    }

    pub fn price_book(&self) -> Arc<PriceBook> {
        self.pricing.read().expect("pricing lock").clone()
    }

    /// Re-apply admission evidence to the current catalog after probes land.
    pub fn refresh_catalog_evidence(&self) {
        let mut catalog = (*self.catalog()).clone();
        let evidence = self.evidence.read().expect("evidence lock").clone();
        catalog::apply_evidence(&mut catalog, &evidence, self.admission_mode.enforce());
        self.set_catalog(catalog);
    }

    fn note_sync_error(&self, provider: &str, kind: FailureKind) {
        let now = self.runtime.now_ms();
        let severe = matches!(kind, FailureKind::NotFound | FailureKind::Quota);
        self.sync
            .lock()
            .expect("sync lock")
            .record_error(provider, now, severe);
    }
}

/// Load the catalog and build everything the HTTP layer needs. A dead provider
/// is recorded as unhealthy; it never prevents the gateway from starting.
pub async fn bootstrap(config: Config, key: Secret) -> anyhow::Result<AppState> {
    bootstrap_with(config, key, BootstrapOptions::default()).await
}

pub async fn bootstrap_with(
    config: Config,
    key: Secret,
    options: BootstrapOptions,
) -> anyhow::Result<AppState> {
    let client = build_client().context("building the upstream HTTP client")?;

    let mut models_dev = options.models_dev.clone();
    if options.fetch_models_dev && models_dev.is_none() {
        match crate::pricing::fetch_models_dev(&client).await {
            Ok(catalog) => {
                info!(
                    models = catalog.model_count(),
                    providers = catalog.provider_count(),
                    "loaded models.dev prices"
                );
                models_dev = Some(Arc::new(catalog));
            }
            Err(error) => {
                warn!(%error, "models.dev is unavailable; prices fall back to provider and config")
            }
        }
    }

    let price_book = Arc::new(PriceBook::new(config.pricing_overrides.clone(), models_dev));

    let providers = config
        .providers
        .iter()
        .map(|spec| build_provider(spec.clone(), client.clone()))
        .collect::<Vec<_>>();
    let mut catalog = catalog::discover(&providers, CATALOG_TIMEOUT, &price_book).await;
    let clock = options.clock.clone();
    let router = Router::configured(
        config.modes.clone(),
        config.router.default_mode.clone(),
        config.router.hedge_after_ms,
        config.router.sticky_ttl_minutes,
        crate::quality::QualityTable::from_config_with_models(
            &config.quality,
            &config.quality_models,
        ),
        clock.clone(),
    )
    .with_policy(crate::router::RoutingPolicy {
        scarcity: config.router.scarcity,
        scarcity_weight: config.router.scarcity_weight,
        numeric_heuristic: config.router.numeric_heuristic,
        free_metered_allow: config.router.free_metered_allow.clone(),
    });

    let store_path = options
        .store_path
        .clone()
        .unwrap_or_else(store::default_db_path);
    let runtime = match options.notifier.clone() {
        Some(notifier) => {
            RuntimeState::open_with_notifier(&store_path, &config, options.clock.clone(), notifier)
        }
        None => RuntimeState::open(&store_path, &config, options.clock.clone()),
    }
    .with_context(|| format!("opening state at {}", store_path.display()))?;
    let evidence = crate::admission::Evidence::from_records(
        crate::store::load_evidence(&store_path).unwrap_or_default(),
    );
    catalog::apply_evidence(&mut catalog, &evidence, options.admission.enforce());
    let now = runtime.now_ms();
    runtime.persist_endpoints(endpoint_records(&catalog, now));
    // A provider that exchanged a credential during catalog discovery can
    // report its real monthly allowance; adopt it before the first route.
    for provider in &providers {
        if let Some(quota) = provider.monthly_quota() {
            runtime.seed_monthly_quota(provider.id(), quota.limit, quota.used, quota.reset_at);
        }
    }

    let state = AppState {
        config: Arc::new(config),
        providers: Arc::new(providers),
        catalog: Arc::new(RwLock::new(Arc::new(catalog))),
        router: Arc::new(router),
        key: Arc::new(key),
        runtime: Arc::new(runtime),
        pricing: Arc::new(RwLock::new(price_book)),
        sync: Arc::new(Mutex::new(Scheduler::new(now))),
        client,
        refresh_models_dev: options.fetch_models_dev,
        evidence: Arc::new(RwLock::new(evidence)),
        admission_mode: options.admission,
    };

    Ok(state)
}

pub fn build_provider(spec: ProviderSpec, client: reqwest::Client) -> Arc<dyn Provider> {
    if spec.is_local_transport() {
        let reason = if spec.id == "apple" {
            "Apple Intelligence now speaks HTTP on loopback; update the apple preset"
        } else {
            "stdio providers are not implemented yet; use an http(s) base_url"
        };
        return Arc::new(UnavailableProvider::new(spec, reason));
    }

    Arc::new(HttpProvider::new(spec, client))
}

pub fn build_router(state: AppState) -> AxumRouter {
    let origin_guard = axum::middleware::from_fn_with_state(state.clone(), reject_browser_origin);
    AxumRouter::new()
        .route("/v1/models", get(list_models))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/_system/health", get(health))
        .route("/_system/catalog", get(catalog))
        .route("/_system/decisions", get(decisions))
        .route("/_system/route", get(route_preview))
        .route("/_system/stats", get(stats))
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(origin_guard)
        .with_state(state)
}

/// Loopback trust mode must never be reachable from a browser page. A page
/// always sends `Origin`; command-line clients do not. Refusing here, before
/// routing, covers every route including the fallback and preflight requests.
async fn reject_browser_origin(
    State(state): State<AppState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if state.config.server.auth == AuthMode::None && request.headers().contains_key(ORIGIN) {
        return ApiError::origin_refused().into_response();
    }
    next.run(request).await
}

async fn list_models(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    authorize(&state, &headers)?;
    let catalog = state.catalog();

    let mut data = Vec::with_capacity(
        2 + state.config.modes.len() * Class::ALL.len() * 2 + catalog.endpoints.len(),
    );
    data.push(virtual_model_json(
        "auto",
        &state.config.router.default_mode,
        Class::Auto,
        false,
    ));
    data.push(virtual_model_json(
        "auto-raw",
        &state.config.router.default_mode,
        Class::Auto,
        true,
    ));
    for mode in &state.config.modes {
        for (model_id, class) in mode.model_ids() {
            data.push(virtual_model_json(&model_id, &mode.id, class, false));
            data.push(virtual_model_json(
                &format!("{model_id}-raw"),
                &mode.id,
                class,
                true,
            ));
        }
    }

    for endpoint in &catalog.endpoints {
        data.push(json!({
            "id": format!("{}/{}", endpoint.provider_id, endpoint.model.id),
            "object": "model",
            "created": 0,
            "owned_by": &endpoint.provider_id,
            "lanemux": {
                "provider": &endpoint.provider_id,
                "upstream_id": &endpoint.model.id,
                "free": endpoint.free,
                "metered": endpoint.metered,
                "context_length": endpoint.model.context_length,
                "capabilities": capabilities_json(endpoint.model.capabilities),
                "admission": endpoint.admission.as_str(),
                "admission_reason": match &endpoint.admission {
                    crate::catalog::AdmissionStatus::Unproven(reason)
                    | crate::catalog::AdmissionStatus::Failed(reason) => Some(reason.clone()),
                    _ => None,
                },
                "observed": endpoint.observed.map(|observed| json!({
                    "smoke": observed.smoke,
                    "tools": observed.tools,
                    "json_schema": observed.json_schema,
                    "context": observed.context,
                })),
                "price_known": endpoint.price.is_some(),
            }
        }));
    }

    Ok(respond(
        Json(json!({"object": "list", "data": data})).into_response(),
        "none/none why=catalog",
    ))
}

fn virtual_model_json(id: &str, mode: &str, class: Class, raw: bool) -> Value {
    let requirements = class.requirements();
    json!({
        "id": id,
        "object": "model",
        "created": 0,
        "owned_by": "lanemux",
        "lanemux": {
            "virtual": true,
            "mode": mode,
            "class": class.as_str(),
            "compression": if raw { "off" } else { "inherit" },
            "requires": {
                "tools": requirements.tools,
                "vision": requirements.vision,
                "json_schema": requirements.json_schema,
                "min_context": requirements.min_context,
            }
        }
    })
}

async fn chat_completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    authorize(&state, &headers)?;

    let mut payload: Value = serde_json::from_slice(&body).map_err(|error| {
        ApiError::bad_request(format!("request body is not valid JSON: {error}"))
    })?;
    let object = payload
        .as_object()
        .ok_or_else(|| ApiError::bad_request("request body must be a JSON object"))?;
    let model = object
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::bad_request("request body must include a string `model`"))?;

    let header_mode = headers
        .get(MODE_HEADER)
        .and_then(|value| value.to_str().ok());
    let session_header = headers
        .get(SESSION_HEADER)
        .and_then(|value| value.to_str().ok());
    let compression_choice = compression_choice(&headers)?;

    let route_request = state
        .router
        .request_with_session(model, header_mode, session_header, &payload)
        .map_err(ApiError::from_route)?;
    // Compression is one global setting, not a per-mode lever. Pinned
    // `<provider>/<model>` requests are not a mode and keep their body.
    let compress_this = route_request.mode_id().is_some();
    let policy = state.config.compression.mode;
    // Snapshot the pre-compression estimate: an over-cap request that later
    // fits on-device must report `degraded=compressed`.
    let was_over_cap = compress_this
        && route_request.estimate.input_tokens.saturating_add(
            route_request
                .estimate
                .max_tokens
                .min(crate::router::ON_DEVICE_CONTEXT),
        ) > crate::router::ON_DEVICE_CONTEXT;
    // Requirement detection happened inside `request_with_session`; the
    // rewrite runs here so the estimate below, and therefore admission and the
    // ledger, see the compressed prompt. An explicit header wins over a
    // `-raw` model id, which wins over the global setting.
    let (compressed, compression) = if compress_this {
        let (chosen, source, forced_off) = resolve_compression(
            policy,
            state.config.compression.enabled,
            route_request.raw,
            compression_choice,
        );
        if forced_off {
            (
                payload.clone(),
                CompressionReport::suppressed(chosen, source, &payload),
            )
        } else {
            compression::apply_with_source(chosen, &payload, &state.config.compression, source)
        }
    } else {
        (payload.clone(), CompressionReport::none())
    };
    let mut route_request = route_request;
    if compress_this {
        payload = compressed;
        route_request.estimate = crate::router::RequestEstimate::from_body(&payload);
    }

    let catalog = state.catalog();
    // The global pass above already gave an over-cap request its one caveman
    // rewrite. If that still does not fit the on-device window, the ladder
    // gives up; it never compresses the same prompt a second time.
    let plan = state
        .router
        .plan_with(&route_request, &catalog, state.runtime.as_ref())
        .map_err(ApiError::from_route)?;
    let mut decision = plan.decision;
    let mut fallbacks = plan.fallbacks;
    let compression = compress_this.then_some(compression);
    let on_device_compressed = was_over_cap
        && decision.degraded.iter().any(|step| step == "on-device")
        && compression.as_ref().is_some_and(|report| report.applied);
    state.router.mark_compression(&mut decision, compression);
    if on_device_compressed {
        state.router.mark_degraded(&mut decision, "compressed");
    }

    // Reserve the worst-case spend first. This is the atomic half of budget
    // admission: two concurrent requests cannot both take the last cent.
    let mut reserved = reserve_first(&state, &decision, &route_request)?;

    // Every upstream this request could not use: an attempt that failed, or a
    // candidate skipped because its breaker/quota window is still cooling.
    let mut exhausted: Vec<Exhausted> = Vec::new();
    let max_attempts = state.config.router.max_attempts.max(1) as usize;
    let mut attempts = 0usize;
    let estimate = route_request.estimate;

    loop {
        attempts += 1;
        let provider = state
            .providers
            .iter()
            .find(|provider| provider.id() == decision.provider_id)
            .cloned()
            .ok_or_else(|| {
                ApiError::internal(format!(
                    "catalog selected provider `{}`, which is not configured",
                    decision.provider_id
                ))
            })?;

        // Reserve and dispatch the hedge arm only when the router planned one
        // and admission still has room. A failed reservation simply drops the
        // hedge; it never fails the primary.
        let active_hedge = prepare_hedge(&state, &decision);

        // Optimistic quota reservation before dispatch. A failed request still
        // spent a slot upstream; only the headers or a 429 can correct it.
        state.runtime.take_quota(&decision.provider_id);
        let started = Instant::now();

        let outcome = if let Some((arm, hedge_provider, hedge_reserved)) = active_hedge {
            let primary_request =
                rewrite_body(payload.clone(), &decision.model_id, decision.max_tokens);
            let hedge_request = rewrite_body(payload.clone(), &arm.model_id, arm.max_tokens);
            hedged_completion(
                state.clone(),
                provider,
                hedge_provider,
                primary_request,
                hedge_request,
                decision.clone(),
                arm,
                reserved,
                hedge_reserved,
                estimate,
            )
            .await
        } else {
            // The body is passed through; only the model id and the clamped
            // `max_tokens` are rewritten. Tool definitions are never
            // round-tripped through a narrower struct.
            let request = rewrite_body(payload.clone(), &decision.model_id, decision.max_tokens);
            match provider.chat(request).await {
                Ok(upstream) => Ok(settle_arm(
                    &state, &decision, estimate, upstream, None, started, reserved,
                )),
                Err(error) => {
                    let latency_ms = started.elapsed().as_millis() as u64;
                    let kind = FailureKind::from_upstream(&error);
                    state.runtime.observe_failure(
                        &decision.provider_id,
                        &decision.model_id,
                        kind,
                        error.status_code(),
                        Some(latency_ms),
                        error.retry_after(),
                    );
                    state.note_sync_error(&decision.provider_id, kind);
                    sync_credential_rejection(&state, &decision.provider_id, kind);
                    release_reservation(&state, &decision, reserved);
                    state.router.break_pin(decision.session.as_deref());
                    state.runtime.record_request(RequestRecord {
                        at: state.runtime.now_ms(),
                        provider: decision.provider_id.clone(),
                        model: decision.model_id.clone(),
                        mode: decision.mode.clone(),
                        prompt_tokens: None,
                        completion_tokens: None,
                        cost_usd: None,
                        estimated: false,
                        latency_ms: Some(latency_ms),
                        outcome: format!("error:{}", kind.as_str()),
                        compression: decision
                            .compression
                            .as_ref()
                            .map(CompressionReport::log_value),
                    });
                    Err(AttemptFailure::single(
                        &decision.provider_id,
                        &decision.model_id,
                        error,
                    ))
                }
            }
        };

        match outcome {
            Ok(response) => return Ok(with_failover_header(response, &exhausted)),
            Err(failure) => {
                let retryable = failure.retryable();
                exhausted.extend(failure.exhausted);
                if !retryable || attempts >= max_attempts {
                    return Err(exhausted_error(&exhausted, &decision));
                }
                match next_dispatch(&state, &mut fallbacks, &decision, &mut exhausted) {
                    Some((next, next_reserved)) => {
                        decision = next;
                        reserved = next_reserved;
                    }
                    None => return Err(exhausted_error(&exhausted, &decision)),
                }
            }
        }
    }
}

// ---- failover -----------------------------------------------------------

/// One upstream a request could not use, with its reason and cool-down.
/// Attempted failures and skipped cooling candidates share the list so the
/// final error names every endpoint and retry-after the request saw.
struct Exhausted {
    provider: String,
    model: Option<String>,
    kind: Option<FailureKind>,
    reason: String,
    retry_after: Option<Duration>,
    /// The original failure, kept so a single-upstream error is byte-for-byte
    /// the response it always was.
    error: Option<UpstreamError>,
}

impl Exhausted {
    fn from_upstream(provider: &str, model: &str, error: &UpstreamError) -> Self {
        Self {
            provider: provider.to_owned(),
            model: Some(model.to_owned()),
            kind: Some(FailureKind::from_upstream(error)),
            reason: error.to_string(),
            retry_after: error.retry_after(),
            error: Some(error.clone()),
        }
    }

    fn skipped(
        provider: &str,
        model: &str,
        kind: Option<FailureKind>,
        reason: String,
        retry_after: Option<Duration>,
    ) -> Self {
        Self {
            provider: provider.to_owned(),
            model: Some(model.to_owned()),
            kind,
            reason,
            retry_after,
            error: None,
        }
    }

    fn label(&self) -> String {
        match &self.model {
            Some(model) => format!("{}/{}", self.provider, model),
            None => self.provider.clone(),
        }
    }
}

/// Why one dispatch attempt produced no response. `retryable` is true only
/// when every upstream that failed is worth trying elsewhere.
struct AttemptFailure {
    exhausted: Vec<Exhausted>,
    retryable: bool,
}

impl AttemptFailure {
    fn single(provider: &str, model: &str, error: UpstreamError) -> Self {
        Self {
            retryable: retryable(&error),
            exhausted: vec![Exhausted::from_upstream(provider, model, &error)],
        }
    }

    fn pair(first: (&str, &str, UpstreamError), second: (&str, &str, UpstreamError)) -> Self {
        Self {
            retryable: retryable(&first.2) && retryable(&second.2),
            exhausted: vec![
                Exhausted::from_upstream(first.0, first.1, &first.2),
                Exhausted::from_upstream(second.0, second.1, &second.2),
            ],
        }
    }

    fn retryable(&self) -> bool {
        self.retryable
    }
}

/// Whether another endpoint could plausibly succeed. A 429, a spent quota, a
/// 5xx or a network error is the upstream's problem; a malformed request, a
/// missing model or a credential error would fail everywhere it was replayed.
fn retryable(error: &UpstreamError) -> bool {
    matches!(
        FailureKind::from_upstream(error),
        FailureKind::RateLimit | FailureKind::Quota | FailureKind::Server | FailureKind::Network
    )
}

fn reserve_amount(state: &AppState, mode: Option<&str>, worst_case: f64) -> Result<f64, String> {
    match mode {
        Some(mode_id) => {
            let mode = state
                .config
                .mode(mode_id)
                .ok_or_else(|| format!("unknown mode `{mode_id}`"))?;
            state.runtime.try_reserve_budget(mode, worst_case)
        }
        None => Ok(0.0),
    }
}

/// The first reservation keeps its historical failure shape: a 503 naming the
/// endpoint and the budget reason.
fn reserve_first(
    state: &AppState,
    decision: &Decision,
    route_request: &RouteRequest,
) -> Result<f64, ApiError> {
    reserve_amount(state, decision.mode.as_deref(), decision.worst_case).map_err(|reason| {
        ApiError::from_route(RouteError::NoEligible {
            model: route_request.raw_model.clone(),
            mode: decision.mode.clone().unwrap_or_default(),
            excluded: vec![Excluded {
                provider: decision.provider_id.clone(),
                model: Some(decision.model_id.clone()),
                reason,
            }],
            retry_after: None,
        })
    })
}

/// Reserve and return the hedge arm only when the router planned one and
/// admission still has room. A failed reservation drops the hedge; it never
/// fails the primary.
fn prepare_hedge(
    state: &AppState,
    decision: &Decision,
) -> Option<(RouteArm, Arc<dyn Provider>, f64)> {
    let arm = decision.hedge.clone()?;
    let hedge_provider = state
        .providers
        .iter()
        .find(|provider| provider.id() == arm.provider_id)
        .cloned()?;
    let hedge_reserved = reserve_amount(state, decision.mode.as_deref(), arm.worst_case).ok()?;
    Some((arm, hedge_provider, hedge_reserved))
}

/// The next endpoint in the planned order that is neither already tried nor
/// cooling down. A cooling candidate is skipped with its retry-after recorded,
/// never slept on.
fn next_dispatch(
    state: &AppState,
    fallbacks: &mut Vec<RouteArm>,
    base: &Decision,
    exhausted: &mut Vec<Exhausted>,
) -> Option<(Decision, f64)> {
    while !fallbacks.is_empty() {
        let arm = fallbacks.remove(0);
        let already_tried = exhausted.iter().any(|entry| {
            entry.provider == arm.provider_id
                && entry.model.as_deref() == Some(arm.model_id.as_str())
        });
        if already_tried {
            continue;
        }
        if !state
            .providers
            .iter()
            .any(|provider| provider.id() == arm.provider_id)
        {
            continue;
        }
        let mode = base
            .mode
            .as_deref()
            .and_then(|mode_id| state.config.mode(mode_id));
        if let Some(reason) =
            state
                .runtime
                .admission_exclusion(&arm.provider_id, &arm.model_id, mode, arm.worst_case)
        {
            let retry_after = cooling_remaining(state, &arm.provider_id, &arm.model_id);
            exhausted.push(Exhausted::skipped(
                &arm.provider_id,
                &arm.model_id,
                None,
                reason,
                retry_after,
            ));
            continue;
        }
        let reserved = match reserve_amount(state, base.mode.as_deref(), arm.worst_case) {
            Ok(reserved) => reserved,
            Err(reason) => {
                exhausted.push(Exhausted::skipped(
                    &arm.provider_id,
                    &arm.model_id,
                    None,
                    reason,
                    None,
                ));
                continue;
            }
        };
        tracing::warn!(
            from = %format!("{}/{}", base.provider_id, base.model_id),
            to = %format!("{}/{}", arm.provider_id, arm.model_id),
            "upstream unavailable; failing over"
        );
        let decision = state.router.next_attempt(base, &arm);
        return Some((decision, reserved));
    }
    None
}

/// Millis until an endpoint's breaker and every exhausted quota window are
/// clear again. The later of the two is the honest wait.
fn cooling_remaining(state: &AppState, provider: &str, model: &str) -> Option<Duration> {
    let now = state.runtime.now_ms();
    let breaker = state
        .runtime
        .breaker_view(provider, model)
        .open_until
        .map(|until| Duration::from_millis((until - now).max(0) as u64));
    let quota = state
        .runtime
        .quota_snapshot()
        .into_iter()
        .filter(|(row_provider, _, _)| row_provider == provider)
        .filter_map(|(_, _, window)| window.exhausted_until)
        .filter(|until| *until > now)
        .map(|until| Duration::from_millis((until - now) as u64))
        .min();
    match (breaker, quota) {
        (Some(breaker), Some(quota)) => Some(breaker.max(quota)),
        (breaker, quota) => breaker.or(quota),
    }
}

/// Name the upstreams that were exhausted on a successful failover, so the
/// response itself says where the answer did not come from.
fn with_failover_header(mut response: Response, exhausted: &[Exhausted]) -> Response {
    if exhausted.is_empty() {
        return response;
    }
    let value = exhausted
        .iter()
        .map(Exhausted::label)
        .collect::<Vec<_>>()
        .join(",");
    if let Ok(value) = HeaderValue::from_str(&value) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(FAILOVER_HEADER), value);
    }
    response
}

/// The final error after every planned endpoint was tried or skipped. A single
/// failure keeps the exact upstream mapping it always had; a failover
/// exhaustion lists every upstream and retry-after it saw.
fn exhausted_error(exhausted: &[Exhausted], decision: &Decision) -> ApiError {
    if let [only] = exhausted {
        if let Some(error) = &only.error {
            return ApiError::from_upstream(error.clone(), decision);
        }
    }

    let mut lines = Vec::new();
    let mut entries = Vec::new();
    let mut retry_after: Option<u64> = None;
    let mut status = StatusCode::SERVICE_UNAVAILABLE;
    for entry in exhausted {
        lines.push(format!("{}: {}", entry.label(), entry.reason));
        entries.push(Excluded {
            provider: entry.provider.clone(),
            model: entry.model.clone(),
            reason: entry.reason.clone(),
        });
        if let Some(after) = entry.retry_after {
            retry_after =
                Some(retry_after.map_or(after.as_secs(), |current| current.min(after.as_secs())));
        }
        match entry.kind {
            Some(FailureKind::RateLimit) => status = StatusCode::TOO_MANY_REQUESTS,
            Some(
                FailureKind::Quota | FailureKind::Auth | FailureKind::Server | FailureKind::Network,
            ) if status != StatusCode::TOO_MANY_REQUESTS => status = StatusCode::BAD_GATEWAY,
            _ => {}
        }
    }

    let message = if lines.is_empty() {
        "no upstream was available".to_owned()
    } else {
        format!(
            "no upstream could serve the request; exhausted: {}",
            lines.join("; ")
        )
    };
    let mut error = ApiError::new(
        status,
        "upstream_error",
        "upstreams_exhausted",
        message,
        decision.header_value(),
    );
    error.0.retry_after = retry_after;
    error.0.excluded = Some(Box::new(excluded_json(&entries)));
    error
}

// ---- dispatch -----------------------------------------------------------
fn rewrite_body(mut body: Value, model: &str, max_tokens: u64) -> ChatRequest {
    if let Some(object) = body.as_object_mut() {
        object.insert("model".to_owned(), json!(model));
        let field = if object.contains_key("max_completion_tokens") {
            "max_completion_tokens"
        } else {
            "max_tokens"
        };
        object.insert(field.to_owned(), json!(max_tokens));
    }
    ChatRequest { body }
}

async fn open_stream_arm(
    provider: Arc<dyn Provider>,
    request: ChatRequest,
) -> Result<(ChatResponse, Option<Bytes>), UpstreamError> {
    let response = provider.chat(request).await?;
    let ChatResponse {
        status,
        content_type,
        headers,
        body,
    } = response;
    match body {
        ChatBody::Stream(mut stream) => match stream.next().await {
            Some(Ok(first)) => Ok((
                ChatResponse {
                    status,
                    content_type,
                    headers,
                    body: ChatBody::Stream(stream),
                },
                Some(first),
            )),
            Some(Err(error)) => Err(UpstreamError::Network {
                message: format!("upstream stream failed before the first chunk: {error}"),
            }),
            None => Ok((
                ChatResponse {
                    status,
                    content_type,
                    headers,
                    body: ChatBody::Stream(stream),
                },
                None,
            )),
        },
        full => Ok((
            ChatResponse {
                status,
                content_type,
                headers,
                body: full,
            },
            None,
        )),
    }
}

fn arm_result(
    result: Result<Result<(ChatResponse, Option<Bytes>), UpstreamError>, tokio::task::JoinError>,
) -> Result<(ChatResponse, Option<Bytes>), UpstreamError> {
    match result {
        Ok(result) => result,
        Err(error) => Err(UpstreamError::Network {
            message: format!("hedge arm task failed: {error}"),
        }),
    }
}

fn arm_decision(base: &Decision, arm: &crate::router::HedgeArm) -> Decision {
    let mut decision = base.clone();
    decision.provider_id = arm.provider_id.clone();
    decision.model_id = arm.model_id.clone();
    decision.score = arm.score;
    decision.price = arm.price;
    decision.worst_case = arm.worst_case;
    decision.expected_cost = arm.expected_cost;
    decision.max_tokens = arm.max_tokens;
    decision.quality = arm.quality;
    decision.family = arm.family.clone();
    decision.hedge = None;
    decision
}

fn observe_arm_failure(
    state: &AppState,
    provider: &str,
    model: &str,
    error: &UpstreamError,
    latency_ms: u64,
) {
    let kind = FailureKind::from_upstream(error);
    state.runtime.observe_failure(
        provider,
        model,
        kind,
        error.status_code(),
        Some(latency_ms),
        error.retry_after(),
    );
    state.note_sync_error(provider, kind);
    sync_credential_rejection(state, provider, kind);
    state.runtime.record_request(RequestRecord {
        at: state.runtime.now_ms(),
        provider: provider.to_owned(),
        model: model.to_owned(),
        mode: None,
        prompt_tokens: None,
        completion_tokens: None,
        cost_usd: None,
        estimated: false,
        latency_ms: Some(latency_ms),
        outcome: format!("error:{}", kind.as_str()),
        compression: None,
    });
}

fn release_reservation(state: &AppState, decision: &Decision, reserved: f64) {
    if let Some(mode) = decision.mode.as_deref() {
        state.runtime.release_budget(mode, reserved);
    }
}

/// A Copilot `401`/`402`/`403` is a credential event, not just an endpoint
/// failure. Persist it, WARN once and (unless disabled) raise a desktop
/// notification. The provider boundary records the status and body; this pulls
/// that snapshot into the shared runtime/doctor view.
fn sync_credential_rejection(state: &AppState, provider: &str, kind: FailureKind) {
    if !matches!(kind, FailureKind::Auth | FailureKind::Quota) {
        return;
    }
    let Some(provider_impl) = state
        .providers
        .iter()
        .find(|candidate| candidate.id() == provider)
    else {
        return;
    };
    let Some(rejection) = provider_impl.credential_rejection() else {
        return;
    };
    if state
        .runtime
        .last_rejection_for(provider)
        .is_some_and(|existing| rejection.at <= existing.at)
    {
        return;
    }
    state
        .runtime
        .record_rejection(provider, rejection.status, &rejection.message);
}

/// A hedge arm that was dispatched and lost. This is not an endpoint failure:
/// the arm was aborted because the other arm produced the first token.
fn record_hedge_loss(state: &AppState, decision: &Decision, reserved: f64) {
    release_reservation(state, decision, reserved);
    // The loser produced no usage and costs nothing, but it was dispatched:
    // record the zero-cost row so the ledger accounts for both arms.
    if let Some(mode) = decision.mode.as_deref() {
        state
            .runtime
            .charge_spend(mode, &decision.provider_id, 0.0, 0.0);
    }
    state.runtime.record_request(RequestRecord {
        at: state.runtime.now_ms(),
        provider: decision.provider_id.clone(),
        model: decision.model_id.clone(),
        mode: decision.mode.clone(),
        prompt_tokens: None,
        completion_tokens: None,
        cost_usd: None,
        estimated: false,
        latency_ms: None,
        outcome: "hedge_lost".to_owned(),
        compression: decision
            .compression
            .as_ref()
            .map(CompressionReport::log_value),
    });
}

fn respond_arm(
    state: &AppState,
    decision: &Decision,
    estimate: crate::router::RequestEstimate,
    response: ChatResponse,
    first: Option<Bytes>,
    latency_ms: u64,
    reserved: f64,
) -> Response {
    let streamed = matches!(&response.body, ChatBody::Stream(_));
    let status = response.status;
    let content_type = response.content_type.unwrap_or_else(|| {
        if streamed {
            "text/event-stream".to_owned()
        } else {
            "application/json".to_owned()
        }
    });

    let body = match response.body {
        ChatBody::Full(bytes) => {
            let usage = usage_from_bytes(&bytes);
            charge_usage(
                state, decision, estimate, usage, latency_ms, false, reserved,
            );
            let bytes = crate::response::normalize_body(&bytes, &state.config.response_wrappers)
                .map(Bytes::from)
                .unwrap_or(bytes);
            Body::from(bytes)
        }
        ChatBody::Stream(rest) => {
            let stream: ByteStream = match first {
                Some(first) => {
                    Box::pin(stream::once(async move { Ok::<Bytes, io::Error>(first) }).chain(rest))
                }
                None => rest,
            };
            let normalised: ByteStream = Box::pin(crate::response::WrapperStream::new(
                stream,
                state.config.response_wrappers.clone(),
            ));
            let tap = UsageTap::new(normalised, {
                let state = state.clone();
                let decision = decision.clone();
                move |usage| {
                    charge_usage(
                        &state, &decision, estimate, usage, latency_ms, true, reserved,
                    );
                }
            });
            Body::from_stream(tap)
        }
    };

    let mut response = Response::new(body);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(&content_type) {
        headers.insert(CONTENT_TYPE, value);
    }
    if streamed {
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    insert_decision(headers, &decision.header_value());
    insert_warning(headers, decision.warning.as_deref());
    insert_compression(headers, decision.compression.as_ref());
    response
}

fn settle_arm(
    state: &AppState,
    decision: &Decision,
    estimate: crate::router::RequestEstimate,
    response: ChatResponse,
    first: Option<Bytes>,
    started: Instant,
    reserved: f64,
) -> Response {
    let latency_ms = started.elapsed().as_millis() as u64;
    state.runtime.observe_success(
        &decision.provider_id,
        &decision.model_id,
        response.status.as_u16(),
        Some(latency_ms),
    );
    state
        .runtime
        .reconcile_quota(&decision.provider_id, &response.headers);
    state.router.confirm_success(
        decision.session.as_deref(),
        &decision.provider_id,
        &decision.model_id,
    );
    respond_arm(
        state, decision, estimate, response, first, latency_ms, reserved,
    )
}

#[allow(clippy::too_many_arguments)]
async fn hedged_completion(
    state: AppState,
    primary_provider: Arc<dyn Provider>,
    hedge_provider: Arc<dyn Provider>,
    primary_request: ChatRequest,
    hedge_request: ChatRequest,
    decision: Decision,
    hedge: crate::router::HedgeArm,
    primary_reserved: f64,
    hedge_reserved: f64,
    estimate: crate::router::RequestEstimate,
) -> Result<Response, AttemptFailure> {
    let started = Instant::now();
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(state.router.hedge_after_ms());
    let mut primary = tokio::spawn(open_stream_arm(primary_provider, primary_request));

    // If the primary produces its first chunk inside the hedge window, the
    // hedge arm is never dispatched.
    if let Ok(joined) = timeout_at(deadline, &mut primary).await {
        match arm_result(joined) {
            Ok((response, first)) => {
                release_reservation(&state, &decision, hedge_reserved);
                return Ok(settle_arm(
                    &state,
                    &decision,
                    estimate,
                    response,
                    first,
                    started,
                    primary_reserved,
                ));
            }
            Err(error) => {
                let latency = started.elapsed().as_millis() as u64;
                observe_arm_failure(
                    &state,
                    &decision.provider_id,
                    &decision.model_id,
                    &error,
                    latency,
                );
                release_reservation(&state, &decision, primary_reserved);
                state.router.break_pin(decision.session.as_deref());

                // The primary failed before its first byte; the hedge arm is
                // now the only arm. Quota is taken when the arm is actually
                // dispatched, never just because it was planned.
                state.runtime.take_quota(&hedge.provider_id);
                let hedge_handle = tokio::spawn(open_stream_arm(hedge_provider, hedge_request));
                match arm_result(hedge_handle.await) {
                    Ok((response, first)) => {
                        let mut winner = arm_decision(&decision, &hedge);
                        state.router.mark_hedge_win(&mut winner);
                        return Ok(settle_arm(
                            &state,
                            &winner,
                            estimate,
                            response,
                            first,
                            started,
                            hedge_reserved,
                        ));
                    }
                    Err(hedge_error) => {
                        let latency = started.elapsed().as_millis() as u64;
                        observe_arm_failure(
                            &state,
                            &hedge.provider_id,
                            &hedge.model_id,
                            &hedge_error,
                            latency,
                        );
                        release_reservation(&state, &decision, hedge_reserved);
                        return Err(AttemptFailure::pair(
                            (&decision.provider_id, &decision.model_id, error),
                            (&hedge.provider_id, &hedge.model_id, hedge_error),
                        ));
                    }
                }
            }
        }
    }

    // The primary is still pending after the hedge window; start the second
    // arm and let the first byte settle it.
    state.runtime.take_quota(&hedge.provider_id);
    let mut secondary = tokio::spawn(open_stream_arm(hedge_provider, hedge_request));
    let (primary_won_race, first_result) = tokio::select! {
        result = &mut primary => (true, result),
        result = &mut secondary => (false, result),
    };

    match arm_result(first_result) {
        Ok((response, first)) if primary_won_race => {
            secondary.abort();
            let hedge_decision = arm_decision(&decision, &hedge);
            record_hedge_loss(&state, &hedge_decision, hedge_reserved);
            Ok(settle_arm(
                &state,
                &decision,
                estimate,
                response,
                first,
                started,
                primary_reserved,
            ))
        }
        Ok((response, first)) => {
            primary.abort();
            record_hedge_loss(&state, &decision, primary_reserved);
            let mut winner = arm_decision(&decision, &hedge);
            state.router.mark_hedge_win(&mut winner);
            Ok(settle_arm(
                &state,
                &winner,
                estimate,
                response,
                first,
                started,
                hedge_reserved,
            ))
        }
        Err(error) if primary_won_race => {
            let latency = started.elapsed().as_millis() as u64;
            observe_arm_failure(
                &state,
                &decision.provider_id,
                &decision.model_id,
                &error,
                latency,
            );
            release_reservation(&state, &decision, primary_reserved);
            state.router.break_pin(decision.session.as_deref());
            match arm_result(secondary.await) {
                Ok((response, first)) => {
                    let mut winner = arm_decision(&decision, &hedge);
                    state.router.mark_hedge_win(&mut winner);
                    Ok(settle_arm(
                        &state,
                        &winner,
                        estimate,
                        response,
                        first,
                        started,
                        hedge_reserved,
                    ))
                }
                Err(secondary_error) => {
                    let latency = started.elapsed().as_millis() as u64;
                    observe_arm_failure(
                        &state,
                        &hedge.provider_id,
                        &hedge.model_id,
                        &secondary_error,
                        latency,
                    );
                    release_reservation(&state, &decision, hedge_reserved);
                    Err(AttemptFailure::pair(
                        (&decision.provider_id, &decision.model_id, error),
                        (&hedge.provider_id, &hedge.model_id, secondary_error),
                    ))
                }
            }
        }
        Err(error) => {
            let latency = started.elapsed().as_millis() as u64;
            observe_arm_failure(&state, &hedge.provider_id, &hedge.model_id, &error, latency);
            release_reservation(&state, &decision, hedge_reserved);
            match arm_result(primary.await) {
                Ok((response, first)) => Ok(settle_arm(
                    &state,
                    &decision,
                    estimate,
                    response,
                    first,
                    started,
                    primary_reserved,
                )),
                Err(primary_error) => {
                    let latency = started.elapsed().as_millis() as u64;
                    observe_arm_failure(
                        &state,
                        &decision.provider_id,
                        &decision.model_id,
                        &primary_error,
                        latency,
                    );
                    release_reservation(&state, &decision, primary_reserved);
                    state.router.break_pin(decision.session.as_deref());
                    Err(AttemptFailure::pair(
                        (&decision.provider_id, &decision.model_id, primary_error),
                        (&hedge.provider_id, &hedge.model_id, error),
                    ))
                }
            }
        }
    }
}

async fn health(State(state): State<AppState>, headers: HeaderMap) -> Result<Response, ApiError> {
    authorize(&state, &headers)?;
    let catalog = state.catalog();
    let now = state.runtime.now_ms();

    let providers = catalog
        .providers
        .iter()
        .map(|provider| {
            json!({
                "id": &provider.id,
                "base_url": &provider.base_url,
                "reachable": provider.reachable,
                "models": provider.model_count,
                "free_models": provider.free_count,
                "metered": provider.metered,
                "error": provider.error,
            })
        })
        .collect::<Vec<_>>();

    let breakers = state
        .runtime
        .breaker_views()
        .into_iter()
        .map(|view| {
            json!({
                "provider": view.provider,
                "model": view.model,
                "state": view.state.as_str(),
                "open_until": view.open_until.map(clock::iso_utc),
                "reason": view.reason,
                "samples": view.samples,
                "error_rate": view.error_rate,
                "last_error": view.last_error,
            })
        })
        .collect::<Vec<_>>();

    let quota = state
        .runtime
        .quota_snapshot()
        .into_iter()
        .map(|(provider, kind, window)| {
            json!({
                "provider": provider,
                "kind": kind.as_str(),
                "used": window.used,
                "limit": window.limit,
                "remaining": window.remaining(),
                "reset_at": clock::iso_utc(window.reset_at),
                "exhausted_until": window.exhausted_until.map(clock::iso_utc),
                "confidence": window.confidence,
            })
        })
        .collect::<Vec<_>>();

    let period = clock::month_period(now);
    let budgets = state
        .config
        .modes
        .iter()
        .map(|mode| {
            let spent = state.runtime.month_spent(&mode.id, &period);
            json!({
                "mode": mode.id,
                "period": period,
                "spent_usd": spent,
                "budget_usd": (mode.monthly_budget > 0.0).then_some(mode.monthly_budget),
                "remaining_usd": state.runtime.budget_remaining(mode, &period),
            })
        })
        .collect::<Vec<_>>();

    let endpoints = catalog
        .endpoints
        .iter()
        .map(|endpoint| {
            let why =
                match &endpoint.admission {
                    crate::catalog::AdmissionStatus::Passed
                    | crate::catalog::AdmissionStatus::Unproven(_)
                    | crate::catalog::AdmissionStatus::Pending => state
                        .runtime
                        .admission_exclusion(&endpoint.provider_id, &endpoint.model.id, None, 0.0),
                    crate::catalog::AdmissionStatus::Failed(detail) => {
                        Some(format!("admission failed: {detail}"))
                    }
                };
            let evaluated = state
                .router
                .quality()
                .evaluate_with_context(&endpoint.model.id, endpoint.model.context_length);
            let (quality, family) = (evaluated.score, evaluated.family);
            let admission_reason = match &endpoint.admission {
                crate::catalog::AdmissionStatus::Unproven(reason)
                | crate::catalog::AdmissionStatus::Failed(reason) => Some(reason.clone()),
                _ => None,
            };
            json!({
                "provider": &endpoint.provider_id,
                "model": &endpoint.model.id,
                "up": why.is_none(),
                "why": why,
                "admission": endpoint.admission.as_str(),
                "admission_reason": admission_reason,
                "price_known": endpoint.price.is_some(),
                "price_source": endpoint.price.map(|price| price.source.as_str()),
                "reliability": state.runtime.reliability(&endpoint.provider_id, &endpoint.model.id),
                "latency": state.runtime.latency_score(&endpoint.provider_id, &endpoint.model.id),
                "headroom": state.runtime.headroom(&endpoint.provider_id),
                "quality": quality,
                "family": family,
            })
        })
        .collect::<Vec<_>>();

    let (interval_ms, last_sync, next_due) = {
        let scheduler = state.sync.lock().expect("sync lock");
        (
            scheduler.interval_ms(now),
            scheduler.last_sync(),
            scheduler.last_sync() + scheduler.interval_ms(now),
        )
    };

    let healthy = catalog.providers.iter().any(|provider| provider.reachable);
    let last_rejection = state.runtime.last_rejection().map(|rejection| {
        json!({
            "provider": rejection.provider,
            "at": clock::iso_utc(rejection.at),
            "status": rejection.status,
            "message": rejection.message,
        })
    });

    Ok(respond(
        Json(json!({
            "status": if healthy { "ok" } else { "degraded" },
            "providers": providers,
            "breakers": breakers,
            "quota": quota,
            "budgets": budgets,
            "endpoints": endpoints,
            "last_rejection": last_rejection,
            "sync": {
                "interval_ms": interval_ms,
                "last_sync": clock::iso_utc(last_sync),
                "next_due": clock::iso_utc(next_due),
            },
        }))
        .into_response(),
        "none/none why=health",
    ))
}

async fn catalog(State(state): State<AppState>, headers: HeaderMap) -> Result<Response, ApiError> {
    authorize(&state, &headers)?;
    let catalog = state.catalog();

    let models = catalog
        .endpoints
        .iter()
        .map(|endpoint| {
            let price = endpoint.price;
            let evaluated = state
                .router
                .quality()
                .evaluate_with_context(&endpoint.model.id, endpoint.model.context_length);
            let (quality, family) = (evaluated.score, evaluated.family);
            json!({
                "provider": &endpoint.provider_id,
                "id": &endpoint.model.id,
                "pinned_id": format!("{}/{}", endpoint.provider_id, endpoint.model.id),
                "free": endpoint.free,
                "metered": endpoint.metered,
                "context_length": endpoint.model.context_length,
                "capabilities": capabilities_json(endpoint.model.capabilities),
                "pricing": price.map(|price| json!({
                    "prompt": price.pricing.prompt,
                    "completion": price.pricing.completion,
                    "input_per_mtok": price.pricing.input_per_mtok(),
                    "output_per_mtok": price.pricing.output_per_mtok(),
                })),
                "price_source": price.map(|price| price.source.as_str()),
                "price_known": price.is_some(),
                "quality": quality,
                "family": family,
                "upstream_family": &endpoint.model.family,
                "admission": endpoint.admission.as_str(),
                "admission_reason": match &endpoint.admission {
                    crate::catalog::AdmissionStatus::Unproven(reason)
                    | crate::catalog::AdmissionStatus::Failed(reason) => Some(reason.clone()),
                    _ => None,
                },
                "observed": endpoint.observed.map(|observed| json!({
                    "smoke": observed.smoke,
                    "tools": observed.tools,
                    "json_schema": observed.json_schema,
                    "context": observed.context,
                })),
                "max_output_tokens": endpoint.model.max_output_tokens,
                "text_output": endpoint.model.text_output,
                "warning": price.is_none().then_some(
                    "no price from provider, models.dev or override; excluded from every \
                     capped mode"
                ),
            })
        })
        .collect::<Vec<_>>();

    Ok(respond(
        Json(json!({"models": models})).into_response(),
        "none/none why=catalog",
    ))
}

/// Aggregates for the terminal dashboard (and any later web view). One
/// endpoint so the client polls once instead of four times and does no
/// arithmetic of its own. Every number comes from the runtime's incremental
/// counters; nothing here scans the request table.
async fn stats(State(state): State<AppState>, headers: HeaderMap) -> Result<Response, ApiError> {
    authorize(&state, &headers)?;
    let now = state.runtime.now_ms();
    let snapshot = state.runtime.stats_snapshot();
    let catalog = state.catalog();

    let mut quotas: HashMap<String, Vec<QuotaView>> = HashMap::new();
    for (provider, kind, window) in state.runtime.quota_snapshot() {
        quotas.entry(provider).or_default().push(QuotaView {
            kind: kind.as_str().to_owned(),
            used: window.used,
            limit: window.limit,
            remaining: window.remaining(),
            reset_at: clock::iso_utc(window.reset_at),
        });
    }
    // Longest configured window first, so a small table can show the window
    // that actually runs out: monthly, then daily, then per-minute.
    for windows in quotas.values_mut() {
        windows.sort_by_key(|window| (window.limit.is_none(), quota_rank(&window.kind)));
    }

    let providers = catalog
        .providers
        .iter()
        .map(|provider| {
            let counters = snapshot.provider(&provider.id);
            let quota_windows = quotas.remove(&provider.id).unwrap_or_default();
            let quota = quota_windows.first().cloned();
            let last_error = counters
                .and_then(|counters| counters.last_error.as_ref())
                .map(|error| LastErrorView {
                    at: clock::iso_utc(error.at),
                    message: error.message.clone(),
                })
                .or_else(|| {
                    // A provider that never answered during discovery has no
                    // request error; the catalog's reason is the honest one.
                    (!provider.reachable).then(|| LastErrorView {
                        at: clock::iso_utc(now),
                        message: provider
                            .error
                            .clone()
                            .unwrap_or_else(|| "unreachable".to_owned()),
                    })
                });
            let totals = counters.map(|counters| &counters.totals);
            ProviderStatsView {
                id: provider.id.clone(),
                state: if provider.reachable { "ok" } else { "down" }.to_owned(),
                quota,
                quotas: quota_windows,
                rpm: counters.map(|counters| counters.rpm).unwrap_or(0.0),
                requests: totals.map(|totals| totals.requests).unwrap_or(0),
                errors: totals.map(|totals| totals.errors).unwrap_or(0),
                error_rate: totals.map(|totals| totals.error_rate()).unwrap_or(0.0),
                last_error,
            }
        })
        .collect::<Vec<_>>();

    // Every configured mode gets a row, even with no traffic in this window.
    let modes = state
        .config
        .modes
        .iter()
        .map(|mode| {
            snapshot
                .mode(&mode.id)
                .map(ModeStatsView::from)
                .unwrap_or_else(|| ModeStatsView {
                    id: mode.id.clone(),
                    ..ModeStatsView::default()
                })
        })
        .collect::<Vec<_>>();

    let totals = TotalsView::from(&snapshot.totals);
    let today = TodayView {
        requests: totals.requests,
        errors: totals.errors,
        spend_usd: totals.spend_usd,
    };
    let healthy = catalog.providers.iter().any(|provider| provider.reachable);
    let response = StatsResponse {
        status: if healthy { "ok" } else { "degraded" }.to_owned(),
        bind: format!("{}:{}", state.config.server.bind, state.config.server.port),
        started_at: clock::iso_utc(snapshot.started_at),
        uptime_seconds: snapshot.uptime_seconds(now),
        window_seconds: RPM_WINDOW_SECONDS as u64,
        rpm: snapshot.rpm,
        latency: crate::stats::LatencyView {
            p50_ms: snapshot.latency.p50_ms,
            p95_ms: snapshot.latency.p95_ms,
        },
        totals,
        today,
        providers,
        modes,
    };

    Ok(respond(
        Json(response).into_response(),
        "none/none why=stats",
    ))
}

fn quota_rank(kind: &str) -> u8 {
    match kind {
        "monthly" => 0,
        "rpd" => 1,
        _ => 2,
    }
}

/// `GET /_system/route?model=auto`: the dry run behind `lanemux models`.
///
/// The router computes the same ranked candidate set a real request would get,
/// but nothing is dispatched: no upstream request, no quota or spend row, no
/// breaker update, no sticky entry. Only the mode, candidates and exclusions
/// are returned; this endpoint must not mutate what it reports on.
async fn route_preview(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    authorize(&state, &headers)?;
    let model = params
        .get("model")
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("auto");
    let catalog = state.catalog();
    let preview = state
        .router
        .route_preview(model, &catalog, state.runtime.as_ref())
        .map_err(ApiError::from_route)?;

    Ok(respond(
        Json(json!({
            "model": preview.model,
            "mode": preview.mode,
            "candidates": preview.candidates,
            "excluded": preview.excluded,
        }))
        .into_response(),
        "none/none why=route",
    ))
}

async fn decisions(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    authorize(&state, &headers)?;
    let limit = params
        .get("limit")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(50)
        .clamp(1, 256);
    let records = state
        .router
        .decisions(limit)
        .into_iter()
        .map(|record| {
            json!({
                "id": record.id,
                "at": clock::iso_utc(record.at),
                "session": record.session,
                "provider": record.provider_id,
                "model": record.model_id,
                "mode": record.mode,
                "mode_from": record.mode_from,
                "score": record.score,
                "why": record.why,
                "degraded": record.degraded,
                "breakdown": record.breakdown,
                "hedge": record.hedge,
                "compression": record.compression,
            })
        })
        .collect::<Vec<_>>();

    Ok(respond(
        Json(json!({"decisions": records})).into_response(),
        "none/none why=decisions",
    ))
}

async fn not_found() -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "invalid_request_error",
        "not_found",
        "no such route",
        "none/none why=not-found",
    )
}

fn capabilities_json(capabilities: Capabilities) -> Value {
    json!({
        "tools": capabilities.tools,
        "vision": capabilities.vision,
        "json_schema": capabilities.json_schema,
    })
}

fn respond(mut response: Response, decision: &str) -> Response {
    insert_decision(response.headers_mut(), decision);
    response
}

fn insert_decision(headers: &mut HeaderMap, decision: &str) {
    if let Ok(value) = HeaderValue::from_str(decision) {
        headers.insert(HeaderName::from_static(DECISION_HEADER), value);
    }
}

fn insert_warning(headers: &mut HeaderMap, warning: Option<&str>) {
    if let Some(warning) = warning {
        if let Ok(value) = HeaderValue::from_str(warning) {
            headers.insert(HeaderName::from_static(WARNING_HEADER), value);
        }
    }
}

fn insert_compression(headers: &mut HeaderMap, compression: Option<&CompressionReport>) {
    if let Some(compression) = compression {
        if let Some(header) = compression.response_header() {
            if let Ok(value) = HeaderValue::from_str(&header) {
                headers.insert(HeaderName::from_static(COMPRESSION_HEADER), value);
            }
        }
    }
}

/// Parse `X-Lanemux-Compression`. `Inherit` is also what an absent header
/// means. Repeating the header is rejected rather than guessed.
fn compression_choice(headers: &HeaderMap) -> Result<CompressionChoice, ApiError> {
    let mut values = headers.get_all(COMPRESSION_REQUEST_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(CompressionChoice::Inherit);
    };
    if values.next().is_some() {
        return Err(ApiError::invalid_compression(
            "multiple X-Lanemux-Compression headers are not supported",
        ));
    }
    let raw = first.to_str().map_err(|_| {
        ApiError::invalid_compression("X-Lanemux-Compression is not valid header text")
    })?;
    if raw.contains(',') {
        return Err(ApiError::invalid_compression(
            "multiple X-Lanemux-Compression values are not supported",
        ));
    }
    CompressionChoice::parse(raw).ok_or_else(|| {
        ApiError::invalid_compression(&format!("unknown X-Lanemux-Compression value `{raw}`"))
    })
}

/// Choose the effective policy and report which control won. `forced_off` is
/// the explicit `off` / `-raw` path, which does not even read the global mode.
fn resolve_compression(
    global: crate::compression::Compression,
    enabled: bool,
    raw_model: bool,
    choice: CompressionChoice,
) -> (crate::compression::Compression, CompressionSource, bool) {
    match choice {
        CompressionChoice::Off => (
            crate::compression::Compression::None,
            CompressionSource::Header,
            true,
        ),
        CompressionChoice::Policy(policy) => {
            // A policy named by the header wins, but the global master switch
            // is still absolute: `compression=off source=global`.
            let source = if enabled {
                CompressionSource::Header
            } else {
                CompressionSource::Global
            };
            (policy, source, false)
        }
        CompressionChoice::Inherit if raw_model => (
            crate::compression::Compression::None,
            CompressionSource::ModelId,
            true,
        ),
        CompressionChoice::Inherit => (global, CompressionSource::Global, false),
    }
}

// ---- usage, spend and the streaming tap ---------------------------------

#[derive(Debug, Clone, Copy)]
struct Usage {
    prompt_tokens: u64,
    completion_tokens: u64,
    estimated: bool,
}

fn usage_from_value(value: &Value) -> Option<Usage> {
    let usage = value.get("usage")?;
    let prompt = usage
        .get("prompt_tokens")
        .or_else(|| usage.get("input_tokens"))
        .and_then(as_u64)?;
    let completion = usage
        .get("completion_tokens")
        .or_else(|| usage.get("output_tokens"))
        .and_then(as_u64)?;
    Some(Usage {
        prompt_tokens: prompt,
        completion_tokens: completion,
        estimated: false,
    })
}

fn usage_from_bytes(bytes: &[u8]) -> Option<Usage> {
    if let Ok(value) = serde_json::from_slice::<Value>(bytes) {
        if let Some(usage) = usage_from_value(&value) {
            return Some(usage);
        }
    }
    usage_from_sse(bytes)
}

/// Find the last `usage` object in an SSE body. Streaming providers send it on
/// the final chunk, sometimes only when `stream_options.include_usage` is set.
fn usage_from_sse(bytes: &[u8]) -> Option<Usage> {
    let text = String::from_utf8_lossy(bytes);
    let mut found = None;
    for line in text.lines() {
        let line = line.trim();
        let Some(data) = line
            .strip_prefix("data:")
            .map(str::trim)
            .filter(|data| !data.is_empty() && *data != "[DONE]")
        else {
            continue;
        };
        if let Ok(value) = serde_json::from_str::<Value>(data) {
            if let Some(usage) = usage_from_value(&value) {
                found = Some(usage);
            }
        }
    }
    found
}

fn as_u64(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_f64().map(|number| number.max(0.0) as u64))
}

/// Charge the spend ledger at the price snapshotted at dispatch. Missing usage
/// is estimated from the same token counter admission used, and marked so
/// `lanemux spend` can say how much of the total is guesswork.
fn charge_usage(
    state: &AppState,
    decision: &Decision,
    estimate: crate::router::RequestEstimate,
    usage: Option<Usage>,
    latency_ms: u64,
    streamed: bool,
    reserved: f64,
) {
    if let Some(mode) = decision.mode.as_deref() {
        state.runtime.release_budget(mode, reserved);
    }
    let calibrated_input = (estimate.input_tokens as f64
        * state.runtime.calibration(&decision.provider_id))
    .ceil() as u64;
    let usage = usage.unwrap_or(Usage {
        prompt_tokens: calibrated_input,
        completion_tokens: decision.max_tokens,
        estimated: true,
    });
    if !usage.estimated {
        state.runtime.observe_usage(
            &decision.provider_id,
            estimate.input_tokens,
            usage.prompt_tokens,
        );
    }

    let mut cost = 0.0;
    if let Some(price) = decision.price {
        cost = usage.prompt_tokens as f64 * price.pricing.prompt
            + usage.completion_tokens as f64 * price.pricing.completion;
        let estimated_usd = if usage.estimated { cost } else { 0.0 };
        let mode = decision.mode.as_deref().unwrap_or("pin");
        state
            .runtime
            .charge_spend(mode, &decision.provider_id, cost, estimated_usd);
    }

    state.runtime.record_request(RequestRecord {
        at: state.runtime.now_ms(),
        provider: decision.provider_id.clone(),
        model: decision.model_id.clone(),
        mode: decision.mode.clone(),
        prompt_tokens: Some(usage.prompt_tokens),
        completion_tokens: Some(usage.completion_tokens),
        cost_usd: decision.price.map(|_| cost),
        estimated: usage.estimated,
        latency_ms: Some(latency_ms),
        outcome: if streamed {
            "ok:stream".to_owned()
        } else {
            "ok".to_owned()
        },
        compression: decision
            .compression
            .as_ref()
            .map(CompressionReport::log_value),
    });
}

/// Wraps an upstream byte stream, keeps a bounded tail for usage extraction,
/// and charges the ledger exactly once when the stream ends or is dropped.
struct UsageTap {
    inner: ByteStream,
    tail: Vec<u8>,
    on_done: Option<Box<dyn FnOnce(Option<Usage>) + Send>>,
    finished: AtomicBool,
}

impl UsageTap {
    fn new(inner: ByteStream, on_done: impl FnOnce(Option<Usage>) + Send + 'static) -> Self {
        Self {
            inner,
            tail: Vec::new(),
            on_done: Some(Box::new(on_done)),
            finished: AtomicBool::new(false),
        }
    }

    fn finish(&mut self) {
        if self.finished.swap(true, Ordering::SeqCst) {
            return;
        }
        let usage = usage_from_sse(&self.tail);
        if let Some(callback) = self.on_done.take() {
            callback(usage);
        }
    }
}

impl Stream for UsageTap {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                this.tail.extend_from_slice(&chunk);
                if this.tail.len() > USAGE_TAIL_BYTES {
                    let excess = this.tail.len() - USAGE_TAIL_BYTES;
                    this.tail.drain(..excess);
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.finish();
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                this.finish();
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for UsageTap {
    fn drop(&mut self) {
        self.finish();
    }
}

fn authorize(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    if state.config.server.auth == AuthMode::None {
        // A browser context is the one caller loopback trust must never serve:
        // any page could otherwise reach a keyless local gateway. Refuse every
        // request that carries an Origin header, whatever its value.
        if headers.contains_key(ORIGIN) {
            return Err(ApiError::origin_refused());
        }
        return Ok(());
    }

    let provided = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|raw| {
            let (scheme, token) = raw.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
        });

    match provided {
        Some(token)
            if !token.is_empty()
                && constant_time_eq(token.as_bytes(), state.key.expose().as_bytes()) =>
        {
            Ok(())
        }
        _ => Err(ApiError::unauthorized()),
    }
}

/// Compare without an early exit on the first differing byte.
fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    let length = left.len().max(right.len());
    for index in 0..length {
        let a = left.get(index).copied().unwrap_or(0);
        let b = right.get(index).copied().unwrap_or(0);
        difference |= usize::from(a ^ b);
    }
    difference == 0
}

pub struct ApiError(Box<ApiErrorInner>);

struct ApiErrorInner {
    status: StatusCode,
    kind: &'static str,
    code: &'static str,
    message: Box<str>,
    retry_after: Option<u64>,
    decision: Box<str>,
    excluded: Option<Box<Value>>,
}

impl ApiError {
    fn new(
        status: StatusCode,
        kind: &'static str,
        code: &'static str,
        message: impl Into<String>,
        decision: impl Into<String>,
    ) -> Self {
        Self(Box::new(ApiErrorInner {
            status,
            kind,
            code,
            message: message.into().into_boxed_str(),
            retry_after: None,
            decision: decision.into().into_boxed_str(),
            excluded: None,
        }))
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_request",
            message,
            "none/none why=bad-request",
        )
    }

    fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "missing or invalid Authorization header; send `Authorization: Bearer $LANEMUX_KEY`",
            "none/none why=unauthorized",
        )
    }

    fn origin_refused() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "permission_error",
            "origin_not_allowed",
            "requests carrying an Origin header are refused: this gateway runs in loopback \
             trust mode and must not be reachable from a browser page",
            "none/none why=origin-not-allowed",
        )
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "internal_error",
            message,
            "none/none why=internal-error",
        )
    }

    fn invalid_compression(message: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_compression",
            format!(
                "{message}; valid X-Lanemux-Compression values: {}",
                CompressionChoice::VALID_VALUES
            ),
            "none/none why=invalid-compression",
        )
    }

    fn from_route(error: RouteError) -> Self {
        match error {
            RouteError::UnknownModel(model) => Self::new(
                StatusCode::NOT_FOUND,
                "invalid_request_error",
                "unknown_model",
                format!(
                    "unknown model `{model}`; use `auto`, a mode id, `<mode>-<class>`, \
                     or `<provider>/<model>`"
                ),
                "none/none why=unknown-model",
            ),
            RouteError::UnknownMode { name, available } => Self::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "unknown_mode",
                format!("unknown mode `{name}`; available modes: {available}"),
                "none/none why=unknown-mode",
            ),
            RouteError::NotAMode(model) => Self::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "not_a_mode",
                format!(
                    "`{model}` is a pinned model, not a mode; only `auto`, a mode id or \
                     `<mode>-<class>` has a candidate set to rank"
                ),
                "none/none why=not-a-mode",
            ),
            RouteError::NoEligible {
                model,
                mode,
                excluded,
                retry_after,
            } => {
                let details = excluded
                    .iter()
                    .map(|entry| match &entry.model {
                        Some(model_id) => {
                            format!("{}/{model_id}: {}", entry.provider, entry.reason)
                        }
                        None => format!("{}: {}", entry.provider, entry.reason),
                    })
                    .collect::<Vec<_>>()
                    .join("; ");

                let message = if details.is_empty() {
                    format!(
                        "no eligible model for `{model}` in mode `{mode}`; \
                         no providers are configured"
                    )
                } else {
                    format!("no eligible model for `{model}` in mode `{mode}`; excluded: {details}")
                };

                let mut error = Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no_eligible_model",
                    "no_eligible_model",
                    message,
                    "none/none why=no-eligible",
                );
                error.0.retry_after = retry_after;
                error.0.excluded = Some(Box::new(excluded_json(&excluded)));
                error
            }
            RouteError::QuotaExhausted {
                model: _,
                mode: _,
                message,
                retry_after,
                excluded,
            } => {
                let mut error = Self::new(
                    StatusCode::TOO_MANY_REQUESTS,
                    "insufficient_quota",
                    "quota_exhausted",
                    message,
                    "none/none why=quota-exhausted",
                );
                error.0.retry_after = retry_after;
                error.0.excluded = Some(Box::new(excluded_json(&excluded)));
                error
            }
        }
    }

    fn from_upstream(error: UpstreamError, decision: &Decision) -> Self {
        let decision_header = decision.header_value();
        let message = format!("{}/{}: {error}", decision.provider_id, decision.model_id);

        let (status, code) = match error {
            UpstreamError::RateLimit { .. } => (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
            UpstreamError::Auth { .. } => (StatusCode::BAD_GATEWAY, "upstream_auth"),
            UpstreamError::Quota { .. } => (StatusCode::BAD_GATEWAY, "upstream_quota"),
            UpstreamError::BadRequest { .. } => (StatusCode::BAD_REQUEST, "upstream_bad_request"),
            UpstreamError::NotFound { .. } => (StatusCode::NOT_FOUND, "upstream_model_not_found"),
            UpstreamError::Server { .. } => (StatusCode::BAD_GATEWAY, "upstream_server_error"),
            UpstreamError::Network { .. } => (StatusCode::BAD_GATEWAY, "upstream_network_error"),
            UpstreamError::Unimplemented(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "provider_unavailable")
            }
        };

        let mut api_error = Self::new(status, "upstream_error", code, message, decision_header);
        api_error.0.retry_after = error.retry_after().map(|duration| duration.as_secs());
        api_error
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let error = self.0;
        let mut body = serde_json::Map::new();
        body.insert("message".to_owned(), json!(error.message));
        body.insert("type".to_owned(), json!(error.kind));
        body.insert("code".to_owned(), json!(error.code));
        if let Some(excluded) = error.excluded {
            body.insert("excluded".to_owned(), *excluded);
        }

        let mut response = (error.status, Json(json!({"error": body}))).into_response();
        let headers = response.headers_mut();

        if let Some(retry_after) = error.retry_after {
            if let Ok(value) = HeaderValue::from_str(&retry_after.to_string()) {
                headers.insert(RETRY_AFTER, value);
            }
        }
        if error.status == StatusCode::UNAUTHORIZED {
            headers.insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        insert_decision(headers, &error.decision);
        response
    }
}

fn excluded_json(excluded: &[Excluded]) -> Value {
    let mut order: Vec<String> = Vec::new();
    let mut models: HashMap<String, Vec<Value>> = HashMap::new();
    let mut provider_reasons: HashMap<String, String> = HashMap::new();

    for entry in excluded {
        if !order.contains(&entry.provider) {
            order.push(entry.provider.clone());
        }
        match &entry.model {
            Some(model) => models
                .entry(entry.provider.clone())
                .or_default()
                .push(json!({"id": model, "why": entry.reason})),
            None => {
                provider_reasons
                    .entry(entry.provider.clone())
                    .or_insert_with(|| entry.reason.clone());
            }
        }
    }

    Value::Array(
        order
            .into_iter()
            .map(|provider| {
                let mut object = serde_json::Map::new();
                object.insert("provider".to_owned(), json!(provider));
                if let Some(entries) = models.remove(&provider) {
                    object.insert("models".to_owned(), Value::Array(entries));
                }
                if let Some(reason) = provider_reasons.remove(&provider) {
                    object.insert("why".to_owned(), json!(reason));
                }
                Value::Object(object)
            })
            .collect(),
    )
}

fn endpoint_records(catalog: &Catalog, now: i64) -> Vec<EndpointRecord> {
    catalog
        .endpoints
        .iter()
        .map(|endpoint| EndpointRecord {
            provider: endpoint.provider_id.clone(),
            model: endpoint.model.id.clone(),
            base_url: catalog
                .provider(&endpoint.provider_id)
                .map(|provider| provider.base_url.clone())
                .unwrap_or_default(),
            context_length: endpoint.model.context_length,
            price_in: endpoint.price.map(|price| price.pricing.prompt),
            price_out: endpoint.price.map(|price| price.pricing.completion),
            price_source: endpoint.price.map(|price| price.source.as_str().to_owned()),
            free: endpoint.free,
            updated_at: now,
        })
        .collect()
}

// ---- catalog sync -------------------------------------------------------

/// Run the adaptive sync loop. Tokio drives the wall clock, but the decision
/// of *when* to sync lives in [`Scheduler`], which is clock-injected and
/// unit-tested without sleeping.
/// Probe every model that does not yet have complete evidence. Runs before
/// serving and whenever the catalog brings in new models.
async fn ensure_admission(state: &AppState) {
    let catalog = state.catalog();
    let evidence = state.evidence.read().expect("evidence lock").clone();
    let options = crate::admission::AdmissionOptions::default();
    let outcomes = crate::admission::run(
        &state.providers,
        &catalog,
        &evidence,
        Some(&state.runtime),
        &options,
    )
    .await;
    if outcomes.is_empty() {
        return;
    }
    {
        let mut evidence = state.evidence.write().expect("evidence lock");
        crate::admission::persist(&mut evidence, Some(&state.runtime), &outcomes, false);
    }
    state.refresh_catalog_evidence();
    info!(models = outcomes.len(), "admission evidence updated");
}

fn spawn_sync(state: AppState) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(SYNC_POLL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;

            let now = state.runtime.now_ms();
            let (forced, due) = {
                let mut scheduler = state.sync.lock().expect("sync lock");
                (scheduler.take_forced_refresh(), scheduler.due(now))
            };
            if forced.is_none() && !due {
                continue;
            }

            if forced.is_none() && state.refresh_models_dev {
                match crate::pricing::fetch_models_dev(&state.client).await {
                    Ok(models_dev) => {
                        let next = (*state.price_book())
                            .clone()
                            .with_models_dev(Arc::new(models_dev));
                        *state.pricing.write().expect("pricing lock") = Arc::new(next);
                    }
                    Err(error) => {
                        warn!(%error, "models.dev refresh failed; keeping the previous prices");
                    }
                }
            }

            let prices = state.price_book();
            let current = state.catalog();
            let refreshed = catalog::sync(
                &state.providers,
                &current,
                &prices,
                forced.as_deref(),
                CATALOG_TIMEOUT,
            )
            .await;

            let old = current
                .endpoints
                .iter()
                .map(|endpoint| (endpoint.provider_id.clone(), endpoint.model.id.clone()))
                .collect::<std::collections::HashSet<_>>();
            let new = refreshed
                .endpoints
                .iter()
                .map(|endpoint| (endpoint.provider_id.clone(), endpoint.model.id.clone()))
                .collect::<std::collections::HashSet<_>>();
            let added = new.difference(&old).count();
            let removed = old.difference(&new).count();

            state.set_catalog(refreshed);
            let catalog = state.catalog();
            state
                .runtime
                .persist_endpoints(endpoint_records(&catalog, state.runtime.now_ms()));
            if state.admission_mode.enforce() {
                ensure_admission(&state).await;
            }
            state.runtime.prune();

            let finished = state.runtime.now_ms();
            state.sync.lock().expect("sync lock").record_sync(finished);

            info!(
                added,
                removed,
                forced = forced.as_deref().unwrap_or("none"),
                "catalog synced"
            );
        }
    });
}

pub fn client_key_from_env() -> anyhow::Result<Secret> {
    match std::env::var("LANEMUX_KEY") {
        Ok(value) if !value.trim().is_empty() => Ok(Secret::new(value.trim())),
        _ => anyhow::bail!(
            "LANEMUX_KEY is not set, so lanemux refuses to start.\n\n\
             Run `lanemux init --yes` to provision a key (it is written to \
             ~/.config/lanemux/lanemux.env and the service definition), or \
             print an existing one with `lanemux key`.\n\n\
             Clients must send: Authorization: Bearer $LANEMUX_KEY"
        ),
    }
}

pub async fn serve(config_path: PathBuf, no_compression: bool) -> anyhow::Result<()> {
    let mut config = Config::load(&config_path)
        .with_context(|| format!("loading config {}", config_path.display()))?;
    if no_compression {
        config.compression.enabled = false;
    }
    if config.server.auth == AuthMode::None {
        warn!(
            bind = %config.server.bind,
            "server.auth = \"none\" is loopback trust mode: any process running as this \
             user can now use the gateway without a key"
        );
    }
    let key = match config.server.auth {
        // Trust mode needs no client key. Keep an empty placeholder so the
        // state type is unchanged; nothing compares it on the request path.
        AuthMode::None => client_key_from_env().unwrap_or_else(|_| Secret::new(String::new())),
        AuthMode::Bearer => client_key_from_env()?,
    };
    // Tests and air-gapped hosts can turn the models.dev fetch off; it is the
    // only network call startup makes beyond the providers themselves.
    let options = BootstrapOptions {
        fetch_models_dev: !matches!(
            std::env::var("LANEMUX_MODELS_DEV").as_deref(),
            Ok("off") | Ok("0") | Ok("false")
        ),
        admission: if matches!(
            std::env::var("LANEMUX_ADMISSION").as_deref(),
            Ok("off") | Ok("0") | Ok("false")
        ) {
            AdmissionMode::Off
        } else {
            AdmissionMode::Enforce
        },
        notifier: Some(Arc::new(crate::state::OsascriptNotifier)),
        ..BootstrapOptions::default()
    };
    let state = bootstrap_with(config, key, options).await?;

    if state.admission_mode.enforce() {
        ensure_admission(&state).await;
    }
    for provider in state.providers.iter() {
        provider.start_background_tasks();
    }

    let bind = state.config.server.bind.clone();
    let port = state.config.server.port;
    let addresses = tokio::net::lookup_host((bind.as_str(), port))
        .await
        .with_context(|| format!("resolving bind address {bind}:{port}"))?
        .collect::<Vec<SocketAddr>>();
    let address = addresses
        .first()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("bind address {bind}:{port} resolved to nothing"))?;

    if bind != "127.0.0.1" && bind != "::1" && bind != "localhost" {
        warn!(
            bind = %bind,
            "lanemux is binding beyond localhost; the one-bearer-key model assumes a local client"
        );
    }

    let listener = tokio::net::TcpListener::bind(address)
        .await
        .with_context(|| format!("binding {address}"))?;
    let local = listener.local_addr().context("reading the bound address")?;

    println!("lanemux listening on http://{local}/v1");
    for provider in &state.catalog().providers {
        match &provider.error {
            None => println!(
                "  {}: {} models ({} free)",
                provider.id, provider.model_count, provider.free_count
            ),
            Some(error) => println!("  {}: unavailable ({error})", provider.id),
        }
    }

    spawn_sync(state.clone());

    axum::serve(listener, build_router(state.clone()))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serving HTTP")?;

    state.runtime.flush();
    Ok(())
}

async fn shutdown_signal() {
    match tokio::signal::ctrl_c().await {
        Ok(()) => info!("shutdown signal received"),
        Err(error) => tracing::error!(%error, "failed to install ctrl-c handler"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_comparison_is_still_correct() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreu"));
        assert!(!constant_time_eq(b"secret", b"secret!"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn excluded_providers_are_grouped_for_the_503_body() {
        let entries = vec![
            Excluded {
                provider: "a".to_owned(),
                model: Some("m".to_owned()),
                reason: "paid".to_owned(),
            },
            Excluded {
                provider: "b".to_owned(),
                model: None,
                reason: "unreachable".to_owned(),
            },
        ];
        let value = excluded_json(&entries);
        let array = value.as_array().expect("array");
        assert_eq!(array.len(), 2);
        assert_eq!(array[0]["provider"], "a");
        assert_eq!(array[0]["models"][0]["id"], "m");
        assert_eq!(array[1]["why"], "unreachable");
    }

    #[test]
    fn usage_is_read_from_openai_and_anthropic_shapes() {
        let openai = usage_from_bytes(br#"{"usage":{"prompt_tokens":12,"completion_tokens":3}}"#)
            .expect("openai usage");
        assert_eq!(openai.prompt_tokens, 12);
        assert_eq!(openai.completion_tokens, 3);
        assert!(!openai.estimated);

        let anthropic = usage_from_bytes(br#"{"usage":{"input_tokens":9,"output_tokens":2}}"#)
            .expect("anthropic usage");
        assert_eq!(anthropic.prompt_tokens, 9);
        assert_eq!(anthropic.completion_tokens, 2);
    }

    #[test]
    fn usage_is_read_from_the_last_sse_chunk() {
        let body = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n\
data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2}}\n\n\
data: [DONE]\n\n";
        let usage = usage_from_sse(body).expect("usage");
        assert_eq!(usage.prompt_tokens, 7);
        assert_eq!(usage.completion_tokens, 2);
    }
}
