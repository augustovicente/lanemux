//! Admission: four tiny probes per model version, stored as evidence, used by
//! eligibility instead of trusting declared capabilities.
//!
//! Probes are quota-aware and bounded. A model is routable only after `smoke`
//! passes; `tools` and `json` gate the matching request shapes, and `context`
//! catches an overstated window.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures_util::stream::{self, StreamExt};
use serde_json::{Value, json};

use crate::catalog::{Catalog, Endpoint, ObservedCaps};
use crate::model::UpstreamModel;
use crate::provider::{ChatBody, ChatRequest, Provider};
use crate::sha256;
use crate::state::RuntimeState;
use crate::store::EvidenceRecord;

pub const TOOLS_PROBE: &str = "tools";
pub const JSON_PROBE: &str = "json";
pub const SMOKE_PROBE: &str = "smoke";
pub const CONTEXT_PROBE: &str = "context";
/// Below this advertised window the context probe is skipped.
pub const CONTEXT_PROBE_MIN: u64 = 32_768;
/// The context probe is capped at 32k prompt tokens: enough to catch a wildly
/// overstated window without spending a million tokens on a 1M model.
pub const CONTEXT_PROBE_MAX_TOKENS: u64 = 32_768;
/// A model's probes cost a handful of requests. Two in flight is enough to
/// stay fast without spraying a cold provider; local runtimes get three.
pub const ADMISSION_CONCURRENCY: usize = 2;
pub const ADMISSION_CONCURRENCY_LOCAL: usize = 3;
/// Leave this fraction of the quota window untouched for real traffic.
pub const ADMISSION_MIN_HEADROOM: f64 = 0.25;
pub const DEFAULT_MAX_MODELS_PER_PROVIDER: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeStatus {
    Passed,
    Failed,
    Inconclusive,
}

impl ProbeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Inconclusive => "inconclusive",
        }
    }

    pub fn parse(value: &str) -> Self {
        match value {
            "passed" => Self::Passed,
            "inconclusive" => Self::Inconclusive,
            _ => Self::Failed,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Probe {
    pub status: ProbeStatus,
    pub detail: Option<String>,
    pub at: i64,
    /// Absolute wall-clock time from `Retry-After`, if any.
    pub retry_at: Option<i64>,
}

impl Probe {
    pub fn passed(&self) -> bool {
        self.status == ProbeStatus::Passed
    }

    pub fn failed(&self) -> bool {
        self.status == ProbeStatus::Failed
    }

    pub fn inconclusive(&self) -> bool {
        self.status == ProbeStatus::Inconclusive
    }
}

#[derive(Debug, Clone, Default)]
pub struct ProbeSet {
    pub smoke: Option<Probe>,
    pub tools: Option<Probe>,
    pub json: Option<Probe>,
    pub context: Option<Probe>,
}

impl ProbeSet {
    pub fn smoke_passed(&self) -> bool {
        self.smoke.as_ref().is_some_and(|probe| probe.passed())
    }

    pub fn smoke_status(&self) -> Option<ProbeStatus> {
        self.smoke.as_ref().map(|probe| probe.status)
    }

    pub fn smoke_failed(&self) -> bool {
        self.smoke.as_ref().is_some_and(|probe| probe.failed())
    }

    pub fn smoke_inconclusive(&self) -> bool {
        self.smoke
            .as_ref()
            .is_some_and(|probe| probe.inconclusive())
    }

    pub fn smoke_detail(&self) -> Option<&str> {
        self.smoke
            .as_ref()
            .and_then(|probe| probe.detail.as_deref())
    }

    pub fn tools_passed(&self) -> bool {
        self.tools.as_ref().is_some_and(|probe| probe.passed())
    }

    pub fn tools_failed(&self) -> bool {
        self.tools.as_ref().is_some_and(|probe| probe.failed())
    }

    pub fn tools_inconclusive(&self) -> bool {
        self.tools
            .as_ref()
            .is_some_and(|probe| probe.inconclusive())
    }

    pub fn json_passed(&self) -> bool {
        self.json.as_ref().is_some_and(|probe| probe.passed())
    }

    pub fn json_failed(&self) -> bool {
        self.json.as_ref().is_some_and(|probe| probe.failed())
    }

    pub fn json_inconclusive(&self) -> bool {
        self.json.as_ref().is_some_and(|probe| probe.inconclusive())
    }

    pub fn context_passed(&self) -> bool {
        self.context.as_ref().is_none_or(|probe| probe.passed())
    }

    pub fn context_failed(&self) -> bool {
        self.context.as_ref().is_some_and(|probe| probe.failed())
    }

    pub fn context_inconclusive(&self) -> bool {
        self.context
            .as_ref()
            .is_some_and(|probe| probe.inconclusive())
    }

    pub fn unproven_reason(&self) -> Option<String> {
        if self.smoke_inconclusive() {
            return Some(
                self.smoke_detail()
                    .unwrap_or("smoke probe was inconclusive")
                    .to_owned(),
            );
        }
        for probe in [&self.tools, &self.json, &self.context]
            .into_iter()
            .flatten()
        {
            if probe.inconclusive() {
                return Some(
                    probe
                        .detail
                        .clone()
                        .unwrap_or_else(|| "probe was inconclusive".to_owned()),
                );
            }
        }
        None
    }

    pub fn observed(&self) -> ObservedCaps {
        ObservedCaps {
            smoke: self.smoke_passed(),
            tools: self.tools_passed(),
            json_schema: self.json_passed(),
            context: self.context_passed(),
        }
    }

    pub fn retry_blocked(&self, now: i64) -> bool {
        [&self.smoke, &self.tools, &self.json, &self.context]
            .into_iter()
            .flatten()
            .any(|probe| {
                probe.status == ProbeStatus::Inconclusive
                    && probe.retry_at.is_some_and(|retry| retry > now)
            })
    }

    pub fn is_complete(&self, model: &UpstreamModel) -> bool {
        // A definitive verdict is final for this model version. An
        // inconclusive probe (429/402/5xx/network) is retried later.
        let Some(smoke) = &self.smoke else {
            return false;
        };
        if smoke.failed() {
            return true;
        }
        if smoke.inconclusive() {
            return false;
        }
        let definitive = |probe: &Option<Probe>| {
            probe
                .as_ref()
                .is_some_and(|probe| probe.status != ProbeStatus::Inconclusive)
        };
        definitive(&self.tools)
            && definitive(&self.json)
            && (model.context_length.unwrap_or(0) < CONTEXT_PROBE_MIN || definitive(&self.context))
    }

    fn records(&self, provider: &str, model: &str, version: &str) -> Vec<EvidenceRecord> {
        let mut records = Vec::new();
        for (name, probe) in [
            (SMOKE_PROBE, &self.smoke),
            (TOOLS_PROBE, &self.tools),
            (JSON_PROBE, &self.json),
            (CONTEXT_PROBE, &self.context),
        ] {
            if let Some(probe) = probe {
                records.push(EvidenceRecord {
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    version: version.to_owned(),
                    probe: name.to_owned(),
                    status: probe.status.as_str().to_owned(),
                    passed: probe.passed(),
                    at: probe.at,
                    retry_at: probe.retry_at,
                    detail: probe.detail.clone(),
                });
            }
        }
        records
    }
}

/// All admission evidence, loaded once and kept in memory by the gateway.
#[derive(Debug, Default, Clone)]
pub struct Evidence {
    entries: HashMap<(String, String, String), ProbeSet>,
}

impl Evidence {
    pub fn from_records(records: Vec<EvidenceRecord>) -> Self {
        let mut evidence = Self::default();
        for record in records {
            let key = (record.provider, record.model, record.version);
            let probes = evidence.entries.entry(key).or_default();
            let probe = Probe {
                status: ProbeStatus::parse(&record.status),
                detail: record.detail,
                at: record.at,
                retry_at: record.retry_at,
            };
            match record.probe.as_str() {
                SMOKE_PROBE => probes.smoke = Some(probe),
                TOOLS_PROBE => probes.tools = Some(probe),
                JSON_PROBE => probes.json = Some(probe),
                CONTEXT_PROBE => probes.context = Some(probe),
                _ => {}
            }
        }
        evidence
    }

    pub fn get(&self, provider: &str, model: &str, version: &str) -> Option<&ProbeSet> {
        self.entries
            .get(&(provider.to_owned(), model.to_owned(), version.to_owned()))
    }

    pub fn insert(&mut self, provider: &str, model: &str, version: &str, probes: ProbeSet) {
        self.entries.insert(
            (provider.to_owned(), model.to_owned(), version.to_owned()),
            probes,
        );
    }

    pub fn retry_blocked(&self, provider: &str, model: &str, version: &str, now: i64) -> bool {
        self.get(provider, model, version).is_some_and(|probes| {
            [&probes.smoke, &probes.tools, &probes.json, &probes.context]
                .into_iter()
                .flatten()
                .any(|probe| {
                    probe.inconclusive() && probe.retry_at.is_some_and(|until| until > now)
                })
        })
    }

    pub fn is_complete(
        &self,
        provider: &str,
        model: &str,
        version: &str,
        upstream: &UpstreamModel,
    ) -> bool {
        self.get(provider, model, version)
            .is_some_and(|probes| probes.is_complete(upstream))
    }

    /// Distinct models probed for this provider since `since_ms`.
    pub fn models_probed_since(&self, provider: &str, since_ms: i64) -> usize {
        let mut models = HashSet::new();
        for ((row_provider, model, _), probes) in &self.entries {
            if row_provider != provider {
                continue;
            }
            let recent = [&probes.smoke, &probes.tools, &probes.json, &probes.context]
                .into_iter()
                .flatten()
                .any(|probe| probe.at >= since_ms);
            if recent {
                models.insert(model.clone());
            }
        }
        models.len()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[derive(Debug, Clone)]
pub struct AdmissionOptions {
    /// Re-probe models that already have complete evidence.
    pub all: bool,
    /// Only free models (what `init` probes).
    pub free_only: bool,
    pub provider: Option<String>,
    pub dry_run: bool,
    pub run_context: bool,
    pub max_models_per_provider: usize,
}

impl Default for AdmissionOptions {
    fn default() -> Self {
        Self {
            all: false,
            free_only: false,
            provider: None,
            dry_run: false,
            run_context: true,
            max_models_per_provider: DEFAULT_MAX_MODELS_PER_PROVIDER,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AdmissionOutcome {
    pub provider: String,
    pub model: String,
    pub version: String,
    pub probes: ProbeSet,
    /// A sweep stopped after an inconclusive result before this model ran.
    pub skipped: bool,
}

/// A stable fingerprint of the fields that change model behaviour. A price or
/// context change invalidates evidence automatically.
pub fn model_version(model: &UpstreamModel) -> String {
    let pricing = model
        .pricing
        .map(|pricing| {
            format!(
                "{:x}/{:x}",
                pricing.prompt.to_bits(),
                pricing.completion.to_bits()
            )
        })
        .unwrap_or_else(|| "none".to_owned());
    let capabilities = format!(
        "{}/{}/{}",
        model.capabilities.tools, model.capabilities.vision, model.capabilities.json_schema
    );
    let mut parameters = model.supported_parameters.clone();
    parameters.sort();
    let fingerprint = format!(
        "{}|{:?}|{:?}|{}|{}|{}|{}",
        model.id,
        model.context_length,
        model.max_output_tokens,
        model.text_output,
        pricing,
        capabilities,
        parameters.join(",")
    );
    sha256::hex_digest(fingerprint.as_bytes())
}

/// Run probes for a catalog. Existing complete evidence is skipped unless
/// `options.all`; models whose provider is out of headroom are skipped.
pub async fn run(
    providers: &[Arc<dyn Provider>],
    catalog: &Catalog,
    evidence: &Evidence,
    runtime: Option<&RuntimeState>,
    options: &AdmissionOptions,
) -> Vec<AdmissionOutcome> {
    let by_id = providers
        .iter()
        .map(|provider| (provider.id().to_owned(), provider.clone()))
        .collect::<HashMap<_, _>>();

    let mut seen = HashSet::new();
    let mut per_provider: HashMap<String, usize> = HashMap::new();
    let mut work = Vec::new();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let now = runtime.map(RuntimeState::now_ms).unwrap_or_else(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .unwrap_or(0)
    });
    let since = now - 3_600_000;

    for endpoint in &catalog.endpoints {
        if crate::catalog::is_meta_router(&endpoint.provider_id, &endpoint.model.id) {
            continue;
        }
        if options.free_only && !endpoint.free {
            continue;
        }
        if let Some(provider) = &options.provider {
            if &endpoint.provider_id != provider {
                continue;
            }
        }
        if !seen.insert((endpoint.provider_id.clone(), endpoint.model.id.clone())) {
            continue;
        }
        if let Some(runtime) = runtime {
            if runtime.headroom(&endpoint.provider_id) < ADMISSION_MIN_HEADROOM {
                continue;
            }
        }
        if evidence.models_probed_since(&endpoint.provider_id, since)
            >= options.max_models_per_provider
        {
            continue;
        }
        let version = model_version(&endpoint.model);
        if evidence.retry_blocked(&endpoint.provider_id, &endpoint.model.id, &version, now) {
            continue;
        }
        if !options.all
            && evidence.is_complete(
                &endpoint.provider_id,
                &endpoint.model.id,
                &version,
                &endpoint.model,
            )
        {
            continue;
        }
        let count = per_provider
            .entry(endpoint.provider_id.clone())
            .or_insert(0);
        if *count >= options.max_models_per_provider {
            continue;
        }
        *count += 1;
        let Some(provider) = by_id.get(&endpoint.provider_id).cloned() else {
            continue;
        };
        let endpoint = endpoint.clone();
        let run_context = options.run_context;
        let stop = stop.clone();
        work.push(async move {
            if stop.load(std::sync::atomic::Ordering::SeqCst) {
                return AdmissionOutcome {
                    provider: endpoint.provider_id.clone(),
                    model: endpoint.model.id.clone(),
                    version,
                    probes: ProbeSet::default(),
                    skipped: true,
                };
            }
            let (probes, stop_sweep) =
                probe_endpoint(&provider, &endpoint, run_context, now, runtime).await;
            if stop_sweep {
                stop.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            AdmissionOutcome {
                provider: endpoint.provider_id.clone(),
                model: endpoint.model.id.clone(),
                version,
                probes,
                skipped: false,
            }
        });
    }

    let local_only = providers
        .iter()
        .all(|provider| is_local_provider(provider.id()));
    let concurrency = if local_only && !work.is_empty() {
        ADMISSION_CONCURRENCY_LOCAL
    } else {
        ADMISSION_CONCURRENCY
    };
    stream::iter(work)
        .buffer_unordered(concurrency)
        .collect()
        .await
}

fn is_local_provider(id: &str) -> bool {
    matches!(id, "ollama" | "lmstudio" | "vllm" | "llamacpp" | "apple")
}

async fn probe_endpoint(
    provider: &Arc<dyn Provider>,
    endpoint: &Endpoint,
    run_context: bool,
    now: i64,
    runtime: Option<&RuntimeState>,
) -> (ProbeSet, bool) {
    let mut probes = ProbeSet::default();

    let smoke = probe_smoke(provider, &endpoint.model.id, runtime).await;
    let stop_sweep = smoke.status == ProbeStatus::Inconclusive;
    let smoke_passed = smoke.status == ProbeStatus::Passed;
    probes.smoke = Some(probe(smoke, now));
    if !smoke_passed {
        return (probes, stop_sweep);
    }

    let tools = probe_tools(provider, &endpoint.model.id, runtime).await;
    let stop_sweep = stop_sweep || tools.status == ProbeStatus::Inconclusive;
    probes.tools = Some(probe(tools, now));
    if probes.tools.as_ref().is_some_and(Probe::inconclusive) {
        return (probes, stop_sweep);
    }

    let json_probe = probe_json(provider, &endpoint.model.id, runtime).await;
    let stop_sweep = stop_sweep || json_probe.status == ProbeStatus::Inconclusive;
    let json_inconclusive = json_probe.status == ProbeStatus::Inconclusive;
    probes.json = Some(probe(json_probe, now));
    if json_inconclusive {
        return (probes, stop_sweep);
    }

    if run_context && endpoint.model.context_length.unwrap_or(0) >= CONTEXT_PROBE_MIN {
        let context = probe_context(
            provider,
            &endpoint.model.id,
            endpoint.model.context_length,
            runtime,
        )
        .await;
        let stop = context.status == ProbeStatus::Inconclusive;
        probes.context = Some(probe(context, now));
        return (probes, stop_sweep || stop);
    }
    (probes, stop_sweep)
}

fn probe(result: ProbeResult, at: i64) -> Probe {
    Probe {
        status: result.status,
        detail: result.detail,
        at,
        retry_at: result
            .retry_after
            .map(|duration| at + duration.as_millis() as i64),
    }
}

#[derive(Debug, Clone)]
struct ProbeResult {
    status: ProbeStatus,
    detail: Option<String>,
    retry_after: Option<std::time::Duration>,
}

fn passed(detail: Option<String>) -> ProbeResult {
    ProbeResult {
        status: ProbeStatus::Passed,
        detail,
        retry_after: None,
    }
}

fn failed(detail: impl Into<String>) -> ProbeResult {
    ProbeResult {
        status: ProbeStatus::Failed,
        detail: Some(truncate(&detail.into(), 400)),
        retry_after: None,
    }
}

fn inconclusive(
    detail: impl Into<String>,
    retry_after: Option<std::time::Duration>,
) -> ProbeResult {
    ProbeResult {
        status: ProbeStatus::Inconclusive,
        detail: Some(truncate(&detail.into(), 400)),
        retry_after,
    }
}

async fn probe_smoke(
    provider: &Arc<dyn Provider>,
    model: &str,
    runtime: Option<&RuntimeState>,
) -> ProbeResult {
    let body = json!({
        "model": model,
        "messages": [{"role": "user", "content": "Reply with the single word: ready."}],
        "max_tokens": 16,
        "temperature": 0
    });
    match complete(provider, body, runtime).await {
        Ok(response) => {
            let message = message(&response);
            let content = message
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let tool_calls = message
                .get("tool_calls")
                .and_then(Value::as_array)
                .is_some_and(|calls| !calls.is_empty());
            if content.is_empty() && !tool_calls {
                failed("empty completion")
            } else {
                passed(None)
            }
        }
        Err(result) => result,
    }
}

async fn probe_tools(
    provider: &Arc<dyn Provider>,
    model: &str,
    runtime: Option<&RuntimeState>,
) -> ProbeResult {
    let body = json!({
        "model": model,
        "messages": [{"role": "user", "content": "What time is it? Call get_time."}],
        "tools": [{
            "type": "function",
            "function": {
                "name": "get_time",
                "description": "Return the current time",
                "parameters": {
                    "type": "object",
                    "properties": {"timezone": {"type": "string"}},
                    "required": []
                }
            }
        }],
        "tool_choice": "auto",
        "max_tokens": 256,
        "temperature": 0
    });
    let response = match complete(provider, body, runtime).await {
        Ok(response) => response,
        Err(result) => return result,
    };
    let calls = message(&response)
        .get("tool_calls")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if calls.is_empty() {
        return failed("no tool_calls in response");
    }
    for call in calls {
        let function = call.get("function");
        let name = function
            .and_then(|function| function.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if name.is_empty() {
            return failed("tool_call without a function name");
        }
        let arguments = function
            .and_then(|function| function.get("arguments"))
            .cloned()
            .unwrap_or(Value::Null);
        let arguments = match arguments {
            Value::String(text) => match serde_json::from_str::<Value>(&text) {
                Ok(value) => value,
                Err(error) => return failed(format!("tool arguments are not JSON: {error}")),
            },
            value => value,
        };
        if !arguments.is_object() {
            return failed("tool arguments are not a JSON object");
        }
    }
    passed(Some("well-formed tool_calls".to_owned()))
}

async fn probe_json(
    provider: &Arc<dyn Provider>,
    model: &str,
    runtime: Option<&RuntimeState>,
) -> ProbeResult {
    let body = json!({
        "model": model,
        "messages": [{"role": "user", "content": "Return {\"ok\": true} as JSON."}],
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "lanemux_probe",
                "strict": true,
                "schema": {
                    "type": "object",
                    "properties": {"ok": {"type": "boolean"}},
                    "required": ["ok"],
                    "additionalProperties": false
                }
            }
        },
        "max_tokens": 64,
        "temperature": 0
    });
    let response = match complete(provider, body, runtime).await {
        Ok(response) => response,
        Err(result) => return result,
    };
    let content = message(&response)
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    match serde_json::from_str::<Value>(content) {
        Ok(Value::Object(_)) | Ok(Value::Array(_)) => passed(None),
        Ok(_) => failed("response_format returned a scalar, not a JSON object"),
        Err(error) => failed(format!("response_format is not valid JSON: {error}")),
    }
}

async fn probe_context(
    provider: &Arc<dyn Provider>,
    model: &str,
    advertised: Option<u64>,
    runtime: Option<&RuntimeState>,
) -> ProbeResult {
    let tokens = advertised.unwrap_or(0).min(CONTEXT_PROBE_MAX_TOKENS);
    if tokens == 0 {
        return passed(Some("context probe not required".to_owned()));
    }
    let characters = (tokens as f64 * 3.0) as usize;
    let body = json!({
        "model": model,
        "messages": [{
            "role": "user",
            "content": format!("Reply with the single word: ok.\n{}", "x".repeat(characters))
        }],
        "max_tokens": 8,
        "temperature": 0
    });
    match complete(provider, body, runtime).await {
        Ok(response) => {
            let content = message(&response)
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if content.is_empty() {
                failed("empty completion at the advertised context")
            } else {
                passed(Some(format!("accepted ~{tokens} prompt tokens")))
            }
        }
        Err(result) => result,
    }
}

async fn complete(
    provider: &Arc<dyn Provider>,
    body: Value,
    runtime: Option<&RuntimeState>,
) -> Result<Value, ProbeResult> {
    if let Some(runtime) = runtime {
        // Admission probes are real upstream requests. Count them against the
        // provider quota and refuse to burn an exhausted / critically low budget
        // (e.g. OpenRouter 50 rpd that free mode depends on).
        if let Some(exhaustion) = runtime.quota_exhaustion(provider.id()) {
            return Err(inconclusive(exhaustion.reason(), None));
        }
        if runtime.headroom(provider.id()) < ADMISSION_MIN_HEADROOM {
            return Err(inconclusive(
                format!(
                    "provider quota headroom below {:.0}% for admission probes",
                    ADMISSION_MIN_HEADROOM * 100.0
                ),
                None,
            ));
        }
        runtime.take_quota(provider.id());
    }
    let response = provider
        .chat(ChatRequest { body })
        .await
        .map_err(classify_probe_error)?;
    match response.body {
        ChatBody::Full(bytes) => serde_json::from_slice::<Value>(&bytes)
            .map_err(|error| failed(format!("probe response is not JSON: {error}"))),
        ChatBody::Stream(_) => Err(failed("probe received a streamed response")),
    }
}

fn classify_probe_error(error: crate::provider::UpstreamError) -> ProbeResult {
    use crate::provider::UpstreamError;
    match error {
        UpstreamError::RateLimit { retry_after } => {
            let suffix = retry_after
                .map(|duration| format!(" (retry after {}s)", duration.as_secs()))
                .unwrap_or_default();
            inconclusive(format!("upstream rate-limited{suffix}"), retry_after)
        }
        UpstreamError::Quota { message, .. } => {
            inconclusive(format!("upstream quota/entitlement (402): {message}"), None)
        }
        UpstreamError::Auth { message } => {
            inconclusive(format!("upstream auth rejected (401/403): {message}"), None)
        }
        UpstreamError::BadRequest { message } => failed(format!(
            "model rejected the probe request (400/422): {message}"
        )),
        UpstreamError::NotFound { message } => failed(format!("model not found (404): {message}")),
        UpstreamError::Server { message } => {
            inconclusive(format!("upstream server/network error: {message}"), None)
        }
        UpstreamError::Network { message } => {
            inconclusive(format!("upstream network error: {message}"), None)
        }
        UpstreamError::Unimplemented(message) => {
            inconclusive(format!("provider unavailable: {message}"), None)
        }
    }
}

fn message(response: &Value) -> &Value {
    response
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .and_then(|choice| choice.get("message"))
        .unwrap_or(&Value::Null)
}

fn truncate(value: &str, limit: usize) -> String {
    if value.chars().count() <= limit {
        return value.to_owned();
    }
    value.chars().take(limit).collect::<String>() + "…"
}

/// Update the in-memory evidence and persist every probe unless this is a dry
/// run. The caller re-applies the catalog afterwards.
pub fn persist(
    evidence: &mut Evidence,
    runtime: Option<&RuntimeState>,
    outcomes: &[AdmissionOutcome],
    dry_run: bool,
) {
    for outcome in outcomes {
        if outcome.skipped {
            continue;
        }
        if !dry_run {
            for record in
                outcome
                    .probes
                    .records(&outcome.provider, &outcome.model, &outcome.version)
            {
                if let Some(runtime) = runtime {
                    runtime.record_evidence(record);
                }
            }
        }
        evidence.insert(
            &outcome.provider,
            &outcome.model,
            &outcome.version,
            outcome.probes.clone(),
        );
    }
}

/// One-shot evidence write for `init`/`admit`.
pub fn persist_to_path(
    path: &std::path::Path,
    outcomes: &[AdmissionOutcome],
) -> anyhow::Result<()> {
    let mut records = Vec::new();
    for outcome in outcomes {
        if outcome.skipped {
            continue;
        }
        records.extend(
            outcome
                .probes
                .records(&outcome.provider, &outcome.model, &outcome.version),
        );
    }
    crate::store::append_evidence(path, &records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Capabilities, Pricing};

    fn model() -> UpstreamModel {
        UpstreamModel {
            id: "m".to_owned(),
            family: None,
            context_length: Some(131_072),
            max_output_tokens: Some(4_096),
            text_output: true,
            pricing: Some(Pricing {
                prompt: 0.000001,
                completion: 0.000002,
            }),
            supported_parameters: vec!["tools".to_owned()],
            capabilities: Capabilities::default(),
        }
    }

    #[test]
    fn version_changes_when_behaviour_changes() {
        let first = model_version(&model());
        let mut changed = model();
        changed.context_length = Some(200_000);
        assert_ne!(first, model_version(&changed));
        assert_eq!(model_version(&model()), first);
    }

    #[test]
    fn a_failed_smoke_is_not_routable() {
        let probes = ProbeSet {
            smoke: Some(Probe {
                status: ProbeStatus::Failed,
                detail: Some("empty completion".to_owned()),
                at: 0,
                retry_at: None,
            }),
            ..ProbeSet::default()
        };
        assert!(!probes.smoke_passed());
        assert!(
            probes.is_complete(&model()),
            "a failed smoke is a verdict for this version, not a retry loop"
        );
    }

    #[test]
    fn rate_limits_are_inconclusive_and_honor_retry_after() {
        let result = classify_probe_error(crate::provider::UpstreamError::RateLimit {
            retry_after: Some(std::time::Duration::from_secs(42)),
        });
        assert_eq!(result.status, ProbeStatus::Inconclusive);
        let probe = probe(result, 1_000);
        assert_eq!(probe.retry_at, Some(43_000));
        let probes = ProbeSet {
            smoke: Some(probe),
            ..ProbeSet::default()
        };
        assert!(probes.retry_blocked(42_000));
        assert!(!probes.retry_blocked(43_001));
    }

    #[test]
    fn context_probe_is_not_required_below_32k() {
        let mut small = model();
        small.context_length = Some(8_192);
        let probes = ProbeSet {
            smoke: Some(Probe {
                status: ProbeStatus::Passed,
                detail: None,
                at: 0,
                retry_at: None,
            }),
            tools: Some(Probe {
                status: ProbeStatus::Passed,
                detail: None,
                at: 0,
                retry_at: None,
            }),
            json: Some(Probe {
                status: ProbeStatus::Passed,
                detail: None,
                at: 0,
                retry_at: None,
            }),
            context: None,
        };
        assert!(probes.is_complete(&small));
    }

    #[tokio::test]
    async fn exhausted_quota_does_not_probe_or_consume_budget() {
        use crate::clock::ManualClock;
        use crate::config::Config;
        use crate::state::RuntimeState;
        use std::path::PathBuf;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingProvider(Arc<AtomicUsize>);
        impl Provider for CountingProvider {
            fn id(&self) -> &str {
                "openrouter"
            }
            fn spec(&self) -> &crate::spec::ProviderSpec {
                unreachable!("spec not needed in test")
            }
            fn list_models(
                &self,
            ) -> crate::provider::ProviderFuture<
                '_,
                Result<Vec<UpstreamModel>, crate::provider::UpstreamError>,
            > {
                Box::pin(async { Ok(vec![]) })
            }
            fn chat(
                &self,
                _request: ChatRequest,
            ) -> crate::provider::ProviderFuture<
                '_,
                Result<crate::provider::ChatResponse, crate::provider::UpstreamError>,
            > {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    Err(crate::provider::UpstreamError::Server {
                        message: "probe should not run".to_owned(),
                    })
                })
            }
        }

        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp");
        std::fs::create_dir_all(&dir).expect("tmp");
        let db = dir.join(format!("admission-quota-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&db);
        let config = Config::parse(
            r#"
[router]
default_mode = "free"

[providers.openrouter]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }
limits = { rpd = 50 }
"#,
        )
        .expect("config");
        let clock = Arc::new(ManualClock::new(1_735_689_600_000)); // 2025-01-01T00:00:00Z
        let runtime = Arc::new(RuntimeState::open(&db, &config, clock).expect("state"));

        // Exhaust the daily quota (50/50 used).
        for _ in 0..50 {
            runtime.take_quota("openrouter");
        }
        let before = runtime
            .quota_exhaustion("openrouter")
            .expect("quota should be exhausted")
            .used;
        assert_eq!(before, 50);

        let calls = Arc::new(AtomicUsize::new(0));
        let provider: Arc<dyn Provider> = Arc::new(CountingProvider(calls.clone()));
        let result = complete(
            &provider,
            json!({"model":"m","messages":[{"role":"user","content":"hi"}]}),
            Some(runtime.as_ref()),
        )
        .await
        .expect_err("should be gated");
        assert_eq!(result.status, ProbeStatus::Inconclusive);
        assert!(
            result
                .detail
                .unwrap_or_default()
                .contains("quota exhausted")
        );

        // The provider was never called and the quota counter did not change.
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let after = runtime
            .quota_exhaustion("openrouter")
            .expect("still exhausted")
            .used;
        assert_eq!(after, 50);
    }
}
