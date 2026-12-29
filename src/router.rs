//! M3 routing: normalize the request, filter on hard eligibility, score the
//! survivors with the mode's objective, pin agent loops to an endpoint, and
//! plan a cost-gated hedge.
//!
//! Eligibility is deliberately filtered and scoring deliberately separate:
//! `min_quality` and every cost ceiling are filters, so a cheap model below the
//! floor never gets a score. Ranking uses expected cost; admission uses the
//! worst case.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tracing::warn;

use crate::catalog::{Catalog, Endpoint};
use crate::clock::{Clock, SystemClock};
use crate::compression::CompressionReport;
use crate::mode::{Class, Mode, Objective, Requirements, UnknownQuality};
use crate::pricing::ResolvedPrice;
use crate::quality::{QualityTable, Role, UNKNOWN_QUALITY_CONFIDENCE};
use crate::sha256;

/// Used when the request does not declare `max_tokens`. A provider's default
/// completion length is unbounded, so cost admission needs a conservative
/// number rather than zero.
pub const DEFAULT_MAX_TOKENS: u64 = 4_096;
/// Ranking assumes a short completion. Admission assumes the full clamp.
pub const EXPECTED_OUTPUT_TOKENS: u64 = 512;
pub const HEDGE_CLOSENESS: f64 = 0.8;
pub const HEDGE_MIN_HEADROOM: f64 = 0.5;
pub const HEDGE_BUDGET_SHARE: f64 = 0.20;
pub const STICKY_CAPACITY: usize = 4_096;
pub const DECISION_LOG_CAPACITY: usize = 256;
pub const ON_DEVICE_CONTEXT: u64 = 3_800;
pub const DEFAULT_HEDGE_AFTER_MS: u64 = 900;
pub const DEFAULT_STICKY_TTL_MINUTES: u64 = 30;
const SWITCH_WINDOW_MS: i64 = 5 * 60 * 1_000;
const SCORE_EPSILON: f64 = 1e-12;
/// The printed score of a demoted metered candidate stops this fraction below
/// the lowest unmetered one, so `SCORE` is strictly non-increasing across the
/// demotion boundary.
const METERED_DISPLAY_HEADROOM: f64 = 0.95;
/// Maximum fraction of a score a nearly-empty metered pool may lose. The
/// curve is quadratic and starts at `SCARCITY_KNEE`, so a pool with most of
/// its allowance left keeps its quality advantage.
const SCARCITY_DEFAULT_WEIGHT: f64 = 0.90;
const SCARCITY_KNEE: f64 = 0.60;
/// A hard (numeric) request may still spend a scarce pool down to this score
/// factor, so the best model remains reachable when the answer needs it.
const HARD_REQUEST_SCARCITY_FLOOR: f64 = 0.98;

/// Owner-confirmed quota-free opencode-go contributor models (monthly_usage null
/// per https://opencode.ai/inference/go/v1/models). Kept explicit so the
/// default can be audited; do not add models without owner confirmation.
pub const DEFAULT_FREE_METERED_ALLOW: &[&str] = &[
    "opencode-go/beam-contributor",
    "opencode-go/iceman-contributor-free",
];

/// The scarcity penalty. `observed` is the state's remaining-fraction term:
/// unbounded is 1.0, and a metered monthly window at 57% remaining is 0.342.
/// The knee and the quadratic keep 95% remaining almost free while making
/// 55% lose a close contest to an unbounded pool.
fn scarcity_penalty(observed: f64, weight: f64) -> f64 {
    let scarcity = observed.clamp(0.0, 1.0);
    let shortfall = ((SCARCITY_KNEE - scarcity).max(0.0) / SCARCITY_KNEE).clamp(0.0, 1.0);
    1.0 - weight.clamp(0.0, 1.0) * shortfall * shortfall
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RequestEstimate {
    /// Uncalibrated, upward-biased input estimate.
    pub input_tokens: u64,
    pub max_tokens: u64,
}

impl RequestEstimate {
    pub fn from_body(body: &Value) -> Self {
        // Cheap and intentionally upward-biased; M3 calibrates it per provider
        // from reported `usage.prompt_tokens` once samples exist.
        let characters = serde_json::to_string(body)
            .map(|text| text.chars().count())
            .unwrap_or(0) as f64;
        let input_tokens = ((characters / 3.6) * 1.10).ceil() as u64;

        let max_tokens = ["max_tokens", "max_completion_tokens"]
            .iter()
            .find_map(|field| body.get(*field).and_then(as_u64))
            .unwrap_or(DEFAULT_MAX_TOKENS);

        Self {
            input_tokens,
            max_tokens,
        }
    }
}

/// What the body actually requires. This is the normalizer's output and the
/// input to eligibility and the degradation ladder.
#[derive(Debug, Clone, Default)]
pub struct Normalized {
    pub tools: bool,
    pub vision: bool,
    pub json_schema: bool,
    /// A `tool_calls`/`tool` message exists, so tools may not be dropped.
    pub tool_history: bool,
    pub stream: bool,
    /// The user content looks like arithmetic or a careful comparison.
    pub numeric: bool,
    pub session_key: Option<String>,
}

impl Normalized {
    pub fn from_body(body: &Value, session_header: Option<&str>) -> Self {
        let tools = body
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| !tools.is_empty())
            || body.get("tool_choice").is_some();
        let json_schema = body.get("response_format").is_some();
        let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);

        let mut vision = false;
        let mut tool_history = false;
        let mut user_text = String::new();
        if let Some(messages) = body.get("messages").and_then(Value::as_array) {
            for message in messages {
                let role = message.get("role").and_then(Value::as_str);
                if role == Some("tool") {
                    tool_history = true;
                }
                if message
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .is_some_and(|calls| !calls.is_empty())
                {
                    tool_history = true;
                }
                if role == Some("user") {
                    if let Some(text) = message.get("content").and_then(message_text) {
                        user_text.push_str(&text);
                        user_text.push('\n');
                    }
                }
                if let Some(content) = message.get("content").and_then(Value::as_array) {
                    for part in content {
                        let kind = part.get("type").and_then(Value::as_str).unwrap_or("");
                        if matches!(kind, "image_url" | "input_image" | "image") {
                            vision = true;
                        }
                    }
                }
            }
        }

        let session_key = session_header
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| session_fingerprint(body));

        Self {
            tools,
            vision,
            json_schema,
            tool_history,
            stream,
            numeric: numeric_request(&user_text),
            session_key,
        }
    }
}

/// Arithmetic/comparison intent detector. Presence of a number is not intent:
/// "5.4 million records" and "launched in 2019" are descriptions. A cue such
/// as `per`, `ratio`, `cheaper`, `versus`, `divide` or `times more` states
/// that the answer requires arithmetic, and a bare expression or a
/// comparison over two units of measure is its own evidence.
fn numeric_request(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();

    const INTENT_CUES: &[&str] = &[
        "cheaper",
        "cheapest",
        "most expensive",
        "least expensive",
        "ratio",
        "versus",
        " vs ",
        " vs.",
        "divide",
        "divided by",
        "times more",
        "times as",
        "how many times",
        "cost per",
        "price per",
        "per 1,000",
        "per 1000",
        "per unit",
        "per contact",
        "per person",
        "per request",
        "per token",
        "return on investment",
        "rate of return",
        "roi",
        "percent",
        "%",
        "percentile",
    ];
    if INTENT_CUES.iter().any(|cue| lower.contains(cue)) {
        return true;
    }

    const COMPARISON_CUES: &[&str] = &[
        "compare",
        "comparison",
        "larger",
        "smaller",
        "greater",
        "higher",
        "lower",
        "more than",
        "less than",
        "which is",
        "rank",
        "ordering",
        "best value",
        "worst value",
    ];
    let compares = COMPARISON_CUES.iter().any(|cue| lower.contains(cue));
    let units = number_with_unit_count(&lower);
    let numbers = number_count(&lower);

    // An explicit arithmetic expression is intent on its own when there is at
    // least one other number to operate on.
    if has_arithmetic_expression(&lower) && numbers >= 2 {
        return true;
    }

    // A comparison over two quantities with mixed units is arithmetic even
    // without the word "cheaper": "which is larger: 8.9k or 12k".
    if compares && numbers >= 2 && units >= 2 {
        return true;
    }

    // `per` is weaker than `cost per`, but "12 USD per 100 contacts" is
    // unmistakably a rate. Require two numbers and a unit so ordinary prose
    // with "per" does not trigger.
    let per_rate = contains_word(&lower, "per") && numbers >= 2 && units >= 2;
    per_rate || (compares && has_table_line(text))
}

fn contains_word(text: &str, word: &str) -> bool {
    text.split(|character: char| !character.is_ascii_alphanumeric())
        .any(|part| part == word)
}

fn number_count(text: &str) -> usize {
    let mut count = 0;
    let mut in_number = false;
    for byte in text.bytes() {
        if byte.is_ascii_digit() {
            if !in_number {
                count += 1;
                in_number = true;
            }
        } else if !matches!(byte, b'.' | b',') {
            in_number = false;
        }
    }
    count
}

fn number_with_unit_count(text: &str) -> usize {
    const UNITS: &[&str] = &[
        "usd", "brl", "eur", "gbp", "r$", "$", "€", "£", "kg", "km", "ms", "kb", "mb", "gb", "tb",
        "tok", "token", "tokens", "hour", "hr", "min", "sec", "second", "day", "month", "year",
        "unit", "units", "contact", "contacts", "%", "k", "m", "b",
    ];
    let bytes = text.as_bytes();
    let mut count = 0;
    for (index, byte) in bytes.iter().enumerate() {
        if !byte.is_ascii_digit() {
            continue;
        }
        let tail = &text[(index + 1).min(text.len())..];
        let head = &text[..index];
        let rest = tail.trim_start_matches([' ', '.', ',', '/']);
        if UNITS
            .iter()
            .any(|unit| rest.starts_with(unit) || head.trim_end().ends_with(unit))
        {
            count += 1;
        }
    }
    count
}

fn has_table_line(text: &str) -> bool {
    text.lines().any(|line| {
        let pipes = line.matches('|').count();
        let tabs = line.matches('\t').count();
        let numbers = line
            .split(|character: char| !character.is_ascii_digit() && character != '.')
            .filter(|part| part.parse::<f64>().is_ok())
            .count();
        pipes >= 2 || tabs >= 2 || numbers >= 3
    })
}

fn has_arithmetic_expression(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.windows(3).any(|window| {
        window[0].is_ascii_digit()
            && matches!(window[1], b'+' | b'*' | b'/' | b'=')
            && (window[2].is_ascii_digit() || window[2] == b' ')
    }) || text.contains(" = ")
}

/// `sha256(system prompt ‖ first user message)`, or `None` when the request has
/// neither. Header priority is applied by the caller.
fn session_fingerprint(body: &Value) -> Option<String> {
    let messages = body.get("messages").and_then(Value::as_array)?;
    let mut system = None;
    let mut user = None;
    for message in messages {
        let role = message.get("role").and_then(Value::as_str);
        if role == Some("system") && system.is_none() {
            system = message.get("content").and_then(message_text);
        }
        if role == Some("user") && user.is_none() {
            user = message.get("content").and_then(message_text);
        }
    }
    let system = system.unwrap_or_default();
    let user = user.unwrap_or_default();
    if system.is_empty() && user.is_empty() {
        return None;
    }
    let mut joined = system.into_bytes();
    joined.push(0);
    joined.extend_from_slice(user.as_bytes());
    Some(sha256::hex_digest(&joined))
}

fn message_text(content: &Value) -> Option<String> {
    if let Some(text) = content.as_str() {
        return Some(text.to_owned());
    }
    let parts = content.as_array()?;
    let mut text = String::new();
    for part in parts {
        if let Some(value) = part.get("text").and_then(Value::as_str) {
            text.push_str(value);
        }
    }
    Some(text)
}

fn as_u64(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_f64().map(|number| number.max(0.0) as u64))
}

#[derive(Debug, Clone)]
pub enum RouteTarget {
    Mode { mode: String, class: Class },
    Pinned { provider: String, model: String },
}

#[derive(Debug, Clone)]
pub struct RouteRequest {
    pub raw_model: String,
    pub target: RouteTarget,
    pub estimate: RequestEstimate,
    pub normalized: Normalized,
    /// True when the public model id ended in `-raw`. Compression is off for
    /// this request only; routing, spend and classes are unchanged.
    pub raw: bool,
}

impl RouteRequest {
    pub fn is_pinned(&self) -> bool {
        matches!(self.target, RouteTarget::Pinned { .. })
    }

    pub fn mode_id(&self) -> Option<&str> {
        match &self.target {
            RouteTarget::Mode { mode, .. } => Some(mode),
            RouteTarget::Pinned { .. } => None,
        }
    }

    pub fn class(&self) -> Option<Class> {
        match &self.target {
            RouteTarget::Mode { class, .. } => Some(*class),
            RouteTarget::Pinned { .. } => None,
        }
    }
}

/// The per-term breakdown recorded for every scored decision. This is the
/// answer to "why did this model win?" that survives into `/_system/decisions`.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ScoreBreakdown {
    pub quality: f64,
    /// Family/override score before the recency adjustment.
    pub quality_base: f64,
    pub quality_recency: f64,
    /// `search` or `reasoning` when the model id advertises a role.
    pub role: Option<String>,
    /// Where the quality number came from (`curated-family`, `derived`, …).
    pub quality_evidence: Option<String>,
    /// False when quality had no evidence at all.
    pub quality_known: bool,
    /// Confidence penalty applied to the quality term when it is unknown.
    pub quality_confidence: f64,
    pub cost_score: f64,
    pub reliability: f64,
    pub latency: f64,
    pub headroom: f64,
    pub scarcity: f64,
    pub affinity: f64,
    pub confidence: f64,
    pub reasoning_penalty: f64,
    pub scarcity_factor: f64,
    pub role_factor: f64,
    pub numeric_factor: f64,
    pub score: f64,
    pub weights: ScoreWeights,
}

/// The weights actually applied to the terms above.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ScoreWeights {
    pub primary: f64,
    pub health: f64,
    pub affinity: f64,
    /// Health sub-weights.
    pub reliability: f64,
    pub latency: f64,
    pub headroom: f64,
    /// Multiplicative scarcity reduction, at most `scarcity_weight`.
    pub scarcity: f64,
}

/// Tunables the router normally receives from `[router]`.
#[derive(Debug, Clone)]
pub struct RoutingPolicy {
    pub scarcity: bool,
    pub scarcity_weight: f64,
    pub numeric_heuristic: bool,
    /// Provider/model ids or glob patterns that may be admitted in `free`
    /// mode even when their provider is metered/quota-limited. Empty means
    /// no metered models are admitted in free mode.
    pub free_metered_allow: Vec<String>,
}

pub fn default_free_metered_allow() -> Vec<String> {
    DEFAULT_FREE_METERED_ALLOW
        .iter()
        .map(|value| (*value).to_owned())
        .collect()
}

impl Default for RoutingPolicy {
    fn default() -> Self {
        Self {
            scarcity: true,
            scarcity_weight: SCARCITY_DEFAULT_WEIGHT,
            numeric_heuristic: true,
            free_metered_allow: default_free_metered_allow(),
        }
    }
}

/// One dispatchable endpoint in a planned request. The second arm of a hedge
/// and every failover alternative behind the chosen endpoint share this shape.
#[derive(Debug, Clone)]
pub struct RouteArm {
    pub provider_id: String,
    pub model_id: String,
    pub score: f64,
    pub price: Option<ResolvedPrice>,
    pub worst_case: f64,
    pub expected_cost: f64,
    pub max_tokens: u64,
    pub quality: f64,
    pub family: Option<String>,
    pub breakdown: ScoreBreakdown,
}

/// The historical name for the second arm of a hedge.
pub type HedgeArm = RouteArm;

/// The ranked dispatch order for one request: the decision that was made and
/// every endpoint behind it, in the mode's order.
///
/// The list is fixed at selection time. A failover after a retryable upstream
/// failure therefore cannot silently degrade the request (drop tools or vision,
/// or move to another mode) the way re-running the ladder could.
#[derive(Debug, Clone)]
pub struct RoutePlan {
    pub decision: Decision,
    pub fallbacks: Vec<RouteArm>,
}

#[derive(Debug, Clone)]
pub struct Decision {
    pub id: u64,
    pub provider_id: String,
    pub model_id: String,
    pub score: f64,
    /// `None` for an explicit `<provider>/<model>` pin.
    pub mode: Option<String>,
    /// Set when a ladder step changed the mode (`low -> free`).
    pub mode_from: Option<String>,
    pub why: Vec<String>,
    pub degraded: Vec<String>,
    /// A response header warning for a known limitation of the choice.
    pub warning: Option<String>,
    /// The price in force at dispatch. Spend is charged from this snapshot,
    /// never from the catalog's current price.
    pub price: Option<ResolvedPrice>,
    /// Worst-case cost used for admission.
    pub worst_case: f64,
    /// Expected cost used for ranking.
    pub expected_cost: f64,
    /// `max_tokens` after clamping to the selected model's output limit.
    pub max_tokens: u64,
    pub quality: f64,
    pub family: Option<String>,
    pub breakdown: ScoreBreakdown,
    pub hedge: Option<HedgeArm>,
    pub session: Option<String>,
    /// Set when a compression lever ran, including `off` when the master
    /// switch suppressed it.
    pub compression: Option<CompressionReport>,
}

impl Decision {
    pub fn header_value(&self) -> String {
        let mode = match (&self.mode_from, &self.mode) {
            (Some(from), Some(to)) => format!("{from}->{to}"),
            (None, Some(mode)) => mode.clone(),
            _ => "pin".to_owned(),
        };
        let mut header = format!(
            "{}/{} mode={} score={:.3} why={}",
            self.provider_id,
            self.model_id,
            mode,
            self.score,
            self.why.join(",")
        );
        if !self.degraded.is_empty() {
            header.push_str(&format!(" degraded={}", self.degraded.join(",")));
        }
        if let Some(compression) = &self.compression {
            header.push_str(&format!(" compression={}", compression.decision_term()));
        }
        header
    }
}

/// A view of the decision log, sufficient for `/_system/decisions` and tests.
#[derive(Debug, Clone)]
pub struct DecisionRecord {
    pub id: u64,
    pub at: i64,
    pub session: Option<String>,
    pub provider_id: String,
    pub model_id: String,
    pub mode: Option<String>,
    pub mode_from: Option<String>,
    pub score: f64,
    pub why: Vec<String>,
    pub degraded: Vec<String>,
    pub warning: Option<String>,
    pub breakdown: ScoreBreakdown,
    pub hedge: Option<String>,
    pub compression: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Excluded {
    pub provider: String,
    pub model: Option<String>,
    pub reason: String,
}

/// One candidate in `/_system/route`, already ranked as the router would rank
/// it. `score` is the raw objective score, never a quality number;
/// `effective_score` is the display value the ordering projects it to (equal
/// outside `free`'s metered demotion), and `rank` is the position in the mode's
/// effective order. `terms`/`why` explain how the score was built.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RouteCandidate {
    pub rank: usize,
    pub provider: String,
    pub model: String,
    /// The raw objective score, also carried in `terms`.
    pub score: f64,
    /// The score printed in the `SCORE` column: raw except for a demoted
    /// metered candidate, which is projected below every unmetered one.
    pub effective_score: f64,
    pub terms: RouteTerms,
    /// One phrase per material term, for a one-line `WHY` column.
    pub why: Vec<String>,
}

/// The terms that produced a candidate's score, with the weights applied.
/// Every multiplicative factor is a separate field, so a surprising winner can
/// be explained without re-deriving the router in the reader's head.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RouteTerms {
    /// The mode's objective: `quality`, `cost` or `value`.
    pub objective: String,
    /// The primary term after the objective is applied.
    pub primary: f64,
    /// Effective quality: the curated score times the unknown-quality penalty.
    pub quality: f64,
    /// The cost term before the objective consumes it.
    pub cost: f64,
    /// The class-weighted health term (`reliability`, `latency`, `headroom`).
    pub health: f64,
    pub reliability: f64,
    pub latency: f64,
    pub headroom: f64,
    /// How scarce the provider's tightest window is, in `0..=1`.
    pub scarcity: f64,
    /// The multiplicative scarcity reduction derived from `scarcity`.
    pub scarcity_factor: f64,
    pub affinity: f64,
    pub confidence: f64,
    pub reasoning_penalty: f64,
    pub numeric_factor: f64,
    pub role_factor: f64,
    /// Proven models outrank unproven ones before the score is compared, so
    /// this is part of the ordering explanation even when it is not a factor.
    pub proven: bool,
    /// True when `free` demotes this metered candidate below every unmetered
    /// one. The raw score is unchanged; this is the first key of the effective
    /// order, and `why` says `deprioritised` or `metered-allowlisted`.
    pub demoted: bool,
    pub weights: ScoreWeights,
}

impl RouteTerms {
    /// The `WHY` column: the primary term, health, and every factor that
    /// actually moved the score. Terms that are exactly neutral stay out.
    fn phrases(&self) -> Vec<String> {
        let mut why = vec![format!("{} {:.2}", self.objective, self.primary)];
        if self.objective != "quality" {
            why.push(format!("quality {:.2}", self.quality));
        }
        why.push(format!("health {:.2}", self.health));
        if self.scarcity < 1.0 - SCORE_EPSILON {
            why.push(format!("scarcity {:.2}", self.scarcity));
        }
        if self.confidence < 1.0 - SCORE_EPSILON {
            why.push(format!("unproven {:.2}", self.confidence));
        }
        if self.reasoning_penalty < 1.0 - SCORE_EPSILON {
            why.push(format!("reasoning {:.2}", self.reasoning_penalty));
        }
        if self.numeric_factor < 1.0 - SCORE_EPSILON {
            why.push(format!("numeric {:.2}", self.numeric_factor));
        }
        if self.role_factor < 1.0 - SCORE_EPSILON {
            why.push(format!("role {:.2}", self.role_factor));
        }
        if self.affinity > SCORE_EPSILON {
            why.push("affinity".to_owned());
        }
        if self.proven {
            // The sort puts proven above unproven before comparing scores, so
            // a lower score can legitimately outrank a higher one. Say which
            // side of that line this candidate is on.
            why.push("proven".to_owned());
        }
        why
    }
}

/// A dry run of one mode's selection: the same candidate set, order and score
/// the router would use, with no dispatch and no write of any kind.
#[derive(Debug, Clone)]
pub struct RoutePreview {
    /// The model id exactly as requested (`auto`, `low-smart`, `low-raw`).
    pub model: String,
    /// The mode whose candidate set is ranked (the cheaper mode when the
    /// budget ladder moved the request).
    pub mode: String,
    /// Set when the budget ladder moved the request to a cheaper mode.
    pub mode_from: Option<String>,
    pub class: Class,
    /// True when the id ended in `-raw`: compression is off for the request,
    /// but the candidate set and order are identical.
    pub raw: bool,
    /// The ladder steps a real request would take (`vision`, `tools`, `budget`).
    pub degraded: Vec<String>,
    pub candidates: Vec<RouteCandidate>,
    pub excluded: Vec<Excluded>,
}

#[derive(Debug, thiserror::Error)]
pub enum RouteError {
    #[error(
        "unknown model `{0}`; use `auto`, a mode id, `<mode>-<class>`, or `<provider>/<model>`"
    )]
    UnknownModel(String),

    #[error("unknown mode `{name}`; available modes: {available}")]
    UnknownMode { name: String, available: String },

    #[error(
        "`{0}` is a pinned model, not a mode; only `auto`, a mode id or `<mode>-<class>` has a \
         candidate set to rank"
    )]
    NotAMode(String),

    #[error("no eligible model for `{model}` in mode `{mode}`")]
    NoEligible {
        model: String,
        mode: String,
        excluded: Vec<Excluded>,
        retry_after: Option<u64>,
    },

    #[error("{message}")]
    QuotaExhausted {
        model: String,
        mode: String,
        message: String,
        retry_after: Option<u64>,
        excluded: Vec<Excluded>,
    },
}

/// If the no-eligible outcome is caused by quota exhaustion (rpd/rpm limit
/// reached with a known reset), return a terminal quota error. This prevents
/// clients from retrying a pool that cannot recover until reset.
fn quota_exhaustion_error(
    model: &str,
    mode: &Mode,
    catalog: &Catalog,
    live: &dyn AdmissionState,
    excluded: &[Excluded],
) -> Option<RouteError> {
    let mut exhausted: Vec<crate::state::QuotaExhaustion> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for endpoint in &catalog.endpoints {
        if seen.insert(endpoint.provider_id.clone()) {
            if let Some(ex) = live.quota_exhaustion(&endpoint.provider_id) {
                // A configured zero limit means "no allowance" by config, not a
                // runtime daily quota hit; keep the normal no-eligible path.
                if ex.limit != Some(0) {
                    exhausted.push(ex);
                }
            }
        }
    }
    for entry in excluded {
        if seen.insert(entry.provider.clone()) {
            if let Some(ex) = live.quota_exhaustion(&entry.provider) {
                if ex.limit != Some(0) {
                    exhausted.push(ex);
                }
            }
        }
    }
    if exhausted.is_empty() {
        return None;
    }

    // Only surface as terminal quota exhaustion when quota is the blocker.
    // Allow provider-level availability noise, but do not mask capability /
    // price / config mismatches.
    let has_non_quota_block = excluded.iter().any(|e| {
        let r = e.reason.to_ascii_lowercase();
        !(r.contains("quota exhausted")
            || r.contains("unreachable")
            || r.contains("no models")
            || r.contains("provider exposed no models"))
    });
    if has_non_quota_block {
        return None;
    }

    exhausted.sort_by_key(|e| (e.kind != crate::state::QuotaKind::Rpd, e.reset_at));
    let ex = &exhausted[0];
    Some(RouteError::QuotaExhausted {
        model: model.to_owned(),
        mode: mode.id.clone(),
        message: ex.terminal_message(&mode.id),
        retry_after: live.soonest_reset_secs(),
        excluded: excluded.to_vec(),
    })
}

/// Live state the router reads. Everything here is measured (M2) or in-memory
/// routing memory; none of it does I/O.
pub trait AdmissionState {
    fn exclusion(
        &self,
        provider: &str,
        model: &str,
        mode: Option<&Mode>,
        worst_case: f64,
    ) -> Option<String>;

    fn reliability(&self, _provider: &str, _model: &str) -> f64 {
        1.0
    }

    fn latency_score(&self, _provider: &str, _model: &str) -> f64 {
        1.0
    }

    fn headroom(&self, _provider: &str) -> f64 {
        1.0
    }

    /// How costly it is to spend from this provider's tightest metered window,
    /// in `0..=1`. 1.0 means effectively unbounded (or unmetered).
    fn scarcity(&self, _provider: &str) -> f64 {
        1.0
    }

    fn calibration(&self, _provider: &str) -> f64 {
        1.0
    }

    fn budget_remaining_for(&self, _mode: &Mode) -> Option<f64> {
        None
    }

    fn soonest_reset_secs(&self) -> Option<u64> {
        None
    }

    /// Structured quota exhaustion detail, used to surface a terminal error
    /// instead of a generic retryable no-eligible response.
    fn quota_exhaustion(&self, _provider: &str) -> Option<crate::state::QuotaExhaustion> {
        None
    }
}

/// The stateless view used by unit tests and by requests with no runtime.
pub struct OpenState;

impl AdmissionState for OpenState {
    fn exclusion(
        &self,
        _provider: &str,
        _model: &str,
        _mode: Option<&Mode>,
        _worst_case: f64,
    ) -> Option<String> {
        None
    }
}

#[derive(Debug, Clone)]
struct StickyEntry {
    provider: String,
    model: String,
    expires_at: i64,
}

#[derive(Default)]
struct StickyCache {
    entries: HashMap<String, StickyEntry>,
    order: VecDeque<String>,
}

impl StickyCache {
    fn get(&mut self, key: &str, now: i64) -> Option<(String, String)> {
        let entry = self.entries.get(key)?;
        if entry.expires_at <= now {
            self.entries.remove(key);
            self.order.retain(|existing| existing != key);
            return None;
        }
        let endpoint = (entry.provider.clone(), entry.model.clone());
        self.touch(key);
        Some(endpoint)
    }

    fn insert(&mut self, key: String, provider: String, model: String, expires_at: i64) {
        self.entries.insert(
            key.clone(),
            StickyEntry {
                provider,
                model,
                expires_at,
            },
        );
        self.touch(&key);
        while self.entries.len() > STICKY_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn touch(&mut self, key: &str) {
        self.order.retain(|existing| existing != key);
        self.order.push_back(key.to_owned());
    }

    fn remove(&mut self, key: &str) {
        self.entries.remove(key);
        self.order.retain(|existing| existing != key);
    }
}

#[derive(Clone)]
struct Candidate {
    provider_id: String,
    model_id: String,
    price: Option<ResolvedPrice>,
    worst_case: f64,
    expected_cost: f64,
    max_tokens: u64,
    quality: f64,
    quality_known: bool,
    family: Option<String>,
    role: Option<Role>,
    /// Zero price per token, but a finite provider allowance.
    metered: bool,
    numeric_ready: bool,
    hard_request: bool,
    headroom: f64,
    affinity: f64,
    cost_score: f64,
    score: f64,
    breakdown: ScoreBreakdown,
    proven: bool,
    switches: u32,
}

struct Attempt {
    candidates: Vec<Candidate>,
    excluded: Vec<Excluded>,
}

/// The output of the degradation ladder, shared verbatim by a real decision
/// and the side-effect-free dry run.
struct Selection {
    mode: Mode,
    mode_from: Option<String>,
    degraded: Vec<String>,
    requirements: Requirements,
    attempt: Attempt,
}

pub struct Router {
    modes: Vec<Mode>,
    default_mode: String,
    hedge_after_ms: u64,
    sticky_ttl_ms: i64,
    clock: Arc<dyn Clock>,
    quality: QualityTable,
    policy: RoutingPolicy,
    sticky: Mutex<StickyCache>,
    switches: Mutex<HashMap<(String, String), VecDeque<i64>>>,
    warned: Mutex<HashSet<String>>,
    decisions: Mutex<VecDeque<DecisionRecord>>,
    next_decision_id: AtomicU64,
}

impl Router {
    pub fn new(modes: Vec<Mode>, default_mode: String) -> Self {
        Self::configured(
            modes,
            default_mode,
            DEFAULT_HEDGE_AFTER_MS,
            DEFAULT_STICKY_TTL_MINUTES,
            QualityTable::default(),
            Arc::new(SystemClock),
        )
    }

    pub fn configured(
        modes: Vec<Mode>,
        default_mode: String,
        hedge_after_ms: u64,
        sticky_ttl_minutes: u64,
        quality: QualityTable,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            modes,
            default_mode,
            hedge_after_ms: hedge_after_ms.max(1),
            sticky_ttl_ms: (sticky_ttl_minutes as i64) * 60_000,
            clock,
            quality,
            policy: RoutingPolicy::default(),
            sticky: Mutex::new(StickyCache::default()),
            switches: Mutex::new(HashMap::new()),
            warned: Mutex::new(HashSet::new()),
            decisions: Mutex::new(VecDeque::new()),
            next_decision_id: AtomicU64::new(1),
        }
    }

    /// Apply the `[router]` policy after construction. Kept separate so the
    /// existing `configured` call sites and tests keep a stable signature.
    pub fn with_policy(mut self, policy: RoutingPolicy) -> Self {
        self.policy = policy;
        self
    }

    fn is_free_metered_allowed(&self, provider: &str, model: &str) -> bool {
        let target = format!("{provider}/{model}");
        self.policy.free_metered_allow.iter().any(|pattern| {
            let pattern = pattern.trim();
            if pattern.is_empty() {
                return false;
            }
            if let Some(prefix) = pattern.strip_suffix('*') {
                target.starts_with(prefix)
            } else {
                pattern == target
            }
        })
    }

    pub fn modes(&self) -> &[Mode] {
        &self.modes
    }

    pub fn default_mode(&self) -> &str {
        &self.default_mode
    }

    pub fn mode(&self, id: &str) -> Option<&Mode> {
        self.modes.iter().find(|mode| mode.id == id)
    }

    pub fn hedge_after_ms(&self) -> u64 {
        self.hedge_after_ms
    }

    pub fn quality(&self) -> &QualityTable {
        &self.quality
    }

    /// Resolve the public model id plus an optional `X-Lanemux-Mode` override.
    pub fn request(
        &self,
        model: &str,
        header_mode: Option<&str>,
        body: &Value,
    ) -> Result<RouteRequest, RouteError> {
        self.request_with_session(model, header_mode, None, body)
    }

    pub fn request_with_session(
        &self,
        model: &str,
        header_mode: Option<&str>,
        session_header: Option<&str>,
        body: &Value,
    ) -> Result<RouteRequest, RouteError> {
        let raw = model.trim();
        if raw.is_empty() {
            return Err(RouteError::UnknownModel(model.to_owned()));
        }

        // Orca sends the provider-prefixed form; direct clients send the bare
        // id. Both address the same gateway model.
        let normalized_model = raw.strip_prefix("lanemux/").unwrap_or(raw);
        let normalized = Normalized::from_body(body, session_header);

        if let Some((provider, model_id)) = normalized_model.split_once('/') {
            if !provider.is_empty() && !model_id.is_empty() {
                return Ok(RouteRequest {
                    raw_model: raw.to_owned(),
                    target: RouteTarget::Pinned {
                        provider: provider.to_owned(),
                        model: model_id.to_owned(),
                    },
                    estimate: RequestEstimate::from_body(body),
                    normalized,
                    raw: false,
                });
            }
        }

        let header_mode = header_mode
            .map(str::trim)
            .filter(|mode| !mode.is_empty())
            .map(|mode| self.resolve_mode_name(mode))
            .transpose()?;

        // `caveman` used to be a built-in mode. A client still asking for it
        // gets a 400 that names the current modes, never a silent fallback.
        if is_legacy_caveman_model(normalized_model) {
            return Err(RouteError::UnknownMode {
                name: normalized_model.to_owned(),
                available: self.available_modes(),
            });
        }

        // `-raw` is an override, not a mode: strip it before the ordinary id
        // resolution. An exact mode id wins, so a mode literally named
        // `client-raw` remains addressable.
        let (model_id, raw_compression) = if self.mode(normalized_model).is_some() {
            (normalized_model, false)
        } else if let Some(base) = normalized_model.strip_suffix("-raw") {
            if base.is_empty() {
                return Err(RouteError::UnknownModel(raw.to_owned()));
            }
            (base, true)
        } else {
            (normalized_model, false)
        };

        // Exact mode ids win over the `<mode>-<class>` derivation, so a mode
        // literally called `client-fast` remains addressable.
        let (mode, class) = if model_id == "auto" {
            (
                header_mode.unwrap_or_else(|| self.default_mode.clone()),
                Class::Auto,
            )
        } else if self.mode(model_id).is_some() {
            (
                header_mode.unwrap_or_else(|| model_id.to_owned()),
                Class::Auto,
            )
        } else if let Some((base, class)) = split_class(model_id) {
            let mode = if base == "auto" {
                self.default_mode.clone()
            } else {
                base.to_owned()
            };
            if self.mode(&mode).is_none() {
                return Err(RouteError::UnknownModel(raw.to_owned()));
            }
            (header_mode.unwrap_or(mode), class)
        } else {
            return Err(RouteError::UnknownModel(raw.to_owned()));
        };

        if self.mode(&mode).is_none() {
            return Err(RouteError::UnknownMode {
                name: mode,
                available: self.available_modes(),
            });
        }

        Ok(RouteRequest {
            raw_model: raw.to_owned(),
            target: RouteTarget::Mode { mode, class },
            estimate: RequestEstimate::from_body(body),
            normalized,
            raw: raw_compression,
        })
    }

    fn resolve_mode_name(&self, name: &str) -> Result<String, RouteError> {
        if name == "auto" {
            return Ok(self.default_mode.clone());
        }
        match self.mode(name) {
            Some(mode) => Ok(mode.id.clone()),
            None => Err(RouteError::UnknownMode {
                name: name.to_owned(),
                available: self.available_modes(),
            }),
        }
    }

    fn available_modes(&self) -> String {
        self.modes
            .iter()
            .map(|mode| mode.id.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn choose(
        &self,
        request: &RouteRequest,
        catalog: &Catalog,
    ) -> Result<Decision, RouteError> {
        self.choose_with(request, catalog, &OpenState)
    }

    pub fn choose_with(
        &self,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
    ) -> Result<Decision, RouteError> {
        self.plan_with(request, catalog, live)
            .map(|plan| plan.decision)
    }

    /// The full ranked plan for one request: the chosen decision plus the
    /// endpoints behind it. `chat_completions` keeps the tail so a retryable
    /// upstream failure can fail over without re-running the ladder.
    pub fn plan_with(
        &self,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
    ) -> Result<RoutePlan, RouteError> {
        match &request.target {
            RouteTarget::Pinned { provider, model } => {
                let decision = self.choose_pinned(provider, model, request, catalog, live)?;
                Ok(RoutePlan {
                    decision,
                    fallbacks: Vec::new(),
                })
            }
            RouteTarget::Mode { mode, class } => {
                let mode = self
                    .mode(mode)
                    .cloned()
                    .ok_or_else(|| RouteError::UnknownMode {
                        name: mode.clone(),
                        available: self.available_modes(),
                    })?;
                self.plan_mode(&mode, *class, request, catalog, live)
            }
        }
    }

    /// Rank the candidate set one mode would route over, without dispatching
    /// or writing anything. This is the body of `GET /_system/route`.
    pub fn route_preview(
        &self,
        model: &str,
        catalog: &Catalog,
        live: &dyn AdmissionState,
    ) -> Result<RoutePreview, RouteError> {
        self.route_preview_with_body(model, &Value::Object(Default::default()), catalog, live)
    }

    /// The same preview for an explicit request body. The endpoint sends an
    /// empty body (class requirements only); tests pass the body a real
    /// request would send to prove the ranking matches the decision.
    pub fn route_preview_with_body(
        &self,
        model: &str,
        body: &Value,
        catalog: &Catalog,
        live: &dyn AdmissionState,
    ) -> Result<RoutePreview, RouteError> {
        let request = self.request(model, None, body)?;
        let (mode_id, class) = match &request.target {
            RouteTarget::Mode { mode, class } => (mode.clone(), *class),
            RouteTarget::Pinned { .. } => {
                return Err(RouteError::NotAMode(request.raw_model.clone()));
            }
        };
        let mode = self
            .mode(&mode_id)
            .cloned()
            .ok_or_else(|| RouteError::UnknownMode {
                name: mode_id.clone(),
                available: self.available_modes(),
            })?;

        // Rehearsal: the ladder is the real one, but nothing is recorded. The
        // once-per-family log line is skipped too, and the decision log,
        // switch memory, quota, spend, breakers and stickiness are untouched.
        let selection = self.selection(&mode, class, &request, catalog, live, None, true);
        // `attempt` sorts for selection, where a proven endpoint outranks an
        // unproven one before the score is compared, and `free` demotes a
        // metered endpoint. The preview reads the same metered key, then the
        // score order M19b established: a metered row cannot claim to beat an
        // unmetered one, and rank 1 is the live choice for the same state.
        let mut ordered = selection.attempt.candidates;
        ordered.sort_by(|left, right| compare_preview_candidates(&selection.mode, left, right));
        let prefers_unmetered = selection.mode.prefers_unmetered();
        let has_unmetered = ordered.iter().any(|candidate| !candidate.metered);
        let metered_marker = if prefers_unmetered {
            Some(if has_unmetered {
                "deprioritised"
            } else {
                // No unmetered candidate survived; any metered one present in
                // free mode was explicitly admitted by router.free_metered_allow.
                "metered-allowlisted"
            })
        } else {
            None
        };
        let effective_scores = display_scores(&selection.mode, &ordered);
        let mut candidates = Vec::with_capacity(ordered.len());
        for (index, candidate) in ordered.iter().enumerate() {
            candidates.push(route_candidate(
                index + 1,
                candidate,
                &selection.mode,
                class,
                metered_marker,
                effective_scores[index],
            ));
        }

        // The dry run answers for models. A provider that is down or exposes
        // no models contributes no endpoint and is reported by health/catalog;
        // inventing a pseudo-model row here would break the one-row-per-model
        // guarantee.
        Ok(RoutePreview {
            model: request.raw_model,
            mode: selection.mode.id,
            mode_from: selection.mode_from,
            class,
            raw: request.raw,
            degraded: selection.degraded,
            candidates,
            excluded: selection.attempt.excluded,
        })
    }

    fn choose_pinned(
        &self,
        provider: &str,
        model: &str,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
    ) -> Result<Decision, RouteError> {
        if catalog.provider(provider).is_none() {
            return Err(RouteError::UnknownModel(request.raw_model.clone()));
        }
        let id = self.next_decision_id.fetch_add(1, Ordering::SeqCst);
        let decision = match catalog.endpoint(provider, model) {
            Some(endpoint) => {
                let max_tokens = clamp_max_tokens(request.estimate.max_tokens, endpoint);
                let (worst, expected) = costs(endpoint, request, max_tokens, live, provider);
                let evaluated = self
                    .quality
                    .evaluate_with_context(&endpoint.model.id, endpoint.model.context_length);
                let breakdown = ScoreBreakdown {
                    quality: evaluated.score,
                    quality_base: evaluated.base,
                    quality_recency: evaluated.recency,
                    role: evaluated.role.map(|role| role.as_str().to_owned()),
                    quality_evidence: Some(evaluated.evidence.as_str().to_owned()),
                    quality_known: evaluated.known,
                    quality_confidence: if evaluated.known {
                        1.0
                    } else {
                        UNKNOWN_QUALITY_CONFIDENCE
                    },
                    score: 1.0,
                    ..ScoreBreakdown::default()
                };
                Decision {
                    id,
                    provider_id: provider.to_owned(),
                    model_id: model.to_owned(),
                    score: 1.0,
                    mode: None,
                    mode_from: None,
                    why: vec!["pinned".to_owned()],
                    degraded: Vec::new(),
                    warning: None,
                    price: endpoint.price,
                    worst_case: worst,
                    expected_cost: expected,
                    max_tokens,
                    quality: evaluated.score,
                    family: evaluated.family,
                    breakdown,
                    hedge: None,
                    session: request.normalized.session_key.clone(),
                    compression: None,
                }
            }
            None => Decision {
                id,
                provider_id: provider.to_owned(),
                model_id: model.to_owned(),
                score: 1.0,
                mode: None,
                mode_from: None,
                why: vec!["pinned".to_owned()],
                degraded: Vec::new(),
                warning: None,
                price: None,
                worst_case: 0.0,
                expected_cost: 0.0,
                max_tokens: request.estimate.max_tokens,
                quality: 0.0,
                family: None,
                breakdown: ScoreBreakdown::default(),
                hedge: None,
                session: request.normalized.session_key.clone(),
                compression: None,
            },
        };
        self.record_decision(&decision);
        Ok(decision)
    }

    fn plan_mode(
        &self,
        mode: &Mode,
        class: Class,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
    ) -> Result<RoutePlan, RouteError> {
        let pin = self.pinned_endpoint(request.normalized.session_key.as_deref());
        let selection = self.selection(mode, class, request, catalog, live, pin.as_ref(), false);
        let Selection {
            mode: selected_mode,
            mode_from,
            degraded,
            requirements,
            attempt,
        } = selection;

        if !attempt.candidates.is_empty() {
            let (decision, fallbacks) = self.select(
                &selected_mode,
                mode_from,
                degraded,
                attempt,
                request,
                pin,
                live,
            );
            return Ok(RoutePlan {
                decision,
                fallbacks,
            });
        }

        // Step 5: on-device, only when a real Apple endpoint exists.
        if !requirements.vision {
            if let Some(decision) = self.on_device(mode, request, catalog, live, &degraded) {
                self.record_decision(&decision);
                return Ok(RoutePlan {
                    decision,
                    fallbacks: Vec::new(),
                });
            }
        }

        // Step 6: 503 with every endpoint's single reason.
        let mut excluded = attempt.excluded;
        for status in &catalog.providers {
            if status.reachable && status.model_count == 0 {
                excluded.push(Excluded {
                    provider: status.id.clone(),
                    model: None,
                    reason: "provider exposed no models".to_owned(),
                });
            } else if !status.reachable {
                excluded.push(Excluded {
                    provider: status.id.clone(),
                    model: None,
                    reason: format!(
                        "unreachable: {}",
                        status.error.as_deref().unwrap_or("no detail")
                    ),
                });
            }
        }
        if let Some(err) =
            quota_exhaustion_error(&request.raw_model, mode, catalog, live, &excluded)
        {
            return Err(err);
        }
        Err(RouteError::NoEligible {
            model: request.raw_model.clone(),
            mode: mode.id.clone(),
            excluded,
            retry_after: live.soonest_reset_secs(),
        })
    }

    /// The degradation ladder and the candidate set for one mode, before any
    /// selection-side effect. `choose_mode` and `/_system/route` both call
    /// this, so the dry run cannot drift from the real decision.
    #[allow(clippy::too_many_arguments)]
    fn selection(
        &self,
        mode: &Mode,
        class: Class,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
        pin: Option<&(String, String)>,
        rehearsing: bool,
    ) -> Selection {
        let base_requirements = merge_requirements(class.requirements(), &request.normalized);
        let mut degraded: Vec<String> = Vec::new();

        // Step 4 can pre-empt the ladder: a mode whose budget is already gone
        // degrades first rather than selecting a zero-priced endpoint under
        // the exhausted mode and hiding the fact.
        let budget_exhausted = mode.on_budget_end == crate::mode::OnBudgetEnd::Degrade
            && budget_is_exhausted(mode, live);
        if budget_exhausted {
            if let Some((cheaper, attempt, steps)) = self.try_cheaper_ladder(
                mode,
                base_requirements,
                request,
                catalog,
                live,
                pin,
                rehearsing,
            ) {
                return Selection {
                    mode: cheaper,
                    mode_from: Some(mode.id.clone()),
                    degraded: steps,
                    requirements: base_requirements,
                    attempt,
                };
            }
        }

        // Step 1: exact mode and class.
        let mut requirements = base_requirements;
        let mut current = self.attempt(mode, requirements, request, catalog, live, pin, rehearsing);
        let mut selected_mode = mode.clone();
        let mut mode_from = None;
        if budget_exhausted {
            current.candidates.clear();
        }

        // Step 2: drop vision, answer in text.
        if !budget_exhausted && current.candidates.is_empty() && requirements.vision {
            requirements.vision = false;
            degraded.push("vision".to_owned());
            current = self.attempt(mode, requirements, request, catalog, live, pin, rehearsing);
        }

        // Step 3: drop tools, but never mid-tool-loop.
        if !budget_exhausted
            && current.candidates.is_empty()
            && requirements.tools
            && !request.normalized.tools
            && !request.normalized.tool_history
        {
            requirements.tools = false;
            degraded.push("tools".to_owned());
            current = self.attempt(mode, requirements, request, catalog, live, pin, rehearsing);
        }

        // Step 4: budget exhausted -> the next cheaper mode.
        if !budget_exhausted
            && current.candidates.is_empty()
            && mode.on_budget_end == crate::mode::OnBudgetEnd::Degrade
            && budget_tripped(mode, &current, live)
        {
            if let Some((cheaper, attempt, steps)) =
                self.try_cheaper_ladder(mode, requirements, request, catalog, live, pin, rehearsing)
            {
                current = attempt;
                selected_mode = cheaper;
                mode_from = Some(mode.id.clone());
                degraded.extend(steps);
            }
        }

        Selection {
            mode: selected_mode,
            mode_from,
            degraded,
            requirements,
            attempt: current,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_cheaper_ladder(
        &self,
        mode: &Mode,
        requirements: Requirements,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
        pin: Option<&(String, String)>,
        rehearsing: bool,
    ) -> Option<(Mode, Attempt, Vec<String>)> {
        for cheaper in self.cheaper_modes(mode) {
            let mut requirements = requirements;
            let mut steps = vec!["budget".to_owned()];
            let mut attempt = self.attempt(
                &cheaper,
                requirements,
                request,
                catalog,
                live,
                pin,
                rehearsing,
            );
            if attempt.candidates.is_empty() && requirements.vision {
                requirements.vision = false;
                steps.push("vision".to_owned());
                attempt = self.attempt(
                    &cheaper,
                    requirements,
                    request,
                    catalog,
                    live,
                    pin,
                    rehearsing,
                );
            }
            if attempt.candidates.is_empty()
                && requirements.tools
                && !request.normalized.tools
                && !request.normalized.tool_history
            {
                requirements.tools = false;
                steps.push("tools".to_owned());
                attempt = self.attempt(
                    &cheaper,
                    requirements,
                    request,
                    catalog,
                    live,
                    pin,
                    rehearsing,
                );
            }
            if !attempt.candidates.is_empty() {
                return Some((cheaper, attempt, steps));
            }
        }
        None
    }

    /// The full hard filter plus scoring for one mode/requirement set.
    #[allow(clippy::too_many_arguments)]
    fn attempt(
        &self,
        mode: &Mode,
        requirements: Requirements,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
        pin: Option<&(String, String)>,
        rehearsing: bool,
    ) -> Attempt {
        let mut candidates = Vec::new();
        let mut excluded = Vec::new();

        for endpoint in &catalog.endpoints {
            if endpoint.provider_id == "apple" {
                excluded.push(Excluded {
                    provider: endpoint.provider_id.clone(),
                    model: Some(endpoint.model.id.clone()),
                    reason: "on-device is the last resort, not a scored endpoint".to_owned(),
                });
                continue;
            }
            match self.candidate(mode, requirements, request, live, pin, endpoint, rehearsing) {
                Ok(candidate) => candidates.push(candidate),
                Err(reason) => excluded.push(Excluded {
                    provider: endpoint.provider_id.clone(),
                    model: Some(endpoint.model.id.clone()),
                    reason,
                }),
            }
        }

        // A search-tuned variant is a retrieval model. When the user content
        // asks for arithmetic or a careful comparison, remove it from the set
        // if anything general-purpose is available; if it is the only model,
        // it still answers (with `why=numeric-heuristic,fallback`).
        if self.policy.numeric_heuristic && request.normalized.numeric {
            let has_alternative = candidates
                .iter()
                .any(|candidate| candidate.role != Some(Role::Search));
            if has_alternative {
                let mut kept = Vec::with_capacity(candidates.len());
                for candidate in candidates.drain(..) {
                    if candidate.role == Some(Role::Search) {
                        excluded.push(Excluded {
                            provider: candidate.provider_id,
                            model: Some(candidate.model_id),
                            reason: "numeric heuristic excludes search-tuned model".to_owned(),
                        });
                    } else {
                        kept.push(candidate);
                    }
                }
                candidates = kept;
            }
        }

        // `free` means unbounded, not merely zero-priced. The metered
        // demotion is part of `compare_candidates`, the same metered key the
        // preview reads, so the reported rank cannot demote a candidate the
        // live order would choose. The metered endpoints remain in the list for
        // visibility; `select` labels the fallback when one is actually chosen.
        candidates.sort_by(|left, right| compare_candidates(mode, left, right));
        Attempt {
            candidates,
            excluded,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn candidate(
        &self,
        mode: &Mode,
        requirements: Requirements,
        request: &RouteRequest,
        live: &dyn AdmissionState,
        pin: Option<&(String, String)>,
        endpoint: &Endpoint,
        rehearsing: bool,
    ) -> Result<Candidate, String> {
        if crate::catalog::is_meta_router(&endpoint.provider_id, &endpoint.model.id) {
            return Err("meta-router is not a model".to_owned());
        }
        if mode.excludes_metered() && endpoint.metered {
            if self.is_free_metered_allowed(&endpoint.provider_id, &endpoint.model.id) {
                tracing::debug!(
                    provider = %endpoint.provider_id,
                    model = %endpoint.model.id,
                    "admitting metered model in free mode via router.free_metered_allow"
                );
            } else if let Some(exhaustion) = live.quota_exhaustion(&endpoint.provider_id) {
                // Surface the real blocker: the quota is exhausted, so free mode
                // cannot use this metered provider and retrying would be pointless.
                return Err(exhaustion.reason());
            } else {
                return Err(format!(
                    "metered/quota-limited provider excluded from free mode (not in router.free_metered_allow): {}/{}",
                    endpoint.provider_id, endpoint.model.id
                ));
            }
        }
        let proven = match &endpoint.admission {
            crate::catalog::AdmissionStatus::Passed => true,
            crate::catalog::AdmissionStatus::Unproven(_) => false,
            crate::catalog::AdmissionStatus::Pending => false,
            crate::catalog::AdmissionStatus::Failed(detail) => {
                return Err(format!("admission failed: {detail}"));
            }
        };
        let model = &endpoint.model;
        if !model.text_output {
            return Err("output modality is not text".to_owned());
        }
        if requirements.tools && !model.capabilities.tools {
            return Err("missing required capability: tool calling".to_owned());
        }
        if requirements.vision && !model.capabilities.vision {
            return Err("missing required capability: image input".to_owned());
        }
        if requirements.json_schema && !model.capabilities.json_schema {
            return Err("missing required capability: json_schema".to_owned());
        }

        let input_tokens =
            calibrated_input(request.estimate.input_tokens, live, &endpoint.provider_id);
        let max_tokens = clamp_max_tokens(request.estimate.max_tokens, endpoint);
        let required_context = input_tokens.saturating_add(max_tokens);
        let context = model.context_length.ok_or_else(|| {
            format!("context length unknown, required at least {required_context}")
        })?;
        if context < required_context {
            return Err(format!(
                "context {context} < required {required_context} (estimated input + max_tokens)"
            ));
        }
        if let Some(minimum) = requirements.min_context {
            if context < minimum {
                return Err(format!("context {context} < class minimum {minimum}"));
            }
        }

        let (price, worst_case, expected_cost) = match endpoint.price {
            Some(resolved) => {
                if !mode.max_price.allows(resolved.pricing) {
                    return Err(format!(
                        "price ${:.4}/Mtok input, ${:.4}/Mtok output exceeds mode `{}` \
                         ceiling ${:.4}/${:.4}",
                        resolved.pricing.input_per_mtok(),
                        resolved.pricing.output_per_mtok(),
                        mode.id,
                        mode.max_price.input,
                        mode.max_price.output
                    ));
                }
                let worst = input_tokens as f64 * resolved.pricing.prompt
                    + max_tokens as f64 * resolved.pricing.completion;
                if let Some(max_cost) = mode.max_request_cost {
                    if worst > max_cost + f64::EPSILON {
                        return Err(format!(
                            "worst-case request cost ${worst:.6} exceeds mode `{}` \
                             max_request_cost ${max_cost:.6}",
                            mode.id
                        ));
                    }
                }
                let expected = input_tokens as f64 * resolved.pricing.prompt
                    + max_tokens.min(EXPECTED_OUTPUT_TOKENS) as f64 * resolved.pricing.completion;
                (Some(resolved), worst, expected)
            }
            None => {
                if mode.max_request_cost.is_some() {
                    return Err(format!(
                        "price unknown; mode `{}` has a finite max_request_cost",
                        mode.id
                    ));
                }
                (None, f64::INFINITY, 0.0)
            }
        };

        let evaluated = self
            .quality
            .evaluate_with_context(&model.id, model.context_length);
        let quality = evaluated.score;
        let family = evaluated.family.clone();
        let role = evaluated.role;
        if family.is_none() && !rehearsing {
            self.warn_unknown_family(&endpoint.provider_id, &model.id, None);
        }
        if evaluated.known {
            if quality + f64::EPSILON < mode.min_quality {
                return Err(format!(
                    "quality {:.2} below mode `{}` floor {:.2}",
                    quality, mode.id, mode.min_quality
                ));
            }
        } else if mode.unknown_quality == UnknownQuality::Strict {
            return Err(format!(
                "quality unknown and mode `{}` has unknown_quality = strict",
                mode.id
            ));
        }

        if let Some(reason) =
            live.exclusion(&endpoint.provider_id, &model.id, Some(mode), worst_case)
        {
            return Err(reason);
        }

        let reliability = live.reliability(&endpoint.provider_id, &model.id);
        let latency = live.latency_score(&endpoint.provider_id, &model.id);
        let headroom = live.headroom(&endpoint.provider_id);
        let scarcity = live.scarcity(&endpoint.provider_id);
        let affinity = match pin {
            Some((provider, pinned_model))
                if provider == &endpoint.provider_id && pinned_model == &model.id =>
            {
                1.0
            }
            _ => 0.0,
        };
        let cost_score = match mode.max_request_cost {
            Some(max) if max > 0.0 => 1.0 - (expected_cost / max).min(1.0),
            _ => 1.0,
        };
        let class = request.class().unwrap_or(Class::Auto);
        let health = health_score(class, reliability, latency, headroom);
        // An unproven endpoint and an unknown quality both carry a confidence
        // penalty. Known quality has no penalty; unknown quality is never
        // silently treated as average.
        let confidence = if proven { 1.0 } else { 0.85 };
        let quality_confidence = if evaluated.known {
            1.0
        } else {
            UNKNOWN_QUALITY_CONFIDENCE
        };
        let effective_quality = quality * quality_confidence;
        let reasoning_penalty = reasoning_penalty(class, &model.id);
        let raw_score = objective_score(
            mode.objective,
            class,
            effective_quality,
            cost_score,
            health,
            affinity,
        );
        let (reliability_weight, latency_weight, headroom_weight) = health_weights(class);
        let (primary_weight, health_weight, affinity_weight) = objective_weights(class);
        let numeric = self.policy.numeric_heuristic && request.normalized.numeric;
        let numeric_ready = role != Some(Role::Search)
            && (role == Some(Role::Reasoning) || quality + f64::EPSILON >= 0.90);
        let hard_request = numeric && numeric_ready;
        let mut scarcity_factor = if self.policy.scarcity {
            scarcity_penalty(scarcity, self.policy.scarcity_weight)
        } else {
            1.0
        };
        // The escape hatch: a genuinely hard request may still spend the good
        // quota even when the pool is nearly empty. The decision says so.
        if hard_request {
            scarcity_factor = scarcity_factor.max(HARD_REQUEST_SCARCITY_FLOOR);
        }
        let numeric_factor = if numeric && !numeric_ready { 0.85 } else { 1.0 };
        let role_factor = match role {
            Some(Role::Search) if numeric => 0.50,
            Some(Role::Search) => 0.92,
            _ => 1.0,
        };
        let score = raw_score
            * confidence
            * reasoning_penalty
            * scarcity_factor
            * numeric_factor
            * role_factor;
        let breakdown = ScoreBreakdown {
            quality,
            quality_base: evaluated.base,
            quality_recency: evaluated.recency,
            role: role.map(|role| role.as_str().to_owned()),
            quality_evidence: Some(evaluated.evidence.as_str().to_owned()),
            quality_known: evaluated.known,
            quality_confidence,
            cost_score,
            reliability,
            latency,
            headroom,
            scarcity,
            affinity,
            confidence,
            reasoning_penalty,
            scarcity_factor,
            role_factor,
            numeric_factor,
            score,
            weights: ScoreWeights {
                primary: primary_weight,
                health: health_weight,
                affinity: affinity_weight,
                reliability: reliability_weight,
                latency: latency_weight,
                headroom: headroom_weight,
                scarcity: if self.policy.scarcity {
                    self.policy.scarcity_weight
                } else {
                    0.0
                },
            },
        };

        Ok(Candidate {
            provider_id: endpoint.provider_id.clone(),
            model_id: model.id.clone(),
            price,
            worst_case,
            expected_cost,
            max_tokens,
            quality,
            quality_known: evaluated.known,
            family,
            role,
            metered: endpoint.metered,
            numeric_ready,
            hard_request,
            headroom,
            affinity,
            cost_score,
            score,
            breakdown,
            proven,
            switches: self.switch_count(&endpoint.provider_id, &model.id),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn select(
        &self,
        mode: &Mode,
        mode_from: Option<String>,
        degraded: Vec<String>,
        attempt: Attempt,
        request: &RouteRequest,
        pin: Option<(String, String)>,
        live: &dyn AdmissionState,
    ) -> (Decision, Vec<RouteArm>) {
        let mut candidates = attempt.candidates;
        // A session pin outranks scoring. Eligibility already proved it fits;
        // if it is not in the set it was broken by failure or a breaker.
        if let Some(pin) = &pin {
            if let Some(index) = candidates
                .iter()
                .position(|candidate| candidate.provider_id == pin.0 && candidate.model_id == pin.1)
            {
                let pinned = candidates.remove(index);
                candidates.insert(0, pinned);
            }
        }

        let numeric_heuristic = self.policy.numeric_heuristic && request.normalized.numeric;
        let reasoning_capable = candidates.iter().any(|candidate| candidate.numeric_ready);
        let no_reasoning_capable = numeric_heuristic && !reasoning_capable;
        let chosen = candidates.remove(0);
        let runner_up = candidates.first().cloned();
        let pinned_now = pin
            .as_ref()
            .is_some_and(|pin| pin.0 == chosen.provider_id && pin.1 == chosen.model_id);

        if !pinned_now {
            self.note_switch(&chosen.provider_id, &chosen.model_id);
        }

        let class = request.class().unwrap_or(Class::Auto);
        let mut why = why_terms(
            mode,
            class,
            &chosen,
            runner_up.as_ref(),
            pinned_now,
            numeric_heuristic,
            no_reasoning_capable,
        );
        if why.is_empty() {
            why.push(objective_term(mode.objective).to_owned());
        }
        // A metered choice in `free` mode means the model was explicitly
        // admitted by router.free_metered_allow (non-allowlisted metered
        // models are excluded at eligibility). Make that visible in both the
        // decision terms and the warning header.
        let metered_allowlisted = mode.excludes_metered() && chosen.metered;
        if metered_allowlisted {
            why.push("metered-allowlisted".to_owned());
        }
        let mut warnings = Vec::new();
        if metered_allowlisted {
            warnings.push("metered-allowlisted");
        }
        if no_reasoning_capable {
            warnings.push("arithmetic-request-served-by-non-reasoning-model");
        }
        let warning = (!warnings.is_empty()).then(|| warnings.join(","));

        let hedge = if pinned_now {
            // A pinned agent loop keeps its endpoint even when it is slow;
            // racing would silently change the model mid-loop.
            None
        } else {
            self.hedge_plan(mode, request, &chosen, runner_up.as_ref(), live)
        };

        let id = self.next_decision_id.fetch_add(1, Ordering::SeqCst);
        let decision = Decision {
            id,
            provider_id: chosen.provider_id,
            model_id: chosen.model_id,
            score: chosen.score,
            mode: Some(mode.id.clone()),
            mode_from,
            why,
            degraded,
            warning,
            price: chosen.price,
            worst_case: chosen.worst_case,
            expected_cost: chosen.expected_cost,
            max_tokens: chosen.max_tokens,
            quality: chosen.quality,
            family: chosen.family.clone(),
            breakdown: chosen.breakdown,
            hedge,
            session: request.normalized.session_key.clone(),
            compression: None,
        };
        self.record_decision(&decision);
        let fallbacks = candidates.iter().map(arm_from_candidate).collect();
        (decision, fallbacks)
    }

    /// Turn a planned alternative into a fresh, recorded decision. The id is
    /// new because a failover is a new dispatch, not an update of the first.
    pub fn next_attempt(&self, base: &Decision, arm: &RouteArm) -> Decision {
        let mut why = base.why.clone();
        why.push("failover".to_owned());
        self.note_switch(&arm.provider_id, &arm.model_id);
        let decision = Decision {
            id: self.next_decision_id.fetch_add(1, Ordering::SeqCst),
            provider_id: arm.provider_id.clone(),
            model_id: arm.model_id.clone(),
            score: arm.score,
            mode: base.mode.clone(),
            mode_from: base.mode_from.clone(),
            why,
            degraded: base.degraded.clone(),
            warning: base.warning.clone(),
            price: arm.price,
            worst_case: arm.worst_case,
            expected_cost: arm.expected_cost,
            max_tokens: arm.max_tokens,
            quality: arm.quality,
            family: arm.family.clone(),
            breakdown: arm.breakdown.clone(),
            hedge: None,
            session: base.session.clone(),
            compression: base.compression.clone(),
        };
        self.record_decision(&decision);
        decision
    }

    fn hedge_plan(
        &self,
        mode: &Mode,
        request: &RouteRequest,
        chosen: &Candidate,
        runner_up: Option<&Candidate>,
        live: &dyn AdmissionState,
    ) -> Option<HedgeArm> {
        // Hedging is a pre-first-token tool. A non-streaming response settles
        // when its complete body arrives, so there is nothing to race.
        if !request.normalized.stream {
            return None;
        }
        let runner = runner_up?;
        if runner.score + SCORE_EPSILON < chosen.score * HEDGE_CLOSENESS {
            return None;
        }
        // A hedge is spending too. `free` must not race a metered pool
        // alongside an unmetered primary; it would drain the allowance for a
        // duplicate answer.
        if mode.prefers_unmetered() && !chosen.metered && runner.metered {
            return None;
        }
        if chosen.headroom <= HEDGE_MIN_HEADROOM || runner.headroom <= HEDGE_MIN_HEADROOM {
            return None;
        }
        let both_free = chosen.price.is_some_and(|price| price.pricing.is_zero())
            && runner.price.is_some_and(|price| price.pricing.is_zero());
        let budget_ok = live
            .budget_remaining_for(mode)
            .is_some_and(|remaining| runner.worst_case <= remaining * HEDGE_BUDGET_SHARE);
        if !both_free && !budget_ok {
            return None;
        }
        Some(HedgeArm {
            provider_id: runner.provider_id.clone(),
            model_id: runner.model_id.clone(),
            score: runner.score,
            price: runner.price,
            worst_case: runner.worst_case,
            expected_cost: runner.expected_cost,
            max_tokens: runner.max_tokens,
            quality: runner.quality,
            family: runner.family.clone(),
            breakdown: runner.breakdown.clone(),
        })
    }

    fn on_device(
        &self,
        mode: &Mode,
        request: &RouteRequest,
        catalog: &Catalog,
        live: &dyn AdmissionState,
        degraded: &[String],
    ) -> Option<Decision> {
        if request.normalized.vision
            || request.normalized.tool_history
            || request.normalized.tools
            || request.normalized.json_schema
        {
            return None;
        }
        let max_tokens = request.estimate.max_tokens.min(ON_DEVICE_CONTEXT);
        let input = request.estimate.input_tokens;
        if input.saturating_add(max_tokens) > ON_DEVICE_CONTEXT {
            return None;
        }
        let endpoint = catalog.endpoints.iter().find(|endpoint| {
            endpoint.provider_id == "apple"
                && endpoint.model.text_output
                && endpoint
                    .model
                    .context_length
                    .is_some_and(|context| context >= input.saturating_add(max_tokens))
        })?;
        if live
            .exclusion(&endpoint.provider_id, &endpoint.model.id, Some(mode), 0.0)
            .is_some()
        {
            return None;
        }
        let id = self.next_decision_id.fetch_add(1, Ordering::SeqCst);
        let mut steps = degraded.to_vec();
        steps.push("on-device".to_owned());
        let evaluated = self
            .quality
            .evaluate_with_context(&endpoint.model.id, endpoint.model.context_length);
        Some(Decision {
            id,
            provider_id: endpoint.provider_id.clone(),
            model_id: endpoint.model.id.clone(),
            score: 0.0,
            mode: Some(mode.id.clone()),
            mode_from: None,
            why: vec!["on-device".to_owned()],
            degraded: steps,
            warning: None,
            price: endpoint.price,
            worst_case: 0.0,
            expected_cost: 0.0,
            max_tokens,
            quality: evaluated.score,
            family: evaluated.family,
            breakdown: ScoreBreakdown {
                quality: evaluated.score,
                quality_base: evaluated.base,
                quality_recency: evaluated.recency,
                role: evaluated.role.map(|role| role.as_str().to_owned()),
                quality_evidence: Some(evaluated.evidence.as_str().to_owned()),
                quality_known: evaluated.known,
                quality_confidence: if evaluated.known {
                    1.0
                } else {
                    UNKNOWN_QUALITY_CONFIDENCE
                },
                ..ScoreBreakdown::default()
            },
            hedge: None,
            session: request.normalized.session_key.clone(),
            compression: None,
        })
    }

    fn cheaper_modes(&self, mode: &Mode) -> Vec<Mode> {
        let mut cheaper = self
            .modes
            .iter()
            .filter(|candidate| candidate.id != mode.id)
            .filter(|candidate| cheaper_than(candidate, mode))
            .cloned()
            .collect::<Vec<_>>();
        cheaper.sort_by(|left, right| {
            cost_rank(left)
                .total_cmp(&cost_rank(right))
                .then(left.id.cmp(&right.id))
        });
        cheaper
    }

    // ---- stickiness and routing memory ---------------------------------

    fn pinned_endpoint(&self, session: Option<&str>) -> Option<(String, String)> {
        if self.sticky_ttl_ms <= 0 {
            return None;
        }
        let key = session?;
        let now = self.clock.now_ms();
        self.sticky.lock().expect("sticky lock").get(key, now)
    }

    /// Refresh the pin after a successful response.
    pub fn confirm_success(&self, session: Option<&str>, provider: &str, model: &str) {
        if self.sticky_ttl_ms <= 0 {
            return;
        }
        let Some(key) = session else {
            return;
        };
        let expires_at = self.clock.now_ms() + self.sticky_ttl_ms;
        self.sticky.lock().expect("sticky lock").insert(
            key.to_owned(),
            provider.to_owned(),
            model.to_owned(),
            expires_at,
        );
    }

    /// A pre-first-token failure breaks the pin; the next request may route
    /// elsewhere.
    pub fn break_pin(&self, session: Option<&str>) {
        if let Some(key) = session {
            self.sticky.lock().expect("sticky lock").remove(key);
        }
    }

    /// The number of live session pins. Exposed so tests can prove a dry run
    /// reads no stickiness into existence.
    pub fn sticky_count(&self) -> usize {
        self.sticky.lock().expect("sticky lock").entries.len()
    }

    fn note_switch(&self, provider: &str, model: &str) {
        let now = self.clock.now_ms();
        let mut switches = self.switches.lock().expect("switches lock");
        let entry = switches
            .entry((provider.to_owned(), model.to_owned()))
            .or_default();
        entry.push_back(now);
        while entry.front().is_some_and(|at| now - at > SWITCH_WINDOW_MS) {
            entry.pop_front();
        }
        while entry.len() > 100 {
            entry.pop_front();
        }
    }

    fn switch_count(&self, provider: &str, model: &str) -> u32 {
        let now = self.clock.now_ms();
        self.switches
            .lock()
            .expect("switches lock")
            .get(&(provider.to_owned(), model.to_owned()))
            .map(|entry| {
                entry
                    .iter()
                    .filter(|at| now - **at <= SWITCH_WINDOW_MS)
                    .count() as u32
            })
            .unwrap_or(0)
    }

    // ---- decision log --------------------------------------------------

    fn record_decision(&self, decision: &Decision) {
        let record = DecisionRecord {
            id: decision.id,
            at: self.clock.now_ms(),
            session: decision.session.clone(),
            provider_id: decision.provider_id.clone(),
            model_id: decision.model_id.clone(),
            mode: decision.mode.clone(),
            mode_from: decision.mode_from.clone(),
            score: decision.score,
            why: decision.why.clone(),
            degraded: decision.degraded.clone(),
            warning: decision.warning.clone(),
            breakdown: decision.breakdown.clone(),
            hedge: decision
                .hedge
                .as_ref()
                .map(|arm| format!("{}/{}", arm.provider_id, arm.model_id)),
            compression: decision
                .compression
                .as_ref()
                .map(CompressionReport::log_value),
        };
        let mut log = self.decisions.lock().expect("decisions lock");
        log.push_back(record);
        while log.len() > DECISION_LOG_CAPACITY {
            log.pop_front();
        }
    }

    /// Add `hedge-win` to both the decision header and the decision log, so
    /// the two never disagree.
    pub fn mark_hedge_win(&self, decision: &mut Decision) {
        if !decision.why.iter().any(|term| term == "hedge-win") {
            decision.why.push("hedge-win".to_owned());
        }
        let mut log = self.decisions.lock().expect("decisions lock");
        if let Some(record) = log.iter_mut().find(|record| record.id == decision.id) {
            record.provider_id = decision.provider_id.clone();
            record.model_id = decision.model_id.clone();
            record.score = decision.score;
            record.why = decision.why.clone();
            record.breakdown = decision.breakdown.clone();
        }
    }

    /// Attach the compression outcome to a decision and its log record, so the
    /// response header and `/_system/decisions` never disagree.
    pub fn mark_compression(
        &self,
        decision: &mut Decision,
        compression: Option<CompressionReport>,
    ) {
        decision.compression = compression;
        let Some(compression) = &decision.compression else {
            return;
        };
        let mut log = self.decisions.lock().expect("decisions lock");
        if let Some(record) = log.iter_mut().find(|record| record.id == decision.id) {
            record.compression = Some(compression.log_value());
        }
    }

    /// Append a degradation term to a decision and its log record, so the
    /// response header and `/_system/decisions` never disagree. Idempotent.
    pub fn mark_degraded(&self, decision: &mut Decision, term: &str) {
        if !decision.degraded.iter().any(|step| step == term) {
            decision.degraded.push(term.to_owned());
        }
        let mut log = self.decisions.lock().expect("decisions lock");
        if let Some(record) = log.iter_mut().find(|record| record.id == decision.id) {
            record.degraded = decision.degraded.clone();
        }
    }

    pub fn decisions(&self, limit: usize) -> Vec<DecisionRecord> {
        let log = self.decisions.lock().expect("decisions lock");
        log.iter().rev().take(limit).cloned().collect::<Vec<_>>()
    }

    pub fn warned_family_count(&self) -> usize {
        self.warned.lock().expect("warned lock").len()
    }

    /// Warn once per unknown family; a foreign catalog must not spam the log.
    pub fn warn_unknown_family(&self, provider_id: &str, model_id: &str, family: Option<&str>) {
        if family.is_some() || crate::catalog::is_meta_router(provider_id, model_id) {
            return;
        }
        let model = model_id.rsplit('/').next().unwrap_or(model_id);
        let model = model.split(':').next().unwrap_or(model);
        let key = model
            .split(['-', '_', '.'])
            .next()
            .unwrap_or(model)
            .to_ascii_lowercase();
        let mut warned = self.warned.lock().expect("warned lock");
        if warned.insert(key.clone()) {
            warn!(
                model = %model_id,
                family = %key,
                "unknown model family; deriving quality from catalog metadata"
            );
        }
    }
}

fn merge_requirements(class: Requirements, normalized: &Normalized) -> Requirements {
    Requirements {
        tools: class.tools || normalized.tools,
        vision: class.vision || normalized.vision,
        json_schema: class.json_schema || normalized.json_schema,
        min_context: class.min_context,
    }
}

/// Health weights by class. `long` drops latency entirely: a big-context
/// request is not latency-sensitive, and TTFT is dominated by prefill anyway.
fn health_weights(class: Class) -> (f64, f64, f64) {
    match class {
        Class::Fast => (0.35, 0.50, 0.15),
        Class::Smart => (0.45, 0.15, 0.40),
        Class::Long => (0.55, 0.0, 0.45),
        Class::Vision | Class::Auto => (0.40, 0.30, 0.30),
    }
}

fn health_score(class: Class, reliability: f64, latency: f64, headroom: f64) -> f64 {
    let (reliability_weight, latency_weight, headroom_weight) = health_weights(class);
    reliability_weight * reliability + latency_weight * latency + headroom_weight * headroom
}

/// Objective weights by class. The class is a bias, never a filter: the same
/// candidates remain eligible and a lone reasoning model still answers a
/// `-fast` request.
fn objective_weights(class: Class) -> (f64, f64, f64) {
    match class {
        Class::Fast => (0.38, 0.52, 0.10),
        Class::Smart => (0.70, 0.20, 0.10),
        Class::Long | Class::Vision | Class::Auto => (0.55, 0.35, 0.10),
    }
}

/// Within `cost`, a near-identical price is not a reason to prefer the weaker
/// model: cost_score is multiplied by a small quality factor (0.85..1.0). This
/// is what makes two same-priced variants earn different scores instead of
/// collapsing to a constant.
const COST_QUALITY_TIEBREAK: f64 = 0.85;

fn objective_score(
    objective: Objective,
    class: Class,
    quality: f64,
    cost_score: f64,
    health: f64,
    affinity: f64,
) -> f64 {
    let (primary_weight, health_weight, affinity_weight) = objective_weights(class);
    let primary = primary_score(objective, quality, cost_score);
    primary_weight * primary + health_weight * health + affinity_weight * affinity
}

/// The objective's primary term before the class weights. Kept separate so the
/// preview can report the exact number the score was built from.
fn primary_score(objective: Objective, quality: f64, cost_score: f64) -> f64 {
    match objective {
        Objective::Quality => quality,
        Objective::Cost => {
            cost_score * (COST_QUALITY_TIEBREAK + (1.0 - COST_QUALITY_TIEBREAK) * quality)
        }
        Objective::Value => (quality * cost_score).max(0.0).sqrt(),
    }
}

fn route_candidate(
    rank: usize,
    candidate: &Candidate,
    mode: &Mode,
    class: Class,
    metered_marker: Option<&str>,
    effective_score: f64,
) -> RouteCandidate {
    let terms = route_terms(mode, class, candidate);
    let mut why = terms.phrases();
    // `free` demotes metered candidates below unmetered ones; the table must
    // show why an otherwise higher-scoring row is not the choice, label the
    // fallback when no unmetered candidate exists, and keep the raw number
    // inspectable when the printed score is the demoted one.
    if candidate.metered {
        why.push("metered".to_owned());
        if let Some(marker) = metered_marker {
            if (candidate.score - effective_score).abs() > SCORE_EPSILON {
                why.push(format!(
                    "{marker} (raw {:.3}, effective {:.3})",
                    candidate.score, effective_score
                ));
            } else {
                why.push(marker.to_owned());
            }
        }
    }
    RouteCandidate {
        rank,
        provider: candidate.provider_id.clone(),
        model: candidate.model_id.clone(),
        score: candidate.score,
        effective_score,
        why,
        terms,
    }
}

/// The value printed in `SCORE`. Outside `free` it is the raw objective score.
/// In `free`, unmetered rows keep their score; metered rows are projected into
/// the band ending `METERED_DISPLAY_HEADROOM` below the lowest unmetered score,
/// proportionally to their raw score so their internal order is preserved.
/// With no unmetered row the metered fallback keeps its raw score, so rank 1
/// still matches the live decision. This is presentation only: the order was
/// already computed and is unchanged.
fn display_scores(mode: &Mode, ordered: &[Candidate]) -> Vec<f64> {
    let mut scores = ordered
        .iter()
        .map(|candidate| candidate.score)
        .collect::<Vec<_>>();
    if !mode.prefers_unmetered() {
        return scores;
    }
    let Some(lowest_unmetered) = ordered
        .iter()
        .rev()
        .find(|candidate| !candidate.metered)
        .map(|candidate| candidate.score)
    else {
        return scores;
    };
    // A negative cap can only come from a malformed catalog (a negative
    // price under a cost objective). Keep the column non-increasing by
    // pinning every demoted row to the cap rather than inventing a positive
    // projection above it.
    if lowest_unmetered <= 0.0 {
        for (index, candidate) in ordered.iter().enumerate() {
            if candidate.metered {
                scores[index] = lowest_unmetered;
            }
        }
        return scores;
    }
    let highest_metered = ordered
        .iter()
        .filter(|candidate| candidate.metered)
        .map(|candidate| candidate.score)
        .fold(0.0, f64::max);
    if highest_metered <= 0.0 {
        for (index, candidate) in ordered.iter().enumerate() {
            if candidate.metered {
                scores[index] = lowest_unmetered * METERED_DISPLAY_HEADROOM;
            }
        }
        return scores;
    }
    let scale = lowest_unmetered * METERED_DISPLAY_HEADROOM / highest_metered;
    for (index, candidate) in ordered.iter().enumerate() {
        if candidate.metered {
            scores[index] = (candidate.score * scale).max(0.0);
        }
    }
    scores
}

fn route_terms(mode: &Mode, class: Class, candidate: &Candidate) -> RouteTerms {
    let quality = candidate.quality * candidate.breakdown.quality_confidence;
    RouteTerms {
        objective: objective_term(mode.objective).to_owned(),
        primary: primary_score(mode.objective, quality, candidate.cost_score),
        quality,
        cost: candidate.cost_score,
        health: health_score(
            class,
            candidate.breakdown.reliability,
            candidate.breakdown.latency,
            candidate.breakdown.headroom,
        ),
        reliability: candidate.breakdown.reliability,
        latency: candidate.breakdown.latency,
        headroom: candidate.breakdown.headroom,
        scarcity: candidate.breakdown.scarcity,
        scarcity_factor: candidate.breakdown.scarcity_factor,
        affinity: candidate.breakdown.affinity,
        confidence: candidate.breakdown.confidence,
        reasoning_penalty: candidate.breakdown.reasoning_penalty,
        numeric_factor: candidate.breakdown.numeric_factor,
        role_factor: candidate.breakdown.role_factor,
        proven: candidate.proven,
        demoted: mode.prefers_unmetered() && candidate.metered,
        weights: candidate.breakdown.weights.clone(),
    }
}

fn reasoning_penalty(class: Class, model_id: &str) -> f64 {
    if class == Class::Fast && is_reasoning_model(model_id) {
        // Reasoning families spend the budget thinking, which is precisely the
        // budget a `-fast` request is trying to protect.
        0.82
    } else {
        1.0
    }
}

fn is_reasoning_model(model_id: &str) -> bool {
    crate::quality::is_reasoning_id(model_id)
}

fn calibrated_input(base: u64, live: &dyn AdmissionState, provider: &str) -> u64 {
    let ratio = live.calibration(provider).clamp(0.5, 3.0);
    (base as f64 * ratio).ceil() as u64
}

fn clamp_max_tokens(requested: u64, endpoint: &Endpoint) -> u64 {
    let ceiling = endpoint.model.max_output_tokens.unwrap_or(u64::MAX);
    requested.min(ceiling).max(1)
}

fn costs(
    endpoint: &Endpoint,
    request: &RouteRequest,
    max_tokens: u64,
    live: &dyn AdmissionState,
    provider: &str,
) -> (f64, f64) {
    let input = calibrated_input(request.estimate.input_tokens, live, provider);
    match endpoint.price {
        Some(price) => (
            input as f64 * price.pricing.prompt + max_tokens as f64 * price.pricing.completion,
            input as f64 * price.pricing.prompt
                + max_tokens.min(EXPECTED_OUTPUT_TOKENS) as f64 * price.pricing.completion,
        ),
        None => (f64::INFINITY, 0.0),
    }
}

/// A candidate as a dispatchable arm, for the hedge and the failover tail.
fn arm_from_candidate(candidate: &Candidate) -> RouteArm {
    RouteArm {
        provider_id: candidate.provider_id.clone(),
        model_id: candidate.model_id.clone(),
        score: candidate.score,
        price: candidate.price,
        worst_case: candidate.worst_case,
        expected_cost: candidate.expected_cost,
        max_tokens: candidate.max_tokens,
        quality: candidate.quality,
        family: candidate.family.clone(),
        breakdown: candidate.breakdown.clone(),
    }
}

fn compare_candidates(mode: &Mode, left: &Candidate, right: &Candidate) -> std::cmp::Ordering {
    // In `free`, a metered candidate loses to every unmetered one regardless
    // of the raw score gap. This is the first key both selection and
    // `/_system/route` read; it is not a separate pre-sort.
    compare_metered(mode, left, right).then_with(|| compare_selection_order(left, right))
}

fn compare_metered(mode: &Mode, left: &Candidate, right: &Candidate) -> std::cmp::Ordering {
    if mode.prefers_unmetered() {
        left.metered.cmp(&right.metered)
    } else {
        std::cmp::Ordering::Equal
    }
}

fn compare_selection_order(left: &Candidate, right: &Candidate) -> std::cmp::Ordering {
    // Proven models always outrank unproven ones, however the policy scores.
    let provenance = right.proven.cmp(&left.proven);
    if provenance != std::cmp::Ordering::Equal {
        return provenance;
    }
    let score = if (left.score - right.score).abs() <= SCORE_EPSILON {
        std::cmp::Ordering::Equal
    } else {
        right.score.total_cmp(&left.score)
    };
    score
        // At equal scores, proven quality outranks unknown quality.
        .then(right.quality_known.cmp(&left.quality_known))
        .then(left.expected_cost.total_cmp(&right.expected_cost))
        .then(right.headroom.total_cmp(&left.headroom))
        .then(left.switches.cmp(&right.switches))
        .then(left.provider_id.cmp(&right.provider_id))
        .then(left.model_id.cmp(&right.model_id))
}

/// Preview order: the same metered key `compare_candidates` applies, then
/// descending by the score the router reports, with the deterministic
/// tie-breaks. Provenance is deliberately not a preview key (M19b): `rank` is
/// the effective order position, so a metered demotion is the only key before
/// score. Selection still uses `compare_candidates`.
fn compare_preview_candidates(
    mode: &Mode,
    left: &Candidate,
    right: &Candidate,
) -> std::cmp::Ordering {
    compare_metered(mode, left, right).then_with(|| compare_preview_order(left, right))
}

fn compare_preview_order(left: &Candidate, right: &Candidate) -> std::cmp::Ordering {
    let score = if (left.score - right.score).abs() <= SCORE_EPSILON {
        std::cmp::Ordering::Equal
    } else {
        right.score.total_cmp(&left.score)
    };
    score
        .then(left.expected_cost.total_cmp(&right.expected_cost))
        .then(right.headroom.total_cmp(&left.headroom))
        .then(left.switches.cmp(&right.switches))
        .then(left.provider_id.cmp(&right.provider_id))
        .then(left.model_id.cmp(&right.model_id))
}

fn objective_term(objective: Objective) -> &'static str {
    match objective {
        Objective::Quality => "quality",
        Objective::Cost => "cost",
        Objective::Value => "value",
    }
}

fn why_terms(
    mode: &Mode,
    class: Class,
    chosen: &Candidate,
    runner_up: Option<&Candidate>,
    pinned: bool,
    numeric_heuristic: bool,
    no_reasoning_capable: bool,
) -> Vec<String> {
    let mut terms = Vec::new();
    terms.push(objective_term(mode.objective).to_owned());
    if class != Class::Auto {
        terms.push(format!("class-{}", class.as_str()));
    }
    if numeric_heuristic {
        terms.push("numeric-heuristic".to_owned());
        if no_reasoning_capable {
            terms.push("no-reasoning-capable".to_owned());
        }
        if !chosen.numeric_ready {
            terms.push("fallback".to_owned());
        }
    }

    if pinned || chosen.affinity > 0.0 {
        terms.push("affinity".to_owned());
    }
    if !chosen.proven {
        terms.push("unproven".to_owned());
    }
    if chosen.headroom < 1.0 - SCORE_EPSILON {
        terms.push("headroom".to_owned());
    }
    if chosen.breakdown.scarcity < 1.0 - SCORE_EPSILON
        || runner_up.is_some_and(|runner| runner.breakdown.scarcity < 1.0 - SCORE_EPSILON)
    {
        terms.push("scarcity".to_owned());
        if chosen.hard_request {
            terms.push("scarcity-escape".to_owned());
        }
    }
    if let Some(runner) = runner_up {
        if (chosen.quality - runner.quality).abs() > SCORE_EPSILON {
            terms.push("quality".to_owned());
        }
        if matches!(mode.objective, Objective::Cost | Objective::Value)
            && (chosen.cost_score - runner.cost_score).abs() > SCORE_EPSILON
        {
            terms.push("cost".to_owned());
        }
    }

    let mut deduped = Vec::new();
    for term in terms {
        if !deduped.contains(&term) {
            deduped.push(term);
        }
    }
    deduped
}

fn budget_is_exhausted(mode: &Mode, live: &dyn AdmissionState) -> bool {
    live.budget_remaining_for(mode)
        .is_some_and(|remaining| remaining <= f64::EPSILON)
}

fn budget_tripped(mode: &Mode, attempt: &Attempt, live: &dyn AdmissionState) -> bool {
    if live
        .budget_remaining_for(mode)
        .is_some_and(|remaining| remaining <= f64::EPSILON)
    {
        return true;
    }
    attempt
        .excluded
        .iter()
        .any(|entry| entry.reason.contains("budget exhausted"))
}

fn cost_rank(mode: &Mode) -> f64 {
    mode.max_request_cost.unwrap_or(f64::INFINITY)
}

fn cheaper_than(candidate: &Mode, mode: &Mode) -> bool {
    let candidate_ceiling = candidate.max_price.input + candidate.max_price.output;
    let mode_ceiling = mode.max_price.input + mode.max_price.output;
    let candidate_cap = candidate.max_request_cost;
    let mode_cap = mode.max_request_cost;
    match (candidate_cap, mode_cap) {
        (Some(candidate_cap), Some(mode_cap)) => {
            candidate_cap + f64::EPSILON < mode_cap
                || ((candidate_cap - mode_cap).abs() <= f64::EPSILON
                    && candidate_ceiling + f64::EPSILON < mode_ceiling)
        }
        (Some(_), None) => true,
        (None, _) => false,
    }
}

/// `caveman` and `caveman-*` were built-in mode ids before M14.
fn is_legacy_caveman_model(model: &str) -> bool {
    model == "caveman" || model.starts_with("caveman-")
}

fn split_class(model: &str) -> Option<(&str, Class)> {
    let (base, suffix) = model.rsplit_once('-')?;
    let class = Class::from_suffix(suffix)?;
    Some((base, class))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The five real prompts from the run that motivated M12. Exactly two are
    /// arithmetic; the other three are descriptive prose that happens to
    /// contain numbers.
    const FIXTURE_PROMPTS: &[(&str, bool)] = &[
        (
            "An investment of $10,000 grows to $15,000 over three years.              What is the return on investment?",
            true,
        ),
        (
            "Describe Berlin as a city: its history, neighbourhoods and culture.",
            false,
        ),
        (
            "Our site indexes 5.4 million records across 12 categories and              serves 8.9k customers.",
            false,
        ),
        (
            "Which categories have the largest gaps between article counts and              page views?",
            false,
        ),
        (
            "Summarise the launch gaps: the 8.9k tier 1 rollout and the 2019              tier 2 rollout.",
            false,
        ),
    ];

    #[test]
    fn the_five_fixture_prompts_trigger_exactly_as_recorded() {
        for (prompt, expected) in FIXTURE_PROMPTS {
            assert_eq!(
                numeric_request(prompt),
                *expected,
                "numeric heuristic disagreed on: {prompt}"
            );
        }
    }

    #[test]
    fn a_bare_quantity_or_a_year_is_not_arithmetic() {
        for prompt in [
            "The system holds 5.4 million records.",
            "Published in 2019, the report has 8.9k tier 1 entries.",
            "Berlin has 12 districts.",
        ] {
            assert!(!numeric_request(prompt), "{prompt}");
        }
    }

    #[test]
    fn comparison_and_rate_intent_still_triggers() {
        for prompt in [
            "Which is larger: 8.9k or 12k?",
            "Compare 12 USD per 100 contacts versus 15 USD per 90 contacts.",
            "How many times more is 550b than 1.7b?",
            "Divide 120 by 8 and give the ratio.",
        ] {
            assert!(numeric_request(prompt), "{prompt}");
        }
    }

    #[test]
    fn quota_exhausted_free_pool_returns_terminal_error() {
        use crate::catalog::{AdmissionStatus, Catalog, Endpoint, ProviderStatus};
        use crate::model::{Capabilities, UpstreamModel};
        use crate::spec::FreeRule;

        let model = UpstreamModel {
            id: "qwen/qwen3-coder:free".to_owned(),
            family: None,
            context_length: Some(32768),
            max_output_tokens: None,
            text_output: true,
            pricing: None,
            supported_parameters: vec![],
            capabilities: Capabilities {
                tools: true,
                vision: false,
                json_schema: false,
            },
        };
        let catalog = Catalog {
            endpoints: vec![Endpoint {
                provider_index: 0,
                provider_id: "openrouter".to_owned(),
                model,
                free: true,
                metered: true,
                price: None,
                admission: AdmissionStatus::Passed,
                observed: None,
            }],
            providers: vec![ProviderStatus {
                id: "openrouter".to_owned(),
                base_url: "https://openrouter.ai/api/v1".to_owned(),
                reachable: true,
                model_count: 1,
                free_count: 1,
                error: None,
                free_rule: FreeRule::IdSuffix(":free".to_owned()),
                metered: true,
            }],
        };

        struct QuotaState;
        impl AdmissionState for QuotaState {
            fn exclusion(
                &self,
                _provider: &str,
                _model: &str,
                _mode: Option<&Mode>,
                _worst_case: f64,
            ) -> Option<String> {
                None
            }

            fn quota_exhaustion(&self, provider: &str) -> Option<crate::state::QuotaExhaustion> {
                (provider == "openrouter").then(|| crate::state::QuotaExhaustion {
                    provider: "openrouter".to_owned(),
                    kind: crate::state::QuotaKind::Rpd,
                    used: 50,
                    limit: Some(50),
                    reset_at: 1_735_689_600_000,
                    learned: false,
                })
            }

            fn soonest_reset_secs(&self) -> Option<u64> {
                Some(3600)
            }
        }

        let mode = Mode::free();
        let excluded = vec![Excluded {
            provider: "openrouter".to_owned(),
            model: Some("qwen/qwen3-coder:free".to_owned()),
            reason: "rpd quota exhausted (50/50 used, resets 2025-01-01T00:00:00Z)".to_owned(),
        }];
        let err = quota_exhaustion_error("free", &mode, &catalog, &QuotaState, &excluded)
            .expect("quota error");
        match err {
            RouteError::QuotaExhausted {
                message,
                retry_after,
                mode: err_mode,
                ..
            } => {
                assert_eq!(err_mode, "free");
                assert_eq!(
                    message,
                    "free daily quota exhausted (openrouter 50/50 rpd), resets at 2025-01-01T00:00:00Z"
                );
                assert_eq!(retry_after, Some(3600));
            }
            other => panic!("expected QuotaExhausted, got {other:?}"),
        }
    }

    #[test]
    fn quota_exhaustion_error_does_not_mask_capability_mismatch() {
        use crate::catalog::{AdmissionStatus, Catalog, Endpoint, ProviderStatus};
        use crate::model::{Capabilities, UpstreamModel};
        use crate::spec::FreeRule;

        let model = UpstreamModel {
            id: "qwen/qwen3-coder:free".to_owned(),
            family: None,
            context_length: Some(32768),
            max_output_tokens: None,
            text_output: true,
            pricing: None,
            supported_parameters: vec![],
            capabilities: Capabilities {
                tools: true,
                vision: false,
                json_schema: false,
            },
        };
        let catalog = Catalog {
            endpoints: vec![Endpoint {
                provider_index: 0,
                provider_id: "openrouter".to_owned(),
                model,
                free: true,
                metered: true,
                price: None,
                admission: AdmissionStatus::Passed,
                observed: None,
            }],
            providers: vec![ProviderStatus {
                id: "openrouter".to_owned(),
                base_url: "https://openrouter.ai/api/v1".to_owned(),
                reachable: true,
                model_count: 1,
                free_count: 1,
                error: None,
                free_rule: FreeRule::IdSuffix(":free".to_owned()),
                metered: true,
            }],
        };

        struct QuotaState;
        impl AdmissionState for QuotaState {
            fn exclusion(&self, _: &str, _: &str, _: Option<&Mode>, _: f64) -> Option<String> {
                None
            }
            fn quota_exhaustion(&self, provider: &str) -> Option<crate::state::QuotaExhaustion> {
                (provider == "openrouter").then(|| crate::state::QuotaExhaustion {
                    provider: "openrouter".to_owned(),
                    kind: crate::state::QuotaKind::Rpd,
                    used: 50,
                    limit: Some(50),
                    reset_at: 1_735_689_600_000,
                    learned: false,
                })
            }
        }

        let mode = Mode::free();
        let excluded = vec![
            Excluded {
                provider: "openrouter".to_owned(),
                model: Some("qwen/qwen3-coder:free".to_owned()),
                reason: "rpd quota exhausted (50/50 used, resets 2025-01-01T00:00:00Z)".to_owned(),
            },
            Excluded {
                provider: "other".to_owned(),
                model: Some("m".to_owned()),
                reason: "missing required capability: tool calling".to_owned(),
            },
        ];
        assert!(quota_exhaustion_error("free", &mode, &catalog, &QuotaState, &excluded).is_none());
    }
}
