//! Live, measured state: breakers, quota windows and spend.
//!
//! Reads happen in memory and never touch SQLite. Mutations update memory and
//! post a [`WriteOp`] to the store's writer thread, so the request hot path is
//! never blocked on disk.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::Context;
use axum::http::HeaderMap;

use crate::clock::{Clock, month_period, month_start_ms, next_month_start_ms};
use crate::config::Config;
use crate::mode::Mode;
use crate::provider::UpstreamError;
use crate::stats::{RequestStat, Stats, StatsSnapshot};
use crate::store::{
    Database, EndpointRecord, OutcomeRecord, QuotaRecord, RejectionRecord, RequestRecord,
    SpendRecord, WriteOp, Writer,
};

pub const BREAKER_WINDOW: usize = 20;
pub const BREAKER_MIN_SAMPLES: usize = 5;
pub const BREAKER_ERROR_RATE: f64 = 0.5;
pub const COOLDOWN_DEFAULT_SECS: i64 = 30;
pub const COOLDOWN_RATE_LIMIT_SECS: i64 = 30;
pub const COOLDOWN_QUOTA_SECS: i64 = 15 * 60;
pub const COOLDOWN_AUTH_SECS: i64 = 10 * 60;
pub const COOLDOWN_HALF_OPEN_FAILURE_SECS: i64 = 30;

/// The closed set of upstream failures the breaker distinguishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    RateLimit,
    Auth,
    Quota,
    BadRequest,
    NotFound,
    Server,
    Network,
    Unimplemented,
}

impl FailureKind {
    pub fn from_upstream(error: &UpstreamError) -> Self {
        match error {
            UpstreamError::RateLimit { .. } => Self::RateLimit,
            UpstreamError::Auth { .. } => Self::Auth,
            UpstreamError::Quota { .. } => Self::Quota,
            UpstreamError::BadRequest { .. } => Self::BadRequest,
            UpstreamError::NotFound { .. } => Self::NotFound,
            UpstreamError::Server { .. } => Self::Server,
            UpstreamError::Network { .. } => Self::Network,
            UpstreamError::Unimplemented(_) => Self::Unimplemented,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RateLimit => "rate_limit",
            Self::Auth => "auth",
            Self::Quota => "quota",
            Self::BadRequest => "bad_request",
            Self::NotFound => "model_not_found",
            Self::Server => "server_error",
            Self::Network => "network_error",
            Self::Unimplemented => "unimplemented",
        }
    }

    /// The documented long cooldown, in seconds, if this kind has one.
    pub fn cooldown_secs(self) -> Option<i64> {
        match self {
            Self::RateLimit => Some(COOLDOWN_RATE_LIMIT_SECS),
            Self::Quota => Some(COOLDOWN_QUOTA_SECS),
            Self::Auth => Some(COOLDOWN_AUTH_SECS),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

impl BreakerState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open => "open",
            Self::HalfOpen => "half_open",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Outcome {
    pub at: i64,
    pub ok: bool,
    pub status: Option<u16>,
    pub kind: Option<FailureKind>,
    pub latency_ms: Option<u64>,
    /// `Retry-After` for a 429, in seconds.
    pub retry_after_secs: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct Breaker {
    outcomes: VecDeque<Outcome>,
    /// `0` means closed. A past value means half-open.
    open_until: i64,
    reason: Option<String>,
}

impl Breaker {
    pub fn state(&self, now: i64) -> BreakerState {
        if self.open_until == 0 {
            BreakerState::Closed
        } else if now < self.open_until {
            BreakerState::Open
        } else {
            BreakerState::HalfOpen
        }
    }

    pub fn open_until(&self) -> Option<i64> {
        (self.open_until > 0).then_some(self.open_until)
    }

    pub fn reason(&self) -> Option<&str> {
        self.reason.as_deref()
    }

    pub fn samples(&self) -> usize {
        self.outcomes.len()
    }

    pub fn error_rate(&self) -> f64 {
        if self.outcomes.is_empty() {
            return 0.0;
        }
        let errors = self.outcomes.iter().filter(|outcome| !outcome.ok).count();
        errors as f64 / self.outcomes.len() as f64
    }

    pub fn last_error(&self) -> Option<&Outcome> {
        self.outcomes.iter().rev().find(|outcome| !outcome.ok)
    }

    fn push(&mut self, outcome: Outcome) {
        self.outcomes.push_back(outcome);
        while self.outcomes.len() > BREAKER_WINDOW {
            self.outcomes.pop_front();
        }
    }

    fn open(&mut self, now: i64, seconds: i64, reason: impl Into<String>) {
        self.open_until = now + seconds * 1_000;
        self.reason = Some(reason.into());
    }

    fn close(&mut self) {
        self.open_until = 0;
        self.reason = None;
        self.outcomes.clear();
    }

    /// Record an outcome and apply the breaker rules. Returns whether the
    /// breaker opened as a result.
    fn record(&mut self, outcome: Outcome, now: i64) -> bool {
        let was_half_open = self.state(now) == BreakerState::HalfOpen;

        if outcome.kind == Some(FailureKind::RateLimit) {
            // Retry-After is the truth; 30 s is the floor.
            let seconds = outcome
                .retry_after_secs
                .unwrap_or(COOLDOWN_RATE_LIMIT_SECS)
                .max(COOLDOWN_RATE_LIMIT_SECS);
            self.push(outcome);
            self.open(
                now,
                seconds,
                format!("rate_limit opened a {seconds}s cooldown"),
            );
            return true;
        }
        if let Some(kind) = outcome.kind {
            if let Some(default_seconds) = kind.cooldown_secs() {
                // A monthly allowance reports its reset in `Retry-After`; that
                // must win over the ordinary quota cooldown, otherwise the
                // router rediscovers exhaustion every fifteen minutes.
                let seconds = outcome
                    .retry_after_secs
                    .unwrap_or(default_seconds)
                    .max(default_seconds);
                self.push(outcome.clone());
                self.open(
                    now,
                    seconds,
                    format!("{} opened a {}s cooldown", kind.as_str(), seconds),
                );
                return true;
            }
        }

        if was_half_open {
            if outcome.ok {
                self.close();
                return false;
            }
            self.push(outcome);
            self.open(
                now,
                COOLDOWN_HALF_OPEN_FAILURE_SECS,
                "half-open trial failed",
            );
            return true;
        }

        let ok = outcome.ok;
        self.push(outcome);
        if !ok
            && self.outcomes.len() >= BREAKER_MIN_SAMPLES
            && self.error_rate() > BREAKER_ERROR_RATE
        {
            let rate = self.error_rate();
            self.open(
                now,
                COOLDOWN_DEFAULT_SECS,
                format!(
                    "error rate {:.0}% over {} outcomes",
                    rate * 100.0,
                    self.outcomes.len()
                ),
            );
            return true;
        }
        false
    }
}

/// A point-in-time view for `/_system/health`.
#[derive(Debug, Clone)]
pub struct BreakerView {
    pub provider: String,
    pub model: String,
    pub state: BreakerState,
    pub open_until: Option<i64>,
    pub reason: Option<String>,
    pub samples: usize,
    pub error_rate: f64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum QuotaKind {
    Rpm,
    Rpd,
    Monthly,
}

impl QuotaKind {
    pub const ALL: [Self; 3] = [Self::Rpm, Self::Rpd, Self::Monthly];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rpm => "rpm",
            Self::Rpd => "rpd",
            Self::Monthly => "monthly",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "rpm" => Some(Self::Rpm),
            "rpd" => Some(Self::Rpd),
            "monthly" => Some(Self::Monthly),
            _ => None,
        }
    }

    /// The limit the config declares for this window, or `None` when the kind
    /// is absent from `limits`. Presets are already folded into `Limits` by
    /// the time doctor sees it.
    pub fn configured_limit(self, limits: &crate::spec::Limits) -> Option<u64> {
        match self {
            Self::Rpm => limits.rpm,
            Self::Rpd => limits.rpd,
            Self::Monthly => limits.monthly,
        }
        .map(u64::from)
    }

    fn bounds(self, now: i64) -> (i64, i64) {
        match self {
            Self::Rpm => {
                let start = now.div_euclid(60_000) * 60_000;
                (start, start + 60_000)
            }
            Self::Rpd => {
                let start = now.div_euclid(86_400_000) * 86_400_000;
                (start, start + 86_400_000)
            }
            Self::Monthly => (month_start_ms(now), next_month_start_ms(now)),
        }
    }

    /// A minute window refills almost immediately; a monthly allowance takes a
    /// month. At equal remaining fractions, the slower window is the scarcer
    /// one, so it gets the lower weight.
    fn scarcity_weight(self) -> f64 {
        match self {
            Self::Rpm => 0.95,
            Self::Rpd => 0.80,
            Self::Monthly => 0.60,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QuotaWindow {
    pub window_start: i64,
    pub limit: Option<u64>,
    pub used: u64,
    pub confidence: f64,
    pub reset_at: i64,
    pub exhausted_until: Option<i64>,
}

impl QuotaWindow {
    fn fresh(kind: QuotaKind, limit: Option<u64>, now: i64) -> Self {
        let (window_start, reset_at) = kind.bounds(now);
        Self {
            window_start,
            limit,
            used: 0,
            confidence: 1.0,
            reset_at,
            exhausted_until: None,
        }
    }

    fn roll(&mut self, kind: QuotaKind, now: i64) {
        let (window_start, reset_at) = kind.bounds(now);
        if self.window_start != window_start || now >= self.reset_at {
            self.window_start = window_start;
            self.reset_at = reset_at;
            self.used = 0;
            self.confidence = 1.0;
            if self.exhausted_until.is_some_and(|until| until <= now) {
                self.exhausted_until = None;
            }
        }
    }

    pub fn remaining(&self) -> Option<u64> {
        self.limit.map(|limit| limit.saturating_sub(self.used))
    }
}

/// A currently exhausted quota window, with enough detail for a terminal
/// routing error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaExhaustion {
    pub provider: String,
    pub kind: QuotaKind,
    pub used: u64,
    pub limit: Option<u64>,
    /// Absolute reset time in unix ms.
    pub reset_at: i64,
    /// True when the window was learned from an upstream 429/402 rather than a
    /// declared hard limit count.
    pub learned: bool,
}

impl QuotaExhaustion {
    pub fn reason(&self) -> String {
        if self.learned {
            format!(
                "{} quota exhausted until {} (learned from upstream)",
                self.kind.as_str(),
                crate::clock::iso_utc(self.reset_at)
            )
        } else {
            match self.limit {
                Some(limit) => format!(
                    "{} quota exhausted ({}/{} used, resets {})",
                    self.kind.as_str(),
                    self.used,
                    limit,
                    crate::clock::iso_utc(self.reset_at)
                ),
                None => format!(
                    "{} quota exhausted (resets {})",
                    self.kind.as_str(),
                    crate::clock::iso_utc(self.reset_at)
                ),
            }
        }
    }

    /// A short, user-facing terminal message.
    pub fn terminal_message(&self, mode: &str) -> String {
        let kind = self.kind.as_str();
        let used_limit = match self.limit {
            Some(limit) => format!("{}/{} {kind}", self.used, limit),
            None => format!("{kind} quota"),
        };
        let reset = crate::clock::iso_utc(self.reset_at);
        let daily = if self.kind == QuotaKind::Rpd {
            " daily"
        } else {
            ""
        };
        if mode == "free" {
            format!(
                "free{daily} quota exhausted ({} {}), resets at {}",
                self.provider, used_limit, reset
            )
        } else {
            format!(
                "quota exhausted for mode `{mode}` ({} {}), resets at {}",
                self.provider, used_limit, reset
            )
        }
    }

    pub fn reset_at(&self) -> i64 {
        self.reset_at
    }
}

#[derive(Debug, Clone, Default)]
pub struct ProviderQuota {
    pub windows: HashMap<QuotaKind, QuotaWindow>,
}

impl ProviderQuota {
    fn window(&mut self, kind: QuotaKind, limit: Option<u64>, now: i64) -> &mut QuotaWindow {
        let window = self
            .windows
            .entry(kind)
            .or_insert_with(|| QuotaWindow::fresh(kind, limit, now));
        if limit.is_some() {
            window.limit = limit;
        }
        window.roll(kind, now);
        window
    }
}

#[derive(Debug, Clone, Default)]
pub struct SpendRow {
    pub usd: f64,
    pub estimated_usd: f64,
    pub requests: u64,
}

/// Everything measured. Cheap to read, cheap to write (channel push).
pub struct RuntimeState {
    clock: Arc<dyn Clock>,
    writer: Writer,
    breakers: RwLock<HashMap<(String, String), Breaker>>,
    quotas: RwLock<HashMap<String, ProviderQuota>>,
    quota_seeds: HashMap<String, HashMap<QuotaKind, Option<u64>>>,
    header_limits: HashMap<String, crate::spec::HeaderLimits>,
    spend: RwLock<HashMap<(String, String, String), SpendRow>>,
    /// Worst-case dollars reserved by in-flight requests, so concurrent
    /// admissions cannot all spend the same last cent.
    reserved: RwLock<HashMap<(String, String), f64>>,
    budgets: HashMap<String, f64>,
    /// EWMA of observed latency (headers/first byte) per endpoint, in ms.
    latency: RwLock<HashMap<(String, String), f64>>,
    /// EWMA of `reported_prompt_tokens / estimated_input_tokens` per provider.
    calibration: RwLock<HashMap<String, f64>>,
    /// Last credential rejection per provider, in memory and persisted.
    rejections: RwLock<HashMap<String, Rejection>>,
    /// Providers already notified in the current rejection episode.
    notified: Mutex<HashSet<String>>,
    notify_enabled: bool,
    notifier: Arc<dyn Notifier>,
    /// Incremental counters for `/_system/stats`; never scans the log.
    stats: Stats,
}

/// One credential rejection, exactly as `doctor` and `/_system/health` show it.
#[derive(Debug, Clone)]
pub struct Rejection {
    pub provider: String,
    pub at: i64,
    pub status: u16,
    pub message: String,
}

impl Rejection {
    pub fn line(&self) -> String {
        format!(
            "{} HTTP {} at {}: {}",
            self.provider,
            self.status,
            crate::clock::iso_utc(self.at),
            self.message.replace('\n', " ")
        )
    }
}

/// A desktop notification sink. The default implementation shells out to
/// macOS `osascript`; an absent command or a display failure is ignored so a
/// notification can never affect a request.
pub trait Notifier: Send + Sync {
    fn notify(&self, title: &str, body: &str);
}

pub struct OsascriptNotifier;

impl Notifier for OsascriptNotifier {
    fn notify(&self, title: &str, body: &str) {
        let script = format!(
            "display notification {} with title {}",
            osascript_string(body),
            osascript_string(title)
        );
        if let Ok(mut child) = std::process::Command::new("osascript")
            .arg("-e")
            .arg(script)
            .spawn()
        {
            // Reap the child off the request path; dropping it without waiting
            // would leave a zombie on Unix.
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
    }
}

/// The default when no notifier is injected: tests and one-off processes must
/// not pop desktop notifications. `serve` wires `OsascriptNotifier` explicitly.
pub struct NoopNotifier;

impl Notifier for NoopNotifier {
    fn notify(&self, _title: &str, _body: &str) {}
}

fn osascript_string(value: &str) -> String {
    let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

/// The latency term saturates at this target: 1 s TTFT scores 0.5.
pub const LATENCY_TARGET_MS: f64 = 1_000.0;
/// Clamp the learned prompt ratio so one bad estimate cannot double a budget.
pub const CALIBRATION_MIN: f64 = 0.5;
pub const CALIBRATION_MAX: f64 = 3.0;
const EWMA_ALPHA: f64 = 0.2;

impl RuntimeState {
    pub fn open(path: &Path, config: &Config, clock: Arc<dyn Clock>) -> anyhow::Result<Self> {
        Self::open_with_notifier(path, config, clock, Arc::new(NoopNotifier))
    }

    pub fn open_with_notifier(
        path: &Path,
        config: &Config,
        clock: Arc<dyn Clock>,
        notifier: Arc<dyn Notifier>,
    ) -> anyhow::Result<Self> {
        let now = clock.now_ms();
        let database = Database::open(path)
            .with_context(|| format!("opening the state database {}", path.display()))?;
        database
            .prune(now)
            .context("pruning the state database at startup")?;

        let stored_outcomes = database
            .load_outcomes(now)
            .context("loading breaker outcomes")?;
        let stored_spend = database.load_spend().context("loading the spend ledger")?;
        let stored_quota = database.load_quota().context("loading the quota ledger")?;
        let stored_rejections = database
            .load_rejections()
            .context("loading credential rejections")?;

        let mut breakers: HashMap<(String, String), Breaker> = HashMap::new();
        for record in stored_outcomes {
            let key = (record.provider.clone(), record.model.clone());
            let breaker = breakers.entry(key).or_default();
            breaker.push(Outcome {
                at: record.at,
                ok: record.ok,
                status: record.status,
                kind: record.kind.as_deref().and_then(failure_kind_from_str),
                latency_ms: record.latency_ms,
                retry_after_secs: None,
            });
        }
        // A restart should not hand back a clean bill of health to an endpoint
        // that was visibly failing.
        for breaker in breakers.values_mut() {
            if breaker.outcomes.len() >= BREAKER_MIN_SAMPLES
                && breaker.error_rate() > BREAKER_ERROR_RATE
            {
                let rate = breaker.error_rate();
                breaker.open(
                    now,
                    COOLDOWN_DEFAULT_SECS,
                    format!(
                        "error rate {:.0}% over {} outcomes before restart",
                        rate * 100.0,
                        breaker.outcomes.len()
                    ),
                );
            }
        }

        let quota_seeds = config
            .providers
            .iter()
            .map(|provider| {
                let mut kinds = HashMap::new();
                kinds.insert(QuotaKind::Rpm, provider.limits.rpm.map(u64::from));
                if provider.limits.rpd.is_some() {
                    kinds.insert(QuotaKind::Rpd, provider.limits.rpd.map(u64::from));
                }
                if provider.limits.monthly.is_some() {
                    kinds.insert(QuotaKind::Monthly, provider.limits.monthly.map(u64::from));
                }
                (provider.id.clone(), kinds)
            })
            .collect::<HashMap<_, _>>();

        let header_limits = config
            .providers
            .iter()
            .map(|provider| (provider.id.clone(), provider.limits.headers.clone()))
            .collect::<HashMap<_, _>>();

        let mut quotas: HashMap<String, ProviderQuota> = HashMap::new();
        for (provider, kinds) in &quota_seeds {
            let entry = quotas.entry(provider.clone()).or_default();
            for (kind, limit) in kinds {
                // Always keep at least an rpm window so a learned 429 has a
                // durable place to live even when the provider publishes no
                // limits at all.
                if *kind == QuotaKind::Rpm || limit.is_some() {
                    entry.window(*kind, *limit, now);
                }
            }
        }

        // Reconcile the durable ledger against the config in force now.
        // `quota_seeds` is the source of truth: a kind it does not list for a
        // provider was removed from `limits` and its row is dropped, while a
        // listed kind keeps its `used` count and adopts the new ceiling. rpm
        // is always listed (it is the durable home for learned 429s), so
        // removing `limits.rpm` clears its ceiling instead of deleting the
        // learned window.
        for record in stored_quota {
            let Some(kind) = QuotaKind::parse(&record.kind) else {
                continue;
            };
            let configured = quota_seeds
                .get(&record.provider)
                .and_then(|kinds| kinds.get(&kind))
                .copied();
            let Some(limit) = configured else {
                if record.used > 0 {
                    tracing::warn!(
                        provider = %record.provider,
                        kind = %record.kind,
                        dropped = record.used,
                        "dropping persisted quota window: limit is no longer configured"
                    );
                }
                if let Err(error) = database.delete_quota(&record.provider, &record.kind) {
                    tracing::error!(
                        provider = %record.provider,
                        kind = %record.kind,
                        %error,
                        "failed to drop a persisted quota window"
                    );
                }
                continue;
            };
            let entry = quotas.entry(record.provider.clone()).or_default();
            let window = entry
                .windows
                .entry(kind)
                .or_insert_with(|| QuotaWindow::fresh(kind, limit, now));
            window.window_start = record.window_start;
            window.limit = limit;
            window.used = record.used;
            window.confidence = record.confidence;
            window.reset_at = record.reset_at;
            window.exhausted_until = record.exhausted_until;
            // Roll in memory; the writer below persists the rolled values if
            // they changed. A genuine rollover is the only thing that resets
            // `used`.
            window.roll(kind, now);
        }

        let mut spend = HashMap::new();
        for record in stored_spend {
            spend.insert(
                (record.mode, record.provider, record.period),
                SpendRow {
                    usd: record.usd,
                    estimated_usd: record.estimated_usd,
                    requests: record.requests,
                },
            );
        }

        let budgets = config
            .modes
            .iter()
            .map(|mode| (mode.id.clone(), mode.monthly_budget))
            .collect();

        let rejections = stored_rejections
            .into_iter()
            .map(|record| {
                (
                    record.provider.clone(),
                    Rejection {
                        provider: record.provider,
                        at: record.at,
                        status: record.status,
                        message: record.message,
                    },
                )
            })
            .collect();

        let state = Self {
            clock,
            writer: Writer::spawn(database),
            breakers: RwLock::new(breakers),
            quotas: RwLock::new(quotas),
            quota_seeds,
            header_limits,
            spend: RwLock::new(spend),
            reserved: RwLock::new(HashMap::new()),
            budgets,
            latency: RwLock::new(HashMap::new()),
            calibration: RwLock::new(HashMap::new()),
            rejections: RwLock::new(rejections),
            notified: Mutex::new(HashSet::new()),
            notify_enabled: config.notify.provider_rejected,
            notifier,
            stats: Stats::new(now),
        };

        // Persist rolling windows so a restart never hands back spent quota.
        for (provider, quota) in state.quotas.read().expect("quotas lock").iter() {
            for (kind, window) in &quota.windows {
                state.persist_quota(provider, *kind, window);
            }
        }

        Ok(state)
    }

    pub fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }

    pub fn flush(&self) {
        self.writer.flush();
    }

    // ---- breaker -------------------------------------------------------

    pub fn breaker_exclusion(&self, provider: &str, model: &str) -> Option<String> {
        let now = self.now_ms();
        let breakers = self.breakers.read().expect("breakers lock");
        let breaker = breakers.get(&(provider.to_owned(), model.to_owned()))?;
        if breaker.state(now) == BreakerState::Open {
            return Some(match breaker.open_until() {
                Some(until) => format!(
                    "breaker open until {} ({})",
                    crate::clock::iso_utc(until),
                    breaker.reason().unwrap_or("recent failures")
                ),
                None => "breaker open".to_owned(),
            });
        }
        None
    }

    pub fn breaker_view(&self, provider: &str, model: &str) -> BreakerView {
        let now = self.now_ms();
        let breakers = self.breakers.read().expect("breakers lock");
        match breakers.get(&(provider.to_owned(), model.to_owned())) {
            Some(breaker) => BreakerView {
                provider: provider.to_owned(),
                model: model.to_owned(),
                state: breaker.state(now),
                open_until: breaker.open_until(),
                reason: breaker.reason().map(str::to_owned),
                samples: breaker.samples(),
                error_rate: breaker.error_rate(),
                last_error: breaker.last_error().and_then(|outcome| {
                    outcome.kind.map(|kind| {
                        format!("{} at {}", kind.as_str(), crate::clock::iso_utc(outcome.at))
                    })
                }),
            },
            None => BreakerView {
                provider: provider.to_owned(),
                model: model.to_owned(),
                state: BreakerState::Closed,
                open_until: None,
                reason: None,
                samples: 0,
                error_rate: 0.0,
                last_error: None,
            },
        }
    }

    pub fn breaker_views(&self) -> Vec<BreakerView> {
        let keys = self
            .breakers
            .read()
            .expect("breakers lock")
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.into_iter()
            .map(|(provider, model)| self.breaker_view(&provider, &model))
            .collect()
    }

    pub fn observe_success(
        &self,
        provider: &str,
        model: &str,
        status: u16,
        latency_ms: Option<u64>,
    ) {
        // A successful request re-arms the rejection signal, so a later
        // credential failure notifies again.
        self.notified
            .lock()
            .expect("notified lock")
            .remove(provider);
        if let Some(latency_ms) = latency_ms {
            let mut latency = self.latency.write().expect("latency lock");
            let entry = latency
                .entry((provider.to_owned(), model.to_owned()))
                .or_insert(latency_ms as f64);
            *entry = *entry * (1.0 - EWMA_ALPHA) + latency_ms as f64 * EWMA_ALPHA;
        }
        let now = self.now_ms();
        let outcome = Outcome {
            at: now,
            ok: true,
            status: Some(status),
            kind: None,
            latency_ms,
            retry_after_secs: None,
        };
        self.record_outcome(provider, model, outcome, now);
    }

    pub fn observe_failure(
        &self,
        provider: &str,
        model: &str,
        kind: FailureKind,
        status: Option<u16>,
        latency_ms: Option<u64>,
        retry_after: Option<Duration>,
    ) {
        let now = self.now_ms();
        let outcome = Outcome {
            at: now,
            ok: false,
            status,
            kind: Some(kind),
            latency_ms,
            retry_after_secs: retry_after.map(|duration| duration.as_secs() as i64),
        };
        self.record_outcome(provider, model, outcome, now);

        if kind == FailureKind::RateLimit {
            let seconds = retry_after
                .map(|duration| duration.as_secs() as i64)
                .unwrap_or(COOLDOWN_RATE_LIMIT_SECS)
                .max(COOLDOWN_RATE_LIMIT_SECS);
            self.exhaust_quota(provider, now + seconds * 1_000);
        }
        if kind == FailureKind::Quota {
            // A short quota signal is a breaker problem; a monthly allowance
            // reported with a reset time also exhausts the monthly window so
            // eligibility stays false until then.
            if let Some(duration) = retry_after {
                let seconds = duration.as_secs() as i64;
                if seconds >= 60 * 60 {
                    self.exhaust_quota_kind(provider, QuotaKind::Monthly, now + seconds * 1_000);
                }
            }
        }
    }

    /// Record a final credential rejection. The WARN is once per rejection
    /// episode per provider; a later success re-arms it. Persisted so `doctor`
    /// can show it from a different process.
    pub fn record_rejection(&self, provider: &str, status: u16, message: &str) {
        let at = self.now_ms();
        let rejection = Rejection {
            provider: provider.to_owned(),
            at,
            status,
            message: message.to_owned(),
        };
        self.rejections
            .write()
            .expect("rejections lock")
            .insert(provider.to_owned(), rejection.clone());
        self.writer.send(WriteOp::Rejection(RejectionRecord {
            provider: provider.to_owned(),
            at,
            status,
            message: message.to_owned(),
        }));

        let first = self
            .notified
            .lock()
            .expect("notified lock")
            .insert(provider.to_owned());
        if !first {
            return;
        }
        tracing::warn!(
            provider = %provider,
            status,
            "provider credential rejected: {message}"
        );
        if self.notify_enabled {
            self.notifier.notify(
                "lanemux",
                &format!(
                    "GitHub Copilot rejected the credential (HTTP {status}). Run `lanemux doctor` for details."
                ),
            );
        }
    }

    pub fn last_rejection(&self) -> Option<Rejection> {
        self.rejections
            .read()
            .expect("rejections lock")
            .values()
            .max_by_key(|rejection| rejection.at)
            .cloned()
    }

    pub fn last_rejection_for(&self, provider: &str) -> Option<Rejection> {
        self.rejections
            .read()
            .expect("rejections lock")
            .get(provider)
            .cloned()
    }

    pub fn rejections(&self) -> Vec<Rejection> {
        let mut rejections = self
            .rejections
            .read()
            .expect("rejections lock")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        rejections.sort_by(|left, right| {
            right
                .at
                .cmp(&left.at)
                .then(left.provider.cmp(&right.provider))
        });
        rejections
    }

    /// Adopt a monthly allowance reported by the provider's own control plane.
    pub fn seed_monthly_quota(&self, provider: &str, limit: u64, used: u64, reset_at: i64) {
        let now = self.now_ms();
        let mut changed = Vec::new();
        {
            let mut quotas = self.quotas.write().expect("quotas lock");
            let quota = quotas.entry(provider.to_owned()).or_default();
            let window = quota.window(QuotaKind::Monthly, Some(limit), now);
            window.limit = Some(limit);
            window.used = used;
            window.reset_at = reset_at;
            window.confidence = 1.0;
            changed.push((QuotaKind::Monthly, window.clone()));
        }
        for (kind, window) in changed {
            self.persist_quota(provider, kind, &window);
        }
    }

    /// Learn the prompt-token ratio from reported usage. The normalizer's
    /// estimate is deliberately cheap; this is the correction that keeps a
    /// long system prompt from being under-charged forever.
    pub fn observe_usage(&self, provider: &str, estimated_input: u64, reported_prompt: u64) {
        if estimated_input == 0 {
            return;
        }
        let ratio = (reported_prompt as f64 / estimated_input as f64)
            .clamp(CALIBRATION_MIN, CALIBRATION_MAX);
        let mut calibration = self.calibration.write().expect("calibration lock");
        let entry = calibration.entry(provider.to_owned()).or_insert(1.0);
        *entry = *entry * (1.0 - EWMA_ALPHA) + ratio * EWMA_ALPHA;
    }

    pub fn calibration(&self, provider: &str) -> f64 {
        self.calibration
            .read()
            .expect("calibration lock")
            .get(provider)
            .copied()
            .unwrap_or(1.0)
            .clamp(CALIBRATION_MIN, CALIBRATION_MAX)
    }

    pub fn reliability(&self, provider: &str, model: &str) -> f64 {
        let breakers = self.breakers.read().expect("breakers lock");
        match breakers.get(&(provider.to_owned(), model.to_owned())) {
            Some(breaker) if breaker.samples() > 0 => 1.0 - breaker.error_rate(),
            _ => 1.0,
        }
    }

    pub fn latency_score(&self, provider: &str, model: &str) -> f64 {
        let latency = self
            .latency
            .read()
            .expect("latency lock")
            .get(&(provider.to_owned(), model.to_owned()))
            .copied();
        match latency {
            Some(ewma) if ewma > 0.0 => 1.0 / (1.0 + ewma / LATENCY_TARGET_MS),
            _ => 1.0,
        }
    }

    /// The tightest quota window, as a fraction of what remains. No declared
    /// limits means no headroom constraint (1.0).
    pub fn headroom(&self, provider: &str) -> f64 {
        let now = self.now_ms();
        let mut quotas = self.quotas.write().expect("quotas lock");
        let Some(quota) = quotas.get_mut(provider) else {
            return 1.0;
        };
        let mut headroom = 1.0_f64;
        for (kind, window) in quota.windows.iter_mut() {
            window.roll(*kind, now);
            if window.exhausted_until.is_some_and(|until| until > now) {
                return 0.0;
            }
            if let Some(limit) = window.limit {
                if limit > 0 {
                    let fraction = window.remaining().unwrap_or(0) as f64 / limit as f64;
                    headroom = headroom.min(fraction);
                }
            }
        }
        headroom.max(0.0)
    }

    /// The scarcity term: the remaining fraction of the tightest metered
    /// window, weighted by how slowly that window refills. An unbounded pool is
    /// 1.0; a 200/month pool is 0.6 at full and a 100/day pool is 0.8, so the
    /// monthly allowance loses an otherwise equal contest. Below 20% remaining
    /// the term is reduced fourfold rather than nudged linearly, but it is
    /// never zero: a genuinely better model can still spend the good quota.
    pub fn scarcity(&self, provider: &str) -> f64 {
        let now = self.now_ms();
        let mut quotas = self.quotas.write().expect("quotas lock");
        let Some(quota) = quotas.get_mut(provider) else {
            return 1.0;
        };
        let mut scarcity = 1.0_f64;
        for (kind, window) in quota.windows.iter_mut() {
            window.roll(*kind, now);
            if window.exhausted_until.is_some_and(|until| until > now) {
                return 0.0;
            }
            let Some(limit) = window.limit else {
                continue;
            };
            if limit == 0 {
                continue;
            }
            let fraction = window.remaining().unwrap_or(0) as f64 / limit as f64;
            let weighted = fraction * kind.scarcity_weight();
            let scored = if fraction < 0.20 {
                weighted * 0.25
            } else {
                weighted
            };
            scarcity = scarcity.min(scored);
        }
        scarcity.clamp(0.0, 1.0)
    }

    /// Seconds until the soonest exhausted window resets, for the 503's
    /// `Retry-After`. `None` when nothing is actually exhausted.
    pub fn soonest_reset_secs(&self) -> Option<u64> {
        let now = self.now_ms();
        let mut quotas = self.quotas.write().expect("quotas lock");
        let mut soonest: Option<i64> = None;
        for quota in quotas.values_mut() {
            for (kind, window) in quota.windows.iter_mut() {
                window.roll(*kind, now);
                let exhausted = window.exhausted_until.is_some_and(|until| until > now)
                    || window.limit.is_some_and(|limit| window.used >= limit);
                if exhausted {
                    soonest = Some(match soonest {
                        Some(current) => current.min(window.reset_at),
                        None => window.reset_at,
                    });
                }
            }
        }
        soonest.map(|reset| ((reset - now).max(1) / 1_000) as u64)
    }

    fn record_outcome(&self, provider: &str, model: &str, outcome: Outcome, now: i64) {
        let record = OutcomeRecord {
            provider: provider.to_owned(),
            model: model.to_owned(),
            at: outcome.at,
            ok: outcome.ok,
            status: outcome.status,
            kind: outcome.kind.map(|kind| kind.as_str().to_owned()),
            latency_ms: outcome.latency_ms,
        };
        {
            let mut breakers = self.breakers.write().expect("breakers lock");
            breakers
                .entry((provider.to_owned(), model.to_owned()))
                .or_default()
                .record(outcome, now);
        }
        self.writer.send(WriteOp::Outcome(record));
    }

    // ---- quota ---------------------------------------------------------

    pub fn quota_exclusion(&self, provider: &str) -> Option<String> {
        self.quota_exhaustion(provider).map(|ex| ex.reason())
    }

    /// Structured quota exhaustion detail for a provider, if any window is
    /// currently exhausted (hard limit reached or an upstream-learned cooldown).
    pub fn quota_exhaustion(&self, provider: &str) -> Option<QuotaExhaustion> {
        let now = self.now_ms();
        // Roll expired windows before deciding: a minute that has passed must
        // not keep an endpoint out of the pool.
        let mut quotas = self.quotas.write().expect("quotas lock");
        let quota = quotas.get_mut(provider)?;
        for (kind, window) in quota.windows.iter_mut() {
            window.roll(*kind, now);
        }
        for kind in QuotaKind::ALL {
            let Some(window) = quota.windows.get(&kind) else {
                continue;
            };
            if let Some(until) = window.exhausted_until {
                if until > now {
                    return Some(QuotaExhaustion {
                        provider: provider.to_owned(),
                        kind,
                        used: window.used,
                        limit: window.limit,
                        reset_at: until,
                        learned: true,
                    });
                }
            }
            if let Some(limit) = window.limit {
                if window.used >= limit {
                    return Some(QuotaExhaustion {
                        provider: provider.to_owned(),
                        kind,
                        used: window.used,
                        limit: Some(limit),
                        reset_at: window.reset_at,
                        learned: false,
                    });
                }
            }
        }
        None
    }

    /// Optimistic reservation at dispatch, so concurrent requests cannot all
    /// take the last slot.
    pub fn take_quota(&self, provider: &str) {
        let now = self.now_ms();
        let mut changed = Vec::new();
        {
            let mut quotas = self.quotas.write().expect("quotas lock");
            let Some(quota) = quotas.get_mut(provider) else {
                return;
            };
            for (kind, window) in quota.windows.iter_mut() {
                window.roll(*kind, now);
                if window.limit.is_some() {
                    window.used = window.used.saturating_add(1);
                    changed.push((*kind, window.clone()));
                }
            }
        }
        for (kind, window) in changed {
            self.persist_quota(provider, kind, &window);
        }
    }

    pub fn exhaust_quota(&self, provider: &str, until: i64) {
        self.exhaust_quota_kind(provider, QuotaKind::Rpm, until);
    }

    pub fn exhaust_quota_kind(&self, provider: &str, kind: QuotaKind, until: i64) {
        let now = self.now_ms();
        let mut changed = Vec::new();
        {
            let mut quotas = self.quotas.write().expect("quotas lock");
            let quota = quotas.entry(provider.to_owned()).or_default();
            let window = quota.window(kind, None, now);
            window.exhausted_until = Some(window.exhausted_until.unwrap_or(0).max(until));
            changed.push((kind, window.clone()));
        }
        for (kind, window) in changed {
            self.persist_quota(provider, kind, &window);
        }
    }

    /// Reconcile from a successful response's headers. `429` still wins: if a
    /// window is marked exhausted, a header cannot un-exhaust it.
    pub fn reconcile_quota(&self, provider: &str, headers: &HeaderMap) {
        let Some(limits) = self.header_limits.get(provider) else {
            return;
        };
        let now = self.now_ms();
        let mut changed = Vec::new();
        {
            let mut quotas = self.quotas.write().expect("quotas lock");
            let quota = quotas.entry(provider.to_owned()).or_default();
            let window = quota.window(QuotaKind::Rpm, None, now);

            if let Some(name) = &limits.remaining {
                if let Some(remaining) = headers
                    .get(name)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.trim().parse::<u64>().ok())
                {
                    if let Some(limit) = window.limit {
                        window.used = limit.saturating_sub(remaining);
                        window.confidence = 1.0;
                    }
                }
            }
            if let Some(name) = &limits.reset {
                if let Some(text) = headers.get(name).and_then(|value| value.to_str().ok()) {
                    if let Some(duration) = parse_duration(text.trim()) {
                        window.reset_at = now + duration;
                    }
                }
            }
            changed.push((QuotaKind::Rpm, window.clone()));
        }
        for (kind, window) in changed {
            self.persist_quota(provider, kind, &window);
        }
    }

    pub fn quota_snapshot(&self) -> Vec<(String, QuotaKind, QuotaWindow)> {
        let now = self.now_ms();
        let mut quotas = self.quotas.write().expect("quotas lock");
        let mut rows = Vec::new();
        for (provider, quota) in quotas.iter_mut() {
            for (kind, window) in quota.windows.iter_mut() {
                window.roll(*kind, now);
                rows.push((provider.clone(), *kind, window.clone()));
            }
        }
        rows.sort_by(|left, right| (&left.0, left.1).cmp(&(&right.0, right.1)));
        rows
    }

    /// The amount still spendable in a mode this month, after in-flight
    /// reservations. `None` means the mode declares no cap
    /// (`monthly_budget == 0`).
    pub fn budget_remaining(&self, mode: &Mode, period: &str) -> Option<f64> {
        if mode.monthly_budget <= 0.0 {
            return None;
        }
        let reserved = self.reserved_for(&mode.id, period);
        Some((mode.monthly_budget - self.month_spent(&mode.id, period) - reserved).max(0.0))
    }

    fn reserved_for(&self, mode: &str, period: &str) -> f64 {
        self.reserved
            .read()
            .expect("reserved lock")
            .iter()
            .filter(|((row_mode, row_period), _)| row_mode == mode && row_period == period)
            .map(|(_, amount)| *amount)
            .sum()
    }

    /// Atomically reserve the worst-case cost of a dispatch. Returns the
    /// amount reserved (zero for uncapped modes) or the reason admission lost
    /// the race for the last cent.
    pub fn try_reserve_budget(&self, mode: &Mode, worst_case: f64) -> Result<f64, String> {
        if mode.monthly_budget <= 0.0 || worst_case <= 0.0 || !worst_case.is_finite() {
            return Ok(0.0);
        }
        let now = self.now_ms();
        let period = month_period(now);
        let spent = self.month_spent(&mode.id, &period);
        let mut reserved = self.reserved.write().expect("reserved lock");
        let key = (mode.id.clone(), period.clone());
        let already = reserved.get(&key).copied().unwrap_or(0.0);
        if spent + already + worst_case > mode.monthly_budget + f64::EPSILON {
            return Err(format!(
                "mode `{}` budget exhausted: ${:.4} of ${:.2} spent this month,                  ${:.4} reserved, worst case ${:.6}",
                mode.id, spent, mode.monthly_budget, already, worst_case
            ));
        }
        reserved.insert(key, already + worst_case);
        Ok(worst_case)
    }

    /// Return an unused reservation after the request settles or fails.
    pub fn release_budget(&self, mode: &str, amount: f64) {
        if amount <= 0.0 {
            return;
        }
        let period = month_period(self.now_ms());
        let key = (mode.to_owned(), period);
        let mut reserved = self.reserved.write().expect("reserved lock");
        let mut clear = false;
        if let Some(current) = reserved.get_mut(&key) {
            *current = (*current - amount).max(0.0);
            clear = *current <= f64::EPSILON;
        }
        if clear {
            reserved.remove(&key);
        }
    }

    // ---- spend ---------------------------------------------------------

    pub fn charge_spend(&self, mode: &str, provider: &str, usd: f64, estimated_usd: f64) {
        let now = self.now_ms();
        let period = month_period(now);
        let key = (mode.to_owned(), provider.to_owned(), period.clone());
        {
            let mut spend = self.spend.write().expect("spend lock");
            let row = spend.entry(key).or_default();
            row.usd += usd;
            row.estimated_usd += estimated_usd;
            row.requests = row.requests.saturating_add(1);
        }
        self.writer.send(WriteOp::Spend(SpendRecord {
            mode: mode.to_owned(),
            provider: provider.to_owned(),
            period,
            usd,
            estimated_usd,
            requests: 1,
        }));
    }

    pub fn month_spent(&self, mode: &str, period: &str) -> f64 {
        self.spend
            .read()
            .expect("spend lock")
            .iter()
            .filter(|((row_mode, _, row_period), _)| row_mode == mode && row_period == period)
            .map(|(_, row)| row.usd)
            .sum()
    }

    pub fn spend_snapshot(&self) -> Vec<(String, String, String, SpendRow)> {
        let now = self.now_ms();
        let period = month_period(now);
        let mut rows = self
            .spend
            .read()
            .expect("spend lock")
            .iter()
            .filter(|((_, _, row_period), _)| row_period == &period)
            .map(|((mode, provider, period), row)| {
                (mode.clone(), provider.clone(), period.clone(), row.clone())
            })
            .collect::<Vec<_>>();
        rows.sort_by(|left, right| (&left.0, &left.1).cmp(&(&right.0, &right.1)));
        rows
    }

    pub fn budget(&self, mode: &str) -> Option<f64> {
        self.budgets
            .get(mode)
            .copied()
            .filter(|budget| *budget > 0.0)
    }

    // ---- request log ---------------------------------------------------

    pub fn record_request(&self, record: RequestRecord) {
        // A hedge arm that lost the race is not a user request: the winning
        // arm already counted it.
        if record.outcome != "hedge_lost" {
            let (compressed, saved_tokens) =
                crate::stats::compression_from_log(record.compression.as_deref());
            let ok = !record.outcome.starts_with("error");
            let error = (!ok).then(|| {
                record
                    .outcome
                    .split_once(':')
                    .map(|(_, kind)| kind.to_owned())
                    .unwrap_or_else(|| record.outcome.clone())
            });
            self.stats.observe(RequestStat {
                at: record.at,
                provider: record.provider.clone(),
                mode: record.mode.clone(),
                latency_ms: record.latency_ms,
                cost_usd: record.cost_usd.unwrap_or(0.0),
                compressed,
                saved_tokens,
                ok,
                error,
            });
        }
        self.writer.send(WriteOp::Request(record));
    }

    /// A consistent copy of the incremental counters for `/_system/stats`.
    pub fn stats_snapshot(&self) -> StatsSnapshot {
        self.stats.snapshot(self.now_ms())
    }

    pub fn record_evidence(&self, record: crate::store::EvidenceRecord) {
        self.writer.send(WriteOp::Evidence(record));
    }

    pub fn persist_endpoints(&self, records: Vec<EndpointRecord>) {
        self.writer.send(WriteOp::Endpoints(records));
    }

    pub fn prune(&self) {
        let now = self.now_ms();
        self.writer.send(WriteOp::Prune(now));
    }

    fn persist_quota(&self, provider: &str, kind: QuotaKind, window: &QuotaWindow) {
        self.writer.send(WriteOp::Quota(QuotaRecord {
            provider: provider.to_owned(),
            kind: kind.as_str().to_owned(),
            window_start: window.window_start,
            limit: window.limit,
            used: window.used,
            confidence: window.confidence,
            reset_at: window.reset_at,
            exhausted_until: window.exhausted_until,
        }));
    }

    /// The admission view of the live state: `None` means the endpoint may be
    /// tried, `Some(reason)` is the sentence that appears in health and in the
    /// 503 body.
    pub fn admission_exclusion(
        &self,
        provider: &str,
        model: &str,
        mode: Option<&Mode>,
        worst_case: f64,
    ) -> Option<String> {
        if let Some(reason) = self.breaker_exclusion(provider, model) {
            return Some(reason);
        }
        if let Some(reason) = self.quota_exclusion(provider) {
            return Some(reason);
        }
        if let Some(mode) = mode {
            let period = month_period(self.now_ms());
            if let Some(remaining) = self.budget_remaining(mode, &period) {
                if worst_case > remaining + f64::EPSILON {
                    return Some(format!(
                        "mode `{}` budget exhausted: ${:.4} of ${:.2} spent this month, \
                         worst case ${:.6}",
                        mode.id,
                        self.month_spent(&mode.id, &period),
                        mode.monthly_budget,
                        worst_case
                    ));
                }
            }
        }
        None
    }

    /// Whether the configured seed knows a limit for this window; used by
    /// health output to distinguish "unbounded" from "zero".
    pub fn quota_limit(&self, provider: &str, kind: QuotaKind) -> Option<Option<u64>> {
        self.quota_seeds
            .get(provider)
            .map(|kinds| kinds.get(&kind).copied().unwrap_or(None))
    }
}

impl crate::router::AdmissionState for RuntimeState {
    fn exclusion(
        &self,
        provider: &str,
        model: &str,
        mode: Option<&Mode>,
        worst_case: f64,
    ) -> Option<String> {
        self.admission_exclusion(provider, model, mode, worst_case)
    }

    fn reliability(&self, provider: &str, model: &str) -> f64 {
        RuntimeState::reliability(self, provider, model)
    }

    fn latency_score(&self, provider: &str, model: &str) -> f64 {
        RuntimeState::latency_score(self, provider, model)
    }

    fn headroom(&self, provider: &str) -> f64 {
        RuntimeState::headroom(self, provider)
    }

    fn scarcity(&self, provider: &str) -> f64 {
        RuntimeState::scarcity(self, provider)
    }

    fn calibration(&self, provider: &str) -> f64 {
        RuntimeState::calibration(self, provider)
    }

    fn budget_remaining_for(&self, mode: &Mode) -> Option<f64> {
        self.budget_remaining(mode, &month_period(self.now_ms()))
    }

    fn soonest_reset_secs(&self) -> Option<u64> {
        RuntimeState::soonest_reset_secs(self)
    }

    fn quota_exhaustion(&self, provider: &str) -> Option<crate::state::QuotaExhaustion> {
        RuntimeState::quota_exhaustion(self, provider)
    }
}

fn failure_kind_from_str(value: &str) -> Option<FailureKind> {
    match value {
        "rate_limit" => Some(FailureKind::RateLimit),
        "auth" => Some(FailureKind::Auth),
        "quota" => Some(FailureKind::Quota),
        "bad_request" => Some(FailureKind::BadRequest),
        "model_not_found" => Some(FailureKind::NotFound),
        "server_error" => Some(FailureKind::Server),
        "network_error" => Some(FailureKind::Network),
        "unimplemented" => Some(FailureKind::Unimplemented),
        _ => None,
    }
}

/// Parse `Retry-After`-style reset headers: `42`, `42s`, `6m0s`, `1h2m3s`.
pub fn parse_duration(value: &str) -> Option<i64> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    if let Ok(seconds) = value.parse::<i64>() {
        return Some(seconds.max(0) * 1_000);
    }

    let mut total = 0i64;
    let mut number = String::new();
    let mut saw_unit = false;
    for character in value.chars() {
        if character.is_ascii_digit() {
            number.push(character);
            continue;
        }
        if number.is_empty() {
            return None;
        }
        let amount = number.parse::<i64>().ok()?;
        number.clear();
        saw_unit = true;
        total = total.saturating_add(match character {
            'h' => amount * 3_600_000,
            'm' => amount * 60_000,
            's' => amount * 1_000,
            _ => return None,
        });
    }
    if !number.is_empty() {
        total = total.saturating_add(number.parse::<i64>().ok()? * 1_000);
    }
    saw_unit.then_some(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::ManualClock;
    use crate::mode::{Objective, OnBudgetEnd, PriceCeiling};
    use crate::store::default_db_path;
    use std::path::PathBuf;

    fn temp_path(name: &str) -> PathBuf {
        let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp");
        std::fs::create_dir_all(&directory).expect("test tmp");
        directory.join(format!("state-{name}-{}.db", std::process::id()))
    }

    fn config(extra: &str) -> Config {
        Config::parse(&format!(
            r#"
[router]
default_mode = "low"

[modes.low]
monthly_budget = 10.0

[providers.acme]
base_url = "http://127.0.0.1:9/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
limits = {{ rpm = 20, rpd = 50, monthly = 2000 }}
{extra}
"#
        ))
        .expect("config")
    }

    fn state(name: &str, config: &Config, clock: Arc<dyn Clock>) -> RuntimeState {
        let path = temp_path(name);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
        RuntimeState::open(&path, config, clock).expect("state")
    }

    #[test]
    fn breaker_opens_after_five_errors_and_half_opens() {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let state = state("breaker", &config(""), clock.clone());
        for _ in 0..4 {
            state.observe_failure("acme", "m", FailureKind::Server, Some(500), None, None);
        }
        assert!(state.breaker_exclusion("acme", "m").is_none());
        state.observe_failure("acme", "m", FailureKind::Server, Some(500), None, None);
        assert!(state.breaker_exclusion("acme", "m").is_some());

        clock.advance_secs(31);
        assert_eq!(
            state.breaker_view("acme", "m").state,
            BreakerState::HalfOpen
        );
        assert!(state.breaker_exclusion("acme", "m").is_none());

        state.observe_success("acme", "m", 200, None);
        assert_eq!(state.breaker_view("acme", "m").state, BreakerState::Closed);
    }

    #[test]
    fn quota_windows_increment_and_reset() {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let state = state("quota", &config(""), clock.clone());
        state.take_quota("acme");
        state.take_quota("acme");
        assert!(state.quota_exclusion("acme").is_none());
        let rows = state.quota_snapshot();
        let rpm = rows
            .iter()
            .find(|(_, kind, _)| *kind == QuotaKind::Rpm)
            .expect("rpm");
        assert_eq!(rpm.2.used, 2);

        clock.advance_secs(61);
        state.take_quota("acme");
        let rows = state.quota_snapshot();
        let rpm = rows
            .iter()
            .find(|(_, kind, _)| *kind == QuotaKind::Rpm)
            .expect("rpm");
        assert_eq!(rpm.2.used, 1);
    }

    #[test]
    fn a_metered_monthly_pool_is_scarcer_than_a_daily_or_unbounded_pool() {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let config = Config::parse(
            r#"
[providers.monthly]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }
limits = { monthly = 200 }

[providers.daily]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }
limits = { rpd = 100 }

[providers.free]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }
"#,
        )
        .expect("config");
        let state = state("scarcity", &config, clock.clone());
        let monthly = state.scarcity("monthly");
        let daily = state.scarcity("daily");
        let free = state.scarcity("free");
        assert!(free > daily, "{free} > {daily}");
        assert!(daily > monthly, "{daily} > {monthly}");

        // 20% remaining is the knee: below it the term falls faster.
        for _ in 0..160 {
            state.take_quota("monthly");
        }
        let at_twenty = state.scarcity("monthly");
        state.take_quota("monthly");
        let below_twenty = state.scarcity("monthly");
        assert!(
            at_twenty > below_twenty * 2.0,
            "{at_twenty} vs {below_twenty}"
        );
    }

    #[test]
    fn learned_429_outranks_the_estimate() {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let state = state("learned", &config(""), clock.clone());
        state.observe_failure(
            "acme",
            "m",
            FailureKind::RateLimit,
            Some(429),
            None,
            Some(Duration::from_secs(42)),
        );
        assert!(state.quota_exclusion("acme").is_some());
        clock.advance_secs(43);
        assert!(state.quota_exclusion("acme").is_none());
    }

    #[test]
    fn spend_rolls_up_per_mode_and_provider() {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let state = state("spend", &config(""), clock.clone());
        state.charge_spend("low", "acme", 0.25, 0.0);
        state.charge_spend("low", "other", 0.5, 0.1);
        assert!((state.month_spent("low", &month_period(clock.now_ms())) - 0.75).abs() < 1e-9);
        assert_eq!(state.spend_snapshot().len(), 2);
    }

    #[test]
    fn budget_exclusion_uses_worst_case() {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let state = state("budget", &config(""), clock.clone());
        let mode = Mode {
            id: "low".to_owned(),
            label: "Low".to_owned(),
            max_price: PriceCeiling {
                input: 1.0,
                output: 2.0,
            },
            max_request_cost: Some(0.02),
            monthly_budget: 0.5,
            min_quality: 0.0,
            unknown_quality: crate::mode::UnknownQuality::Allow,
            objective: Objective::Cost,
            on_budget_end: OnBudgetEnd::Fail,
        };
        state.charge_spend("low", "acme", 0.5, 0.0);
        assert!(
            state
                .admission_exclusion("acme", "m", Some(&mode), 0.01)
                .expect("excluded")
                .contains("budget exhausted")
        );
    }

    #[test]
    fn durations_parse_from_reset_headers() {
        assert_eq!(parse_duration("42"), Some(42_000));
        assert_eq!(parse_duration("42s"), Some(42_000));
        assert_eq!(parse_duration("1m30s"), Some(90_000));
        assert_eq!(parse_duration("2h"), Some(7_200_000));
        assert_eq!(parse_duration("nonsense"), None);
    }

    #[test]
    fn default_db_path_is_under_the_state_dir() {
        let path = default_db_path();
        assert!(path.ends_with("lanemux.db"));
    }

    #[test]
    fn restart_preserves_quota_and_spend() {
        let path = temp_path("restart");
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
        let clock = Arc::new(ManualClock::new(1_000_000)) as Arc<dyn Clock>;
        let config = config("");
        {
            let state = RuntimeState::open(&path, &config, clock.clone()).expect("state");
            state.take_quota("acme");
            state.charge_spend("low", "acme", 0.125, 0.025);
            state.flush();
        }
        {
            let state = RuntimeState::open(&path, &config, clock).expect("reopen");
            let rpm = state
                .quota_snapshot()
                .into_iter()
                .find(|(_, kind, _)| *kind == QuotaKind::Rpm)
                .expect("rpm");
            assert_eq!(rpm.2.used, 1);
            let spend = state.spend_snapshot();
            assert_eq!(spend.len(), 1);
            assert!((spend[0].3.usd - 0.125).abs() < 1e-9);
            assert!((spend[0].3.estimated_usd - 0.025).abs() < 1e-9);
        }
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
