//! `lanemux.toml` loading, preset merging and credential resolution.
//!
//! Configuration is read once at startup. Every credential reference is
//! resolved here, not on the request path.

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use serde::Deserialize;

use crate::compression::{Compression, CompressionConfig};
use crate::mode::{Mode, Objective, OnBudgetEnd, PriceCeiling, UnknownQuality};
use crate::model::Pricing;
use crate::presets::{self, PresetAuth, PresetFree};
use crate::pricing::PricePreference;
use crate::secret::{SecretError, SecretRef};
use crate::spec::{AuthStrategy, FreeRule, HeaderLimits, Limits, ProviderPricing, ProviderSpec};

pub const DEFAULT_PORT: u16 = 8787;
pub const DEFAULT_BIND: &str = "127.0.0.1";
pub const DEFAULT_HEDGE_AFTER_MS: u64 = 900;
pub const DEFAULT_MAX_ATTEMPTS: u32 = 3;
pub const DEFAULT_STICKY_TTL_MINUTES: u64 = 30;
pub const DEFAULT_MODE: &str = "low";

#[derive(Debug, Clone)]
pub struct Config {
    pub server: ServerConfig,
    pub router: RouterConfig,
    pub modes: Vec<Mode>,
    pub providers: Vec<ProviderSpec>,
    pub quality: HashMap<String, f64>,
    /// `[quality.models]`: explicit per-model overrides, keyed by model id.
    pub quality_models: HashMap<String, f64>,
    /// `[responses] wrapper_tags`: model-family wrapper tags to strip.
    pub response_wrappers: Vec<String>,
    /// `[compression]`: the master kill switch and the rewrite guardrails.
    pub compression: CompressionConfig,
    /// `[notify]`: whether a provider credential rejection raises a desktop
    /// notification. The WARN is unconditional.
    pub notify: NotifyConfig,
    /// `[dashboard]`: refresh interval and feed depth for `lanemux dashboard`.
    pub dashboard: DashboardConfig,
    /// Global `[pricing.override]`, keyed by model id or `provider/model`.
    /// Values are USD per token by the time they reach this map.
    pub pricing_overrides: HashMap<String, Pricing>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthMode {
    /// Every request must carry `Authorization: Bearer $LANEMUX_KEY`.
    #[default]
    Bearer,
    /// Loopback trust mode: no credential required. Only legal with a
    /// loopback bind, and requests carrying an `Origin` header are refused.
    None,
}

impl AuthMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Bearer => "bearer",
            Self::None => "none",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub port: u16,
    pub bind: String,
    pub auth: AuthMode,
}

impl ServerConfig {
    /// `auth = "none"` is only safe on a loopback address. This is a hard
    /// error, not a warning: a keyless gateway reachable from another host is
    /// an open proxy.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.auth == AuthMode::None && !is_loopback_bind(&self.bind) {
            return Err(ConfigError::Invalid(format!(
                "server.auth = \"none\" requires a loopback server.bind (got `{}`); \
                 auth = \"none\" must never listen beyond this machine — use bind = \
                 \"127.0.0.1\", \"::1\" or \"localhost\", or set server.auth = \"bearer\"",
                self.bind
            )));
        }
        Ok(())
    }
}

/// Whether `bind` names a loopback address only. Host names other than
/// `localhost` are deliberately not trusted here: they could resolve
/// elsewhere at bind time.
pub fn is_loopback_bind(bind: &str) -> bool {
    let trimmed = bind.trim();
    if trimmed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let without_brackets = trimmed
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(trimmed);
    without_brackets
        .parse::<std::net::IpAddr>()
        .is_ok_and(|address| address.is_loopback())
}

#[derive(Debug, Clone)]
pub struct RouterConfig {
    pub hedge_after_ms: u64,
    pub max_attempts: u32,
    pub sticky_ttl_minutes: u64,
    pub default_mode: String,
    /// Penalise metered pools by how soon their tightest window runs out.
    pub scarcity: bool,
    /// How much the scarcity term may reduce a score (0..1).
    pub scarcity_weight: f64,
    /// Prefer reasoning-capable models for arithmetic/comparison requests.
    pub numeric_heuristic: bool,
    /// Metered provider/model ids (or glob patterns like `opencode-go/*`)
    /// admitted in `free` mode even though their provider is metered/quota-limited.
    /// Default empty: no metered models are admitted in free mode.
    pub free_metered_allow: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct NotifyConfig {
    pub provider_rejected: bool,
}

impl Default for NotifyConfig {
    fn default() -> Self {
        Self {
            provider_rejected: true,
        }
    }
}

/// `[dashboard]`: the terminal view's refresh cadence and feed depth. The
/// defaults make `lanemux dashboard` usable with no config at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DashboardConfig {
    pub interval_ms: u64,
    pub history: usize,
}

pub const DEFAULT_DASHBOARD_INTERVAL_MS: u64 = 500;
pub const DEFAULT_DASHBOARD_HISTORY: usize = 50;

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            interval_ms: DEFAULT_DASHBOARD_INTERVAL_MS,
            history: DEFAULT_DASHBOARD_HISTORY,
        }
    }
}

impl Config {
    /// Load a file and apply `LANEMUX_*` overrides.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let mut config = Self::parse(&text)?;
        config.apply_env()?;
        Ok(config)
    }

    /// Parse configuration text. Used by tests and by `load`.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let document: toml::Value = toml::from_str(text)?;

        let server = match document.get("server") {
            Some(value) => value
                .clone()
                .try_into::<RawServer>()
                .map_err(|err| ConfigError::Invalid(format!("invalid `[server]` table: {err}")))?,
            None => RawServer::default(),
        };
        let auth = match server.auth.as_deref() {
            None => AuthMode::Bearer,
            Some("bearer") => AuthMode::Bearer,
            Some("none") => AuthMode::None,
            Some(other) => {
                return Err(ConfigError::Invalid(format!(
                    "server.auth must be \"bearer\" or \"none\" (got `{other}`)"
                )));
            }
        };
        let server_config = ServerConfig {
            port: server.port,
            bind: server.bind,
            auth,
        };
        server_config.validate()?;

        let mut router = match document.get("router") {
            Some(value) => value
                .clone()
                .try_into::<RawRouter>()
                .map_err(|err| ConfigError::Invalid(format!("invalid `[router]` table: {err}")))?,
            None => RawRouter::default(),
        };

        // `caveman` is no longer a mode. A stale config must keep working, so
        // fall back to `free` with one WARN instead of refusing to start.
        if is_legacy_caveman_mode(&router.default_mode) {
            let name = router.default_mode.clone();
            tracing::warn!(
                default_mode = %name,
                "router.default_mode = \"{name}\" is no longer a mode; compression moved to \
                 the global `[compression]` table and the default mode falls back to \"free\""
            );
            router.default_mode = "free".to_owned();
        }

        let modes = parse_modes(document.get("modes"))?;
        if !modes.iter().any(|mode| mode.id == router.default_mode) {
            return Err(ConfigError::UnknownDefaultMode {
                name: router.default_mode,
                available: modes
                    .iter()
                    .map(|mode| mode.id.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            });
        }

        let (quality, quality_models) = parse_quality(document.get("quality"))?;
        let response_wrappers = parse_responses(document.get("responses"))?;

        let providers = parse_providers(document.get("providers"))?;
        let pricing_overrides = parse_pricing_overrides(document.get("pricing"))?;
        let compression = parse_compression(document.get("compression"))?;
        let notify = parse_notify(document.get("notify"))?;
        let dashboard = parse_dashboard(document.get("dashboard"))?;

        let scarcity = match router.scarcity.as_deref() {
            None => true,
            Some("on") => true,
            Some("off") => false,
            Some(other) => {
                return Err(ConfigError::Invalid(format!(
                    "router.scarcity must be \"on\" or \"off\" (got `{other}`)"
                )));
            }
        };
        let scarcity_weight = router.scarcity_weight.unwrap_or(0.90);
        if !scarcity_weight.is_finite() || !(0.0..=1.0).contains(&scarcity_weight) {
            return Err(ConfigError::Invalid(format!(
                "router.scarcity_weight must be between 0.0 and 1.0 (got {scarcity_weight})"
            )));
        }

        let free_metered_allow = match router.free_metered_allow {
            Some(values) => values
                .into_iter()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .collect::<Vec<_>>(),
            None => crate::router::default_free_metered_allow(),
        };

        Ok(Self {
            server: server_config,
            router: RouterConfig {
                hedge_after_ms: router.hedge_after_ms,
                max_attempts: router.max_attempts,
                sticky_ttl_minutes: router.sticky_ttl_minutes,
                default_mode: router.default_mode,
                scarcity,
                scarcity_weight,
                numeric_heuristic: router.numeric_heuristic.unwrap_or(true),
                free_metered_allow,
            },
            modes,
            providers,
            quality,
            quality_models,
            response_wrappers,
            compression,
            notify,
            dashboard,
            pricing_overrides,
        })
    }

    pub fn apply_env(&mut self) -> Result<(), ConfigError> {
        if let Some(value) = env_optional("LANEMUX_PORT")? {
            self.server.port = value.parse::<u16>().map_err(|err| {
                ConfigError::Invalid(format!("LANEMUX_PORT must be a port number: {err}"))
            })?;
        }
        if let Some(value) = env_optional("LANEMUX_BIND")? {
            self.server.bind = value;
            self.server.validate()?;
        }
        if let Some(value) = env_optional("LANEMUX_DEFAULT_MODE")? {
            if is_legacy_caveman_mode(&value) {
                tracing::warn!(
                    default_mode = %value,
                    "LANEMUX_DEFAULT_MODE = \"{value}\" is no longer a mode; compression moved \
                     to the global `[compression]` table and the default mode falls back to \"free\""
                );
                self.router.default_mode = "free".to_owned();
            } else {
                if !self.modes.iter().any(|mode| mode.id == value) {
                    return Err(ConfigError::UnknownDefaultMode {
                        name: value,
                        available: self
                            .modes
                            .iter()
                            .map(|mode| mode.id.as_str())
                            .collect::<Vec<_>>()
                            .join(", "),
                    });
                }
                self.router.default_mode = value;
            }
        }
        Ok(())
    }

    pub fn mode(&self, id: &str) -> Option<&Mode> {
        self.modes.iter().find(|mode| mode.id == id)
    }
}

fn env_optional(name: &str) -> Result<Option<String>, ConfigError> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(value)),
        Ok(_) => Ok(None),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::Invalid(format!(
            "environment variable `{name}` is not valid Unicode"
        ))),
    }
}

/// Resolve the config path: explicit flag, `LANEMUX_CONFIG`, project file,
/// then the user config directory.
pub fn resolve_config_path(explicit: Option<PathBuf>) -> Result<PathBuf, ConfigError> {
    if let Some(path) = explicit {
        return Ok(path);
    }
    if let Ok(value) = env::var("LANEMUX_CONFIG") {
        if !value.trim().is_empty() {
            return Ok(PathBuf::from(value));
        }
    }

    let mut searched = Vec::new();
    if let Ok(cwd) = env::current_dir() {
        let project = cwd.join("lanemux.toml");
        if project.is_file() {
            return Ok(project);
        }
        searched.push(project.display().to_string());
    }

    if let Some(config_home) = user_config_dir() {
        let user = config_home.join("lanemux").join("lanemux.toml");
        if user.is_file() {
            return Ok(user);
        }
        searched.push(user.display().to_string());
    }

    Err(ConfigError::NotFound {
        searched: searched.join(", "),
    })
}

fn user_config_dir() -> Option<PathBuf> {
    if let Some(xdg) = env::var_os("XDG_CONFIG_HOME") {
        return Some(PathBuf::from(xdg));
    }
    env::var_os("HOME").map(|home| PathBuf::from(home).join(".config"))
}

fn parse_providers(value: Option<&toml::Value>) -> Result<Vec<ProviderSpec>, ConfigError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    match value {
        toml::Value::Table(table) => {
            let mut providers = Vec::with_capacity(table.len());
            for (id, block) in table {
                let raw = raw_provider(id, block)?;
                if let Some(spec) = build_provider(raw, Some(id))? {
                    providers.push(spec);
                }
            }
            Ok(providers)
        }
        toml::Value::Array(items) => {
            let mut providers = Vec::with_capacity(items.len());
            for (index, block) in items.iter().enumerate() {
                let raw = block.clone().try_into::<RawProvider>().map_err(|err| {
                    ConfigError::Invalid(format!("invalid provider at index {index}: {err}"))
                })?;
                if let Some(spec) = build_provider(raw, None)? {
                    providers.push(spec);
                }
            }
            Ok(providers)
        }
        _ => Err(ConfigError::Invalid(
            "`providers` must be a table (`[providers.<id>]`) or an array (`[[providers]]`)"
                .to_owned(),
        )),
    }
}

fn raw_provider(id: &str, value: &toml::Value) -> Result<RawProvider, ConfigError> {
    value
        .clone()
        .try_into::<RawProvider>()
        .map_err(|err| ConfigError::Invalid(format!("invalid provider `{id}`: {err}")))
}

fn build_provider(
    raw: RawProvider,
    table_id: Option<&str>,
) -> Result<Option<ProviderSpec>, ConfigError> {
    if raw.enabled == Some(false) {
        return Ok(None);
    }

    let direct_token_fallback = raw.direct_token_fallback.unwrap_or(false);
    // Which preset-defined fields this block states itself. Everything else
    // comes from the preset; a field the preset gained after the block was
    // written is added here, and explicitly stated values are never touched.
    let mut stated = presets::StatedFields::default();
    if raw.base_url.is_some() {
        stated.insert("base_url");
    }
    if raw.auth.is_some() || raw.key.is_some() {
        stated.insert("auth");
    }
    if raw.free.is_some() {
        stated.insert("free");
    }
    if raw.limits.is_some() {
        stated.insert("limits");
    }
    if raw.pricing.is_some() {
        stated.insert("pricing");
    }
    if raw.metered.is_some() {
        stated.insert("metered");
    }
    // A generated block materializes the preset's fields instead of keeping a
    // `preset` reference. The table id is the remaining evidence of which
    // preset it came from, so an old generated config reconciles just like an
    // explicit `preset = "..."` one. Explicit values still win.
    let preset = match raw.preset.as_deref() {
        Some(name) => Some(
            presets::get(name).ok_or_else(|| ConfigError::UnknownPreset {
                name: name.to_owned(),
                available: presets::names().collect::<Vec<_>>().join(", "),
            })?,
        ),
        None => table_id.or(raw.id.as_deref()).and_then(presets::get),
    };
    // A preset may declare the "zero price, finite allowance" shape; an
    // explicit `metered` in the provider block always wins.
    let metered = raw
        .metered
        .unwrap_or_else(|| preset.is_some_and(|preset| preset.metered));

    if let (Some(table), Some(explicit)) = (table_id, raw.id.as_deref()) {
        if table != explicit {
            return Err(ConfigError::Invalid(format!(
                "provider table `{table}` declares a different id `{explicit}`"
            )));
        }
    }

    let id = raw
        .id
        .clone()
        .or_else(|| table_id.map(str::to_owned))
        .or_else(|| preset.map(|preset| preset.name.to_owned()))
        .ok_or_else(|| {
            ConfigError::Invalid(
                "provider needs an id (use `[providers.<id>]` or `id = \"...\"`)".to_owned(),
            )
        })?;

    // Effective for this process immediately, but the file is not rewritten on
    // load; `init` is the writer.
    if let Some(preset) = preset {
        for addition in presets::additions(preset, &stated) {
            tracing::info!("{}", addition.log_line(&id));
        }
    }

    let base_url = raw
        .base_url
        .clone()
        .or_else(|| preset.map(|preset| preset.base_url.to_owned()))
        .ok_or_else(|| {
            ConfigError::Invalid(format!(
                "provider `{id}` needs `base_url` or a known `preset`"
            ))
        })?;
    validate_base_url(&id, &base_url)?;
    let base_url = base_url.trim_end_matches('/').to_owned();

    let auth = match (raw.auth, raw.key) {
        (Some(_), Some(_)) => {
            return Err(ConfigError::Invalid(format!(
                "provider `{id}` sets both `key` and `auth`; choose one"
            )));
        }
        (Some(auth_config), None) => auth_config.into_strategy(&id)?,
        (None, Some(key)) => {
            AuthStrategy::Bearer(
                SecretRef::parse(&key).map_err(|source| ConfigError::Secret {
                    provider: id.clone(),
                    field: "key".to_owned(),
                    source,
                })?,
            )
        }
        (None, None) => match preset.map(|preset| preset.auth) {
            Some(PresetAuth::None) | None => AuthStrategy::None,
            Some(PresetAuth::Env(variable)) => {
                let reference = SecretRef::parse(&format!("env:{variable}")).map_err(|source| {
                    ConfigError::Secret {
                        provider: id.clone(),
                        field: "preset auth".to_owned(),
                        source,
                    }
                })?;
                AuthStrategy::Bearer(reference)
            }
            Some(PresetAuth::Header { header, env }) => {
                let reference = SecretRef::parse(&format!("env:{env}")).map_err(|source| {
                    ConfigError::Secret {
                        provider: id.clone(),
                        field: "preset auth".to_owned(),
                        source,
                    }
                })?;
                single_header_strategy(&id, header, reference)?
            }
            Some(PresetAuth::GitHubCopilot) => {
                let token = SecretRef::parse("gh:cli").map_err(|source| ConfigError::Secret {
                    provider: id.clone(),
                    field: "preset auth".to_owned(),
                    source,
                })?;
                AuthStrategy::GitHubCopilot { token }
            }
        },
    };

    if direct_token_fallback && !matches!(&auth, AuthStrategy::GitHubCopilot { .. }) {
        return Err(ConfigError::Invalid(format!(
            "provider `{id}` sets direct_token_fallback but its auth is not `github_copilot`"
        )));
    }

    let free = match raw.free {
        Some(free) => free.into_rule(),
        None => preset
            .map(|preset| match preset.free {
                PresetFree::PricingZero => FreeRule::PricingZero,
                PresetFree::All => FreeRule::All,
                PresetFree::Allow(models) => {
                    FreeRule::Allow(models.iter().map(|model| (*model).to_owned()).collect())
                }
                PresetFree::None => FreeRule::None,
            })
            .unwrap_or(FreeRule::None),
    };

    let had_explicit_pricing = raw.pricing.is_some();
    let mut pricing = preset
        .map(|preset| ProviderPricing {
            preference: preset.pricing,
            overrides: HashMap::new(),
        })
        .unwrap_or_default();

    if let Some(raw_pricing) = raw.pricing {
        if let Some(source) = raw_pricing.source {
            pricing.preference = PricePreference::parse(&source).ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "provider `{id}`: unknown pricing source `{source}`; \
                     use provider, models_dev, all_free or none"
                ))
            })?;
        }
        for (model, point) in raw_pricing.overrides {
            if !point.input.is_finite() || point.input < 0.0 {
                return Err(ConfigError::Invalid(format!(
                    "provider `{id}`: pricing.override.{model}.input must be finite and \
                     non-negative"
                )));
            }
            if !point.output.is_finite() || point.output < 0.0 {
                return Err(ConfigError::Invalid(format!(
                    "provider `{id}`: pricing.override.{model}.output must be finite and \
                     non-negative"
                )));
            }
            pricing.overrides.insert(
                model,
                Pricing {
                    prompt: point.input / 1_000_000.0,
                    completion: point.output / 1_000_000.0,
                },
            );
        }
    }

    // A provider whose free rule says "everything is free" must not be
    // discarded for having an unknown price. That is the local-runtime case.
    if free == FreeRule::All && !had_explicit_pricing {
        pricing.preference = PricePreference::AllFree;
    }

    let mut limits = preset
        .map(|preset| Limits {
            rpm: preset.limits.rpm,
            rpd: preset.limits.rpd,
            monthly: preset.limits.monthly,
            reset: None,
            headers: HeaderLimits::default(),
        })
        .unwrap_or_default();

    if let Some(raw_limits) = raw.limits {
        if raw_limits.rpm.is_some() {
            limits.rpm = raw_limits.rpm;
        }
        if raw_limits.rpd.is_some() {
            limits.rpd = raw_limits.rpd;
        }
        if raw_limits.monthly.is_some() {
            limits.monthly = raw_limits.monthly;
        }
        if raw_limits.reset.is_some() {
            limits.reset = raw_limits.reset;
        }
        if let Some(headers) = raw_limits.headers {
            if headers.remaining.is_some() {
                limits.headers.remaining = headers.remaining;
            }
            if headers.reset.is_some() {
                limits.headers.reset = headers.reset;
            }
        }
    }

    let mut headers = HeaderMap::new();
    if let Some(raw_headers) = raw.headers {
        for (name, value) in raw_headers {
            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
                ConfigError::Invalid(format!(
                    "provider `{id}` has an invalid header name `{name}`: {err}"
                ))
            })?;
            let header_value = HeaderValue::from_str(&value).map_err(|err| {
                ConfigError::Invalid(format!(
                    "provider `{id}` has an invalid value for header `{name}`: {err}"
                ))
            })?;
            headers.insert(header_name, header_value);
        }
    }

    let mut manual_models = Vec::new();
    let mut raw_manual = raw.manual_models;
    raw_manual.extend(raw.models);
    for entry in raw_manual {
        manual_models.push(parse_manual_model(&id, entry)?);
    }

    Ok(Some(ProviderSpec {
        id,
        base_url,
        auth,
        free,
        limits,
        headers,
        pricing,
        metered,
        direct_token_fallback,
        manual_models,
    }))
}

fn parse_manual_model(
    provider: &str,
    raw: RawManualModel,
) -> Result<crate::spec::ManualModelSpec, ConfigError> {
    let spec = match raw {
        RawManualModel::Id(id) => RawManualModelSpec {
            id,
            ..Default::default()
        },
        RawManualModel::Spec(spec) => spec,
    };

    let id = spec.id.trim().to_owned();
    if id.is_empty() {
        return Err(ConfigError::Invalid(format!(
            "provider `{provider}` has a manual model with an empty id"
        )));
    }

    let mut aliases = Vec::new();
    for alias in spec.aliases {
        let alias = alias.trim().to_owned();
        if alias.is_empty() {
            return Err(ConfigError::Invalid(format!(
                "provider `{provider}` manual model `{id}` has an empty alias"
            )));
        }
        if alias == id {
            return Err(ConfigError::Invalid(format!(
                "provider `{provider}` manual model `{id}` repeats the id as an alias"
            )));
        }
        if aliases.iter().any(|existing: &String| existing == &alias) {
            return Err(ConfigError::Invalid(format!(
                "provider `{provider}` manual model `{id}` has a duplicate alias `{alias}`"
            )));
        }
        aliases.push(alias);
    }

    let pricing = match spec.pricing {
        Some(point) => {
            if !point.input.is_finite() || point.input < 0.0 {
                return Err(ConfigError::Invalid(format!(
                    "provider `{provider}` manual model `{id}`: pricing.input must be finite and non-negative"
                )));
            }
            if !point.output.is_finite() || point.output < 0.0 {
                return Err(ConfigError::Invalid(format!(
                    "provider `{provider}` manual model `{id}`: pricing.output must be finite and non-negative"
                )));
            }
            Some(crate::model::Pricing {
                prompt: point.input / 1_000_000.0,
                completion: point.output / 1_000_000.0,
            })
        }
        None => None,
    };

    let mut supported_parameters = spec
        .supported_parameters
        .into_iter()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>();
    supported_parameters.sort();
    supported_parameters.dedup();

    let mut capabilities =
        crate::model::Capabilities::from_supported_parameters(&supported_parameters);
    if spec.tools == Some(true) {
        capabilities.tools = true;
    }
    if spec.vision == Some(true) {
        capabilities.vision = true;
    }
    if spec.json_schema == Some(true) {
        capabilities.json_schema = true;
    }
    // Explicit false overrides are respected.
    if spec.tools == Some(false) {
        capabilities.tools = false;
    }
    if spec.vision == Some(false) {
        capabilities.vision = false;
    }
    if spec.json_schema == Some(false) {
        capabilities.json_schema = false;
    }

    let model = crate::model::UpstreamModel {
        id: id.clone(),
        family: None,
        context_length: spec.context_length,
        max_output_tokens: spec.max_output_tokens,
        text_output: spec.text_output.unwrap_or(true),
        pricing,
        supported_parameters,
        capabilities,
    };

    Ok(crate::spec::ManualModelSpec { model, aliases })
}

fn validate_base_url(id: &str, value: &str) -> Result<(), ConfigError> {
    let url = url::Url::parse(value).map_err(|err| {
        ConfigError::Invalid(format!("provider `{id}` has an invalid base_url: {err}"))
    })?;
    match url.scheme() {
        "http" | "https" | "stdio" => Ok(()),
        scheme => Err(ConfigError::Invalid(format!(
            "provider `{id}` uses unsupported scheme `{scheme}`; expected http, https or stdio"
        ))),
    }
}

#[derive(Debug, Deserialize)]
#[serde(default)]
struct RawServer {
    port: u16,
    bind: String,
    auth: Option<String>,
}

impl Default for RawServer {
    fn default() -> Self {
        Self {
            port: DEFAULT_PORT,
            bind: DEFAULT_BIND.to_owned(),
            auth: None,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawRouter {
    hedge_after_ms: u64,
    max_attempts: u32,
    sticky_ttl_minutes: u64,
    default_mode: String,
    scarcity: Option<String>,
    scarcity_weight: Option<f64>,
    numeric_heuristic: Option<bool>,
    /// Provider/model ids or glob patterns admitted in `free` mode despite
    /// a metered provider (e.g. `"opencode-go/model-id"`, `"opencode-go/*"`).
    /// Omitted = owner-confirmed defaults. Explicit empty list = allow none.
    #[serde(default)]
    free_metered_allow: Option<Vec<String>>,
}

impl Default for RawRouter {
    fn default() -> Self {
        Self {
            hedge_after_ms: DEFAULT_HEDGE_AFTER_MS,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            sticky_ttl_minutes: DEFAULT_STICKY_TTL_MINUTES,
            default_mode: DEFAULT_MODE.to_owned(),
            scarcity: None,
            scarcity_weight: None,
            numeric_heuristic: None,
            free_metered_allow: None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawMode {
    label: Option<String>,
    max_price: Option<RawPriceCeiling>,
    max_request_cost: Option<RawMaxRequestCost>,
    monthly_budget: Option<f64>,
    min_quality: Option<f64>,
    unknown_quality: Option<String>,
    objective: Option<String>,
    on_budget_end: Option<String>,
    /// Removed in M14. Kept in the raw schema only so a stale mode block still
    /// loads; the value is ignored and warned about once per config.
    compression: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawPriceCeiling {
    input: Option<f64>,
    output: Option<f64>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawMaxRequestCost {
    Number(f64),
    Text(String),
}

impl RawMode {
    fn into_mode(self, id: &str, base: Mode) -> Result<Mode, ConfigError> {
        validate_mode_id(id)?;

        let max_price = match self.max_price {
            Some(price) => {
                let input = price.input.unwrap_or(base.max_price.input);
                let output = price.output.unwrap_or(base.max_price.output);
                validate_price(id, "max_price.input", input)?;
                validate_price(id, "max_price.output", output)?;
                PriceCeiling { input, output }
            }
            None => base.max_price,
        };

        let max_request_cost = match self.max_request_cost {
            Some(cost) => parse_max_request_cost(id, cost)?,
            None => base.max_request_cost,
        };

        let monthly_budget = self.monthly_budget.unwrap_or(base.monthly_budget);
        validate_price(id, "monthly_budget", monthly_budget)?;

        let min_quality = self.min_quality.unwrap_or(base.min_quality);
        if !min_quality.is_finite() || !(0.0..=1.0).contains(&min_quality) {
            return Err(ConfigError::Invalid(format!(
                "mode `{id}`: min_quality must be between 0.0 and 1.0 (got {min_quality})"
            )));
        }

        let unknown_quality = match self.unknown_quality.as_deref() {
            None => base.unknown_quality,
            Some(value) => UnknownQuality::parse(value).ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "mode `{id}`: unknown unknown_quality `{value}`; use allow or strict"
                ))
            })?,
        };

        let objective = match self.objective {
            Some(value) => Objective::parse(&value).ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "mode `{id}`: unknown objective `{value}`; use quality, cost or value"
                ))
            })?,
            None => base.objective,
        };

        let on_budget_end = match self.on_budget_end {
            Some(value) => OnBudgetEnd::parse(&value).ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "mode `{id}`: unknown on_budget_end `{value}`; use degrade or fail"
                ))
            })?,
            None => base.on_budget_end,
        };

        let label = match self.label {
            Some(label) if !label.trim().is_empty() => label,
            Some(_) => {
                return Err(ConfigError::Invalid(format!(
                    "mode `{id}`: label must not be empty"
                )));
            }
            None => base.label,
        };

        Ok(Mode {
            id: id.to_owned(),
            label,
            max_price,
            max_request_cost,
            monthly_budget,
            min_quality,
            unknown_quality,
            objective,
            on_budget_end,
        })
    }
}

fn parse_modes(value: Option<&toml::Value>) -> Result<Vec<Mode>, ConfigError> {
    let mut modes = vec![Mode::free(), Mode::low(), Mode::best()];
    let Some(value) = value else {
        return Ok(modes);
    };

    let table = value.as_table().ok_or_else(|| {
        ConfigError::Invalid("`modes` must be a table of `[modes.<id>]` blocks".to_owned())
    })?;

    let mut legacy_compression = false;
    for (id, block) in table {
        let raw = block
            .clone()
            .try_into::<RawMode>()
            .map_err(|err| ConfigError::Invalid(format!("invalid mode `{id}`: {err}")))?;

        // `caveman` was a built-in mode; a stale block for it must not make
        // the gateway refuse to start or resurrect the id.
        if is_legacy_caveman_mode(id) {
            tracing::warn!(
                mode = %id,
                "`[modes.{id}]` is no longer a mode; ignoring the block and using the \
                 global `[compression]` table instead"
            );
            continue;
        }

        if raw.compression.is_some() {
            legacy_compression = true;
        }

        if let Some(index) = modes.iter().position(|mode| mode.id == *id) {
            let base = modes[index].clone();
            modes[index] = raw.into_mode(id, base)?;
        } else {
            modes.push(raw.into_mode(id, Mode::default_for(id))?);
        }
    }

    if legacy_compression {
        tracing::warn!(
            "a `[modes.*]` block sets `compression`; that field moved to the global \
             `[compression]` table and is ignored"
        );
    }

    Ok(modes)
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawCompression {
    enabled: Option<bool>,
    mode: Option<String>,
    min_saving: Option<f64>,
    compress_system: Option<bool>,
    terse_directive: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawResponses {
    #[serde(alias = "wrappers")]
    wrapper_tags: Option<Vec<String>>,
}

fn parse_responses(value: Option<&toml::Value>) -> Result<Vec<String>, ConfigError> {
    let Some(value) = value else {
        return Ok(crate::response::default_tags());
    };
    let raw: RawResponses = value
        .clone()
        .try_into()
        .map_err(|err| ConfigError::Invalid(format!("invalid `[responses]` table: {err}")))?;
    let Some(tags) = raw.wrapper_tags else {
        return Ok(crate::response::default_tags());
    };
    let mut cleaned = Vec::new();
    for tag in tags {
        let tag = tag.trim().trim_start_matches('<').trim_end_matches('>');
        let tag = tag.trim_start_matches('/').trim();
        if tag.is_empty() {
            return Err(ConfigError::Invalid(
                "responses.wrapper_tags entries must not be empty".to_owned(),
            ));
        }
        if !tag.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | '.')
        }) {
            return Err(ConfigError::Invalid(format!(
                "responses.wrapper_tags `{tag}` may only contain letters, digits, `_`, `-` and `.`"
            )));
        }
        let tag = tag.to_ascii_lowercase();
        if !cleaned.contains(&tag) {
            cleaned.push(tag);
        }
    }
    Ok(cleaned)
}

type QualityMaps = (HashMap<String, f64>, HashMap<String, f64>);

fn parse_quality(value: Option<&toml::Value>) -> Result<QualityMaps, ConfigError> {
    let mut families = HashMap::new();
    let mut models = HashMap::new();
    let Some(value) = value else {
        return Ok((families, models));
    };
    let table = value
        .as_table()
        .ok_or_else(|| ConfigError::Invalid("`[quality]` must be a table".to_owned()))?;
    for (key, entry) in table {
        if key == "models" {
            let model_table = entry.as_table().ok_or_else(|| {
                ConfigError::Invalid("`[quality.models]` must be a table".to_owned())
            })?;
            for (model, score) in model_table {
                let score = quality_number(score).ok_or_else(|| {
                    ConfigError::Invalid(format!("quality.models.{model} must be a number"))
                })?;
                validate_quality_score(&format!("quality.models.{model}"), score)?;
                if model.trim().is_empty() {
                    return Err(ConfigError::Invalid(
                        "`[quality.models]` keys must not be empty".to_owned(),
                    ));
                }
                models.insert(model.trim().to_ascii_lowercase(), score);
            }
            continue;
        }
        let score = quality_number(entry)
            .ok_or_else(|| ConfigError::Invalid(format!("quality.{key} must be a number")))?;
        validate_quality_score(&format!("quality.{key}"), score)?;
        if key.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "`[quality]` family names must not be empty".to_owned(),
            ));
        }
        families.insert(key.trim().to_ascii_lowercase(), score);
    }
    Ok((families, models))
}

fn quality_number(value: &toml::Value) -> Option<f64> {
    value
        .as_float()
        .or_else(|| value.as_integer().map(|number| number as f64))
}

fn validate_quality_score(field: &str, score: f64) -> Result<(), ConfigError> {
    if !score.is_finite() || !(0.0..=1.0).contains(&score) {
        return Err(ConfigError::Invalid(format!(
            "quality `{field}` must be between 0.0 and 1.0 (got {score})"
        )));
    }
    Ok(())
}

fn parse_compression(value: Option<&toml::Value>) -> Result<CompressionConfig, ConfigError> {
    let mut config = CompressionConfig::default();
    if let Some(value) = value {
        let raw: RawCompression = value
            .clone()
            .try_into()
            .map_err(|err| ConfigError::Invalid(format!("invalid `[compression]` table: {err}")))?;
        if let Some(enabled) = raw.enabled {
            config.enabled = enabled;
        }
        if let Some(mode) = raw.mode {
            config.mode = Compression::parse(&mode).ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "compression.mode must be none, caveman, terse or caveman+terse (got `{mode}`)"
                ))
            })?;
        }
        if let Some(min_saving) = raw.min_saving {
            if !min_saving.is_finite() || !(0.0..=1.0).contains(&min_saving) {
                return Err(ConfigError::Invalid(format!(
                    "compression.min_saving must be between 0.0 and 1.0 (got {min_saving})"
                )));
            }
            config.min_saving = min_saving;
        }
        if let Some(compress_system) = raw.compress_system {
            config.compress_system = compress_system;
        }
        if let Some(directive) = raw.terse_directive {
            if directive.trim().is_empty() {
                return Err(ConfigError::Invalid(
                    "compression.terse_directive must not be empty".to_owned(),
                ));
            }
            config.terse_directive = directive;
        }
    }
    if config.compress_system {
        tracing::warn!(
            "compression.compress_system = true: rewriting system prompts can remove the \
             force of an instruction"
        );
    }
    Ok(config)
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawNotify {
    provider_rejected: Option<bool>,
}

fn parse_notify(value: Option<&toml::Value>) -> Result<NotifyConfig, ConfigError> {
    let mut config = NotifyConfig::default();
    if let Some(value) = value {
        let raw: RawNotify = value
            .clone()
            .try_into()
            .map_err(|err| ConfigError::Invalid(format!("invalid `[notify]` table: {err}")))?;
        if let Some(enabled) = raw.provider_rejected {
            config.provider_rejected = enabled;
        }
    }
    Ok(config)
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawDashboard {
    interval_ms: Option<u64>,
    history: Option<usize>,
}

fn parse_dashboard(value: Option<&toml::Value>) -> Result<DashboardConfig, ConfigError> {
    let mut config = DashboardConfig::default();
    let Some(value) = value else {
        return Ok(config);
    };
    let raw: RawDashboard = value
        .clone()
        .try_into()
        .map_err(|err| ConfigError::Invalid(format!("invalid `[dashboard]` table: {err}")))?;
    if let Some(interval_ms) = raw.interval_ms {
        if interval_ms < 100 {
            return Err(ConfigError::Invalid(format!(
                "dashboard.interval_ms must be at least 100 (got {interval_ms}); a faster poll \
                 would spend more time polling than serving"
            )));
        }
        config.interval_ms = interval_ms;
    }
    if let Some(history) = raw.history {
        config.history = history.clamp(1, 1_000);
    }
    Ok(config)
}

/// `caveman` (and its class-derived ids) used to be a built-in mode.
fn is_legacy_caveman_mode(id: &str) -> bool {
    let id = id.trim();
    id == "caveman" || id.starts_with("caveman-")
}

fn validate_mode_id(id: &str) -> Result<(), ConfigError> {
    let trimmed = id.trim();
    if trimmed.is_empty() {
        return Err(ConfigError::Invalid("mode id must not be empty".to_owned()));
    }
    if trimmed == "auto" {
        return Err(ConfigError::Invalid(
            "`auto` is reserved for the default mode; choose another mode id".to_owned(),
        ));
    }
    if trimmed.contains('/') || trimmed.chars().any(char::is_whitespace) {
        return Err(ConfigError::Invalid(format!(
            "mode id `{id}` must not contain `/` or whitespace"
        )));
    }
    Ok(())
}

fn validate_price(id: &str, field: &str, value: f64) -> Result<(), ConfigError> {
    if !value.is_finite() || value < 0.0 {
        return Err(ConfigError::Invalid(format!(
            "mode `{id}`: {field} must be finite and non-negative (got {value})"
        )));
    }
    Ok(())
}

fn parse_max_request_cost(id: &str, value: RawMaxRequestCost) -> Result<Option<f64>, ConfigError> {
    let parsed = match value {
        RawMaxRequestCost::Number(number) => Some(number),
        RawMaxRequestCost::Text(text) => match text.trim() {
            "unlimited" | "none" | "infinite" => None,
            other => Some(other.parse::<f64>().map_err(|err| {
                ConfigError::Invalid(format!(
                    "mode `{id}`: max_request_cost must be a number or `unlimited`: {err}"
                ))
            })?),
        },
    };

    if let Some(value) = parsed {
        validate_price(id, "max_request_cost", value)?;
    }
    Ok(parsed)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum RawManualModel {
    Id(String),
    Spec(RawManualModelSpec),
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawManualModelSpec {
    id: String,
    #[serde(default)]
    aliases: Vec<String>,
    context_length: Option<u64>,
    max_output_tokens: Option<u64>,
    /// Defaults to true when omitted.
    text_output: Option<bool>,
    /// USD per million tokens, like `[pricing.override]`.
    pricing: Option<RawPricePoint>,
    #[serde(default)]
    supported_parameters: Vec<String>,
    tools: Option<bool>,
    vision: Option<bool>,
    json_schema: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
struct RawProvider {
    id: Option<String>,
    preset: Option<String>,
    base_url: Option<String>,
    key: Option<String>,
    auth: Option<RawAuth>,
    free: Option<RawFree>,
    limits: Option<RawLimits>,
    headers: Option<BTreeMap<String, String>>,
    pricing: Option<RawProviderPricing>,
    enabled: Option<bool>,
    /// Zero price per token, but a finite allowance. Defaults to the preset's
    /// value; only the Copilot preset sets it.
    metered: Option<bool>,
    /// GitHub Copilot only, default false. Never read from the environment.
    direct_token_fallback: Option<bool>,
    /// Models declared in config so they exist in the local catalog even when
    /// provider /models sync does not return them. Merged safely; sync never
    /// drops them.
    #[serde(default)]
    manual_models: Vec<RawManualModel>,
    /// Back-compat alias: `models = [...]` is accepted the same as
    /// `manual_models = [...]`.
    #[serde(default)]
    models: Vec<RawManualModel>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawProviderPricing {
    source: Option<String>,
    /// `pricing = { override = { "model" = { input = ..., output = ... } } }`.
    #[serde(rename = "override")]
    overrides: BTreeMap<String, RawPricePoint>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
struct RawPricePoint {
    input: f64,
    output: f64,
}

/// Parse the global `[pricing.override]` table. Values are USD per million
/// tokens in configuration, because that is how humans quote prices and how
/// models.dev publishes them; the store keeps USD per token.
fn parse_pricing_overrides(
    value: Option<&toml::Value>,
) -> Result<HashMap<String, Pricing>, ConfigError> {
    let Some(value) = value else {
        return Ok(HashMap::new());
    };
    let Some(overrides) = value.get("override") else {
        return Ok(HashMap::new());
    };
    let table = overrides.as_table().ok_or_else(|| {
        ConfigError::Invalid("`[pricing.override]` must be a table of model prices".to_owned())
    })?;

    let mut parsed = HashMap::with_capacity(table.len());
    for (key, block) in table {
        let point: RawPricePoint = block.clone().try_into().map_err(|error| {
            ConfigError::Invalid(format!(
                "pricing.override.{key} must be {{ input = ..., output = ... }}: {error}"
            ))
        })?;
        if !point.input.is_finite() || point.input < 0.0 {
            return Err(ConfigError::Invalid(format!(
                "pricing.override.{key}.input must be finite and non-negative"
            )));
        }
        if !point.output.is_finite() || point.output < 0.0 {
            return Err(ConfigError::Invalid(format!(
                "pricing.override.{key}.output must be finite and non-negative"
            )));
        }
        parsed.insert(
            key.clone(),
            Pricing {
                prompt: point.input / 1_000_000.0,
                completion: point.output / 1_000_000.0,
            },
        );
    }
    Ok(parsed)
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RawAuth {
    None,
    Bearer {
        key: String,
    },
    Header {
        #[serde(default)]
        headers: BTreeMap<String, String>,
        /// Shorthand for a single header: `{ type = "header", header = "...",
        /// key = "env:..." }`.
        #[serde(default)]
        header: Option<String>,
        #[serde(default)]
        key: Option<String>,
    },
    GithubCopilot {
        token: String,
    },
}

impl RawAuth {
    fn into_strategy(self, provider: &str) -> Result<AuthStrategy, ConfigError> {
        match self {
            Self::None => Ok(AuthStrategy::None),
            Self::Bearer { key } => {
                let reference = SecretRef::parse(&key).map_err(|source| ConfigError::Secret {
                    provider: provider.to_owned(),
                    field: "auth.key".to_owned(),
                    source,
                })?;
                Ok(AuthStrategy::Bearer(reference))
            }
            Self::Header {
                headers,
                header,
                key,
            } => match (headers.is_empty(), header, key) {
                (false, None, None) => {
                    let mut map = HeaderMap::new();
                    for (name, value) in headers {
                        let header_name =
                            HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
                                ConfigError::Invalid(format!(
                                    "provider `{provider}` has an invalid header name `{name}`: {err}"
                                ))
                            })?;
                        let reference =
                            SecretRef::parse(&value).map_err(|source| ConfigError::Secret {
                                provider: provider.to_owned(),
                                field: format!("auth.headers.{name}"),
                                source,
                            })?;
                        let header_value =
                            HeaderValue::from_str(reference.expose()).map_err(|err| {
                                ConfigError::Invalid(format!(
                                    "provider `{provider}` has an invalid value for header \
                                     `{name}`: {err}"
                                ))
                            })?;
                        map.insert(header_name, header_value);
                    }
                    Ok(AuthStrategy::Header(map))
                }
                (true, Some(header), Some(key)) => {
                    let reference =
                        SecretRef::parse(&key).map_err(|source| ConfigError::Secret {
                            provider: provider.to_owned(),
                            field: "auth.key".to_owned(),
                            source,
                        })?;
                    single_header_strategy(provider, &header, reference)
                }
                (true, None, None) => Err(ConfigError::Invalid(format!(
                    "provider `{provider}` uses auth.type=header but sets no headers"
                ))),
                _ => Err(ConfigError::Invalid(format!(
                    "provider `{provider}` must set either `headers` or `header` + `key`, not both"
                ))),
            },
            Self::GithubCopilot { token } => {
                let reference = SecretRef::parse(&token).map_err(|source| ConfigError::Secret {
                    provider: provider.to_owned(),
                    field: "auth.token".to_owned(),
                    source,
                })?;
                Ok(AuthStrategy::GitHubCopilot { token: reference })
            }
        }
    }
}

/// A single credential header (`x-api-key`) is a common enough shape that it
/// gets a one-line form; presets use this instead of spelling out a map.
fn single_header_strategy(
    provider: &str,
    header: &str,
    reference: SecretRef,
) -> Result<AuthStrategy, ConfigError> {
    let header_name = HeaderName::from_bytes(header.as_bytes()).map_err(|err| {
        ConfigError::Invalid(format!(
            "provider `{provider}` has an invalid header name `{header}`: {err}"
        ))
    })?;
    let header_value = HeaderValue::from_str(reference.expose()).map_err(|err| {
        ConfigError::Invalid(format!(
            "provider `{provider}` has an invalid value for header `{header}`: {err}"
        ))
    })?;
    let mut map = HeaderMap::new();
    map.insert(header_name, header_value);
    Ok(AuthStrategy::Header(map))
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RawFree {
    PricingZero,
    IdSuffix { value: String },
    Allow { models: Vec<String> },
    All,
    None,
}

impl RawFree {
    fn into_rule(self) -> FreeRule {
        match self {
            Self::PricingZero => FreeRule::PricingZero,
            Self::IdSuffix { value } => FreeRule::IdSuffix(value),
            Self::Allow { models } => FreeRule::Allow(models),
            Self::All => FreeRule::All,
            Self::None => FreeRule::None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawLimits {
    rpm: Option<u32>,
    rpd: Option<u32>,
    monthly: Option<u32>,
    reset: Option<String>,
    headers: Option<RawHeaderLimits>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawHeaderLimits {
    remaining: Option<String>,
    reset: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to read config `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("invalid TOML: {0}")]
    Toml(#[from] toml::de::Error),

    #[error("invalid config: {0}")]
    Invalid(String),

    #[error("unknown preset `{name}`; available presets: {available}")]
    UnknownPreset { name: String, available: String },

    #[error("unknown default_mode `{name}`; available modes: {available}")]
    UnknownDefaultMode { name: String, available: String },

    #[error("provider `{provider}` (`{field}`): {source}")]
    Secret {
        provider: String,
        field: String,
        #[source]
        source: SecretError,
    },

    #[error(
        "no lanemux config found (looked at {searched}); create one from examples/lanemux.example.toml"
    )]
    NotFound { searched: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_and_array_provider_forms_parse() {
        let table = Config::parse(
            r#"
            [providers.local]
            base_url = "http://127.0.0.1:9999/v1"
            auth = { type = "none" }
            free = { kind = "all" }
            "#,
        )
        .expect("table form");
        assert_eq!(table.providers.len(), 1);
        assert_eq!(table.providers[0].id, "local");
        assert_eq!(table.providers[0].free, FreeRule::All);

        let array = Config::parse(
            r#"
            [[providers]]
            id = "one"
            base_url = "http://127.0.0.1:9999/v1"
            auth = { type = "none" }
            free = { kind = "id_suffix", value = ":free" }
            "#,
        )
        .expect("array form");
        assert_eq!(array.providers.len(), 1);
        assert_eq!(
            array.providers[0].free,
            FreeRule::IdSuffix(":free".to_owned())
        );
    }

    #[test]
    fn preset_fills_base_url_auth_free_and_limits() {
        let config = Config::parse(
            r#"
            [providers.local]
            preset = "ollama"
            "#,
        )
        .expect("preset");
        let provider = &config.providers[0];
        assert_eq!(provider.base_url, "http://127.0.0.1:11434/v1");
        assert!(matches!(provider.auth, AuthStrategy::None));
        assert_eq!(provider.free, FreeRule::All);
        assert!(provider.limits.rpm.is_none());
    }

    #[test]
    fn user_fields_override_a_preset() {
        let config = Config::parse(
            r#"
            [providers.mine]
            preset = "groq"
            base_url = "http://127.0.0.1:9999/v1"
            auth = { type = "none" }
            free = { kind = "allow", models = ["a"] }
            limits = { rpm = 1, rpd = 2 }
            "#,
        )
        .expect("merged preset");
        let provider = &config.providers[0];
        assert_eq!(provider.id, "mine");
        assert_eq!(provider.base_url, "http://127.0.0.1:9999/v1");
        assert!(matches!(provider.auth, AuthStrategy::None));
        assert_eq!(provider.free, FreeRule::Allow(vec!["a".to_owned()]));
        assert_eq!(provider.limits.rpm, Some(1));
        assert_eq!(provider.limits.rpd, Some(2));
    }

    #[test]
    fn preset_credential_is_resolved_at_load() {
        let error = Config::parse(
            r#"
            [providers.groq]
            preset = "groq"
            "#,
        )
        .expect_err("test environments do not have GROQ_API_KEY");
        match error {
            ConfigError::Secret { source, .. } => {
                assert!(matches!(source, SecretError::MissingEnv { .. }));
            }
            other => panic!("expected a missing env error, got {other:?}"),
        }
    }

    #[test]
    fn opencode_presets_resolve_to_x_api_key_header_auth() {
        // SAFETY: this test is the only one that reads or writes this variable.
        unsafe { std::env::set_var("OPENCODE_API_KEY", "zen-test-secret-abcd") };
        let config = Config::parse(
            r#"
            [providers.opencode]
            preset = "opencode"

            [providers.opencode-go]
            preset = "opencode-go"
            "#,
        );
        unsafe { std::env::remove_var("OPENCODE_API_KEY") };
        let config = config.expect("both zen presets load");
        assert_eq!(config.providers.len(), 2);
        for provider in &config.providers {
            assert_eq!(provider.base_url, "https://opencode.ai/zen/v1");
            match &provider.auth {
                AuthStrategy::Header(headers) => {
                    assert_eq!(headers.len(), 1);
                    let value = headers.get("x-api-key").expect("x-api-key header");
                    assert_eq!(value.to_str().unwrap(), "zen-test-secret-abcd");
                    assert!(headers.get("authorization").is_none());
                }
                other => panic!("{} must use header auth, got {other:?}", provider.id),
            }
        }
    }

    #[test]
    fn header_auth_shorthand_parses_and_rejects_mixed_forms() {
        // SAFETY: unique variable name used only by this test.
        unsafe { std::env::set_var("LANEMUX_M9A_HEADER_KEY", "header-test-secret") };
        let config = Config::parse(
            r#"
            [providers.zen]
            base_url = "https://opencode.ai/zen/v1"
            auth = { type = "header", header = "x-api-key", key = "env:LANEMUX_M9A_HEADER_KEY" }
            "#,
        );
        unsafe { std::env::remove_var("LANEMUX_M9A_HEADER_KEY") };
        let config = config.expect("header shorthand");
        match &config.providers[0].auth {
            AuthStrategy::Header(headers) => {
                assert_eq!(
                    headers.get("x-api-key").expect("header").to_str().unwrap(),
                    "header-test-secret"
                );
            }
            other => panic!("expected header auth, got {other:?}"),
        }

        let mixed = Config::parse(
            r#"
            [providers.zen]
            base_url = "https://opencode.ai/zen/v1"
            auth = { type = "header", headers = { "x-api-key" = "env:NOPE" }, header = "x-api-key", key = "env:NOPE" }
            "#,
        );
        assert!(mixed.is_err(), "mixing headers with header+key must fail");
    }

    #[test]
    fn literal_key_is_rejected_with_the_documented_fix() {
        let error = Config::parse(
            r#"
            [providers.openrouter]
            base_url = "https://openrouter.ai/api/v1"
            auth = { type = "bearer", key = "sk-or-v1-literal-secret" }
            free = { kind = "pricing_zero" }
            "#,
        )
        .expect_err("literal keys must be rejected");

        let message = error.to_string();
        assert!(message.contains("literal secret"), "{message}");
        assert!(message.contains("lanemux providers add"), "{message}");
        assert!(!message.contains("sk-or-v1-literal-secret"), "{message}");
    }

    #[test]
    fn server_auth_none_is_loopback_only() {
        let none = Config::parse(
            r#"
            [server]
            bind = "127.0.0.1"
            auth = "none"
            "#,
        )
        .expect("none on loopback");
        assert_eq!(none.server.auth, AuthMode::None);

        for loopback in ["localhost", "::1", "[::1]", "127.0.0.2"] {
            Config::parse(&format!(
                "[server]\nbind = \"{loopback}\"\nauth = \"none\"\n"
            ))
            .unwrap_or_else(|error| panic!("{loopback} must be accepted: {error}"));
        }

        let error = Config::parse(
            r#"
            [server]
            bind = "0.0.0.0"
            auth = "none"
            "#,
        )
        .expect_err("none beyond loopback must be refused");
        let message = error.to_string();
        assert!(message.contains("loopback"), "{message}");
        assert!(message.contains("0.0.0.0"), "{message}");
    }

    #[test]
    fn server_auth_rejects_unknown_values() {
        let error = Config::parse(
            r#"
            [server]
            auth = "public"
            "#,
        )
        .expect_err("unknown auth must be refused");
        assert!(error.to_string().contains("server.auth"), "{error}");
    }

    #[test]
    fn server_auth_bearer_remains_default_and_allows_any_bind() {
        let config = Config::parse("[server]\nbind = \"0.0.0.0\"\n").expect("bearer may bind wide");
        assert_eq!(config.server.auth, AuthMode::Bearer);
    }

    #[test]
    fn defaults_match_the_documented_values() {
        let config = Config::parse("").expect("empty config");
        assert_eq!(config.server.port, 8787);
        assert_eq!(config.server.bind, "127.0.0.1");
        assert_eq!(config.server.auth, AuthMode::Bearer);
        assert_eq!(config.router.hedge_after_ms, 900);
        assert_eq!(config.router.max_attempts, 3);
        assert_eq!(config.router.sticky_ttl_minutes, 30);
        assert_eq!(config.router.default_mode, "low");
        assert!(config.providers.is_empty());

        let free = config.mode("free").expect("built-in free mode");
        assert_eq!(free.label, "Free");
        assert_eq!(free.max_request_cost, Some(0.0));
        assert_eq!(free.monthly_budget, 0.0);
        assert_eq!(free.objective, Objective::Quality);
        assert_eq!(free.on_budget_end, OnBudgetEnd::Fail);

        let low = config.mode("low").expect("built-in low mode");
        assert_eq!(low.max_price.input, 0.50);
        assert_eq!(low.max_price.output, 1.50);
        assert_eq!(low.max_request_cost, Some(0.02));
        assert_eq!(low.min_quality, 0.55);
        assert_eq!(low.unknown_quality, UnknownQuality::Allow);
        assert_eq!(low.objective, Objective::Cost);
        assert_eq!(low.on_budget_end, OnBudgetEnd::Degrade);
    }

    #[test]
    fn custom_modes_merge_with_builtins_and_extend_the_list() {
        let config = Config::parse(
            r#"
            [router]
            default_mode = "balanced"

            [modes.balanced]
            label = "Balanced"
            max_price = { input = 2.0, output = 6.0 }
            max_request_cost = 0.10
            monthly_budget = 25.0
            min_quality = 0.7
            objective = "value"
            on_budget_end = "degrade"

            [modes.free]
            max_request_cost = "unlimited"
            "#,
        )
        .expect("modes");

        assert_eq!(config.router.default_mode, "balanced");
        assert!(config.mode("free").is_some());
        assert!(config.mode("low").is_some());
        let balanced = config.mode("balanced").expect("balanced");
        assert_eq!(balanced.label, "Balanced");
        assert_eq!(balanced.max_price.input, 2.0);
        assert_eq!(balanced.max_request_cost, Some(0.10));
        assert_eq!(balanced.monthly_budget, 25.0);
        assert_eq!(balanced.min_quality, 0.7);
        assert_eq!(balanced.objective, Objective::Value);
        // The built-in free block is merged, not replaced.
        assert_eq!(config.mode("free").expect("free").max_request_cost, None);
    }

    #[test]
    fn unknown_default_mode_is_rejected() {
        let error = Config::parse(
            r#"
            [router]
            default_mode = "missing"
            "#,
        )
        .expect_err("unknown default mode");
        let message = error.to_string();
        assert!(message.contains("missing"), "{message}");
        assert!(message.contains("free"), "{message}");
        assert!(message.contains("low"), "{message}");
    }

    #[test]
    fn auto_is_reserved_as_a_mode_id() {
        let error = Config::parse(
            r#"
            [modes.auto]
            label = "nope"
            "#,
        )
        .expect_err("auto is reserved");
        assert!(error.to_string().contains("reserved"), "{error}");
    }

    #[test]
    fn old_max_cost_is_rejected() {
        let error = Config::parse(
            r#"
            [router]
            max_cost = 0.0
            "#,
        )
        .expect_err("max_cost was replaced by modes");
        assert!(error.to_string().contains("max_cost"), "{error}");
    }

    #[test]
    fn integer_mode_numbers_are_accepted() {
        let config = Config::parse(
            r#"
            [modes.free]
            max_price = { input = 0, output = 0 }
            max_request_cost = 0
            monthly_budget = 0
            min_quality = 0
            "#,
        )
        .expect("TOML integers are valid numbers");
        assert_eq!(
            config.mode("free").expect("free").max_request_cost,
            Some(0.0)
        );
    }

    #[test]
    fn example_config_parses() {
        let example = include_str!("../examples/lanemux.example.toml");
        let config = Config::parse(example).expect("example config");
        assert!(config.mode("free").is_some());
        assert!(config.mode("low").is_some());
        assert!(config.mode("best").is_some());
    }

    #[test]
    fn quality_table_is_loaded() {
        let config = Config::parse(
            r#"
            [quality]
            "glm" = 0.88
            "qwen" = 0.80
            "#,
        )
        .expect("quality");
        assert_eq!(config.quality.get("glm"), Some(&0.88));
        assert_eq!(config.quality.len(), 2);
    }

    #[test]
    fn per_model_quality_and_router_policy_parse() {
        let config = Config::parse(
            r#"
            [quality]
            "glm" = 0.88

            [quality.models]
            "gpt-4o-2024-05-13" = 0.40

            [router]
            scarcity = "off"
            scarcity_weight = 0.4
            numeric_heuristic = false

            [responses]
            wrapper_tags = ["<final_answer>", "answer"]
            "#,
        )
        .expect("quality models and policy");
        assert_eq!(config.quality_models.get("gpt-4o-2024-05-13"), Some(&0.40));
        assert!(!config.router.scarcity);
        assert_eq!(config.router.scarcity_weight, 0.4);
        assert!(!config.router.numeric_heuristic);
        assert_eq!(config.response_wrappers, vec!["final_answer", "answer"]);

        let config = Config::parse(
            r#"
            [modes.low]
            unknown_quality = "strict"
            "#,
        )
        .expect("strict unknown policy");
        assert_eq!(
            config.mode("low").expect("low").unknown_quality,
            UnknownQuality::Strict
        );
        assert_eq!(
            Config::parse("").expect("defaults").router.scarcity_weight,
            0.90
        );
    }

    #[test]
    fn unknown_quality_policy_is_validated() {
        let error = Config::parse(
            r#"
            [modes.low]
            unknown_quality = "sometimes"
            "#,
        )
        .expect_err("unknown_quality must be allow or strict");
        assert!(error.to_string().contains("unknown_quality"), "{error}");
    }

    #[test]
    fn quality_and_policy_bounds_are_validated() {
        let error = Config::parse(
            r#"
            [router]
            scarcity = "sometimes"
            "#,
        )
        .expect_err("scarcity must be on or off");
        assert!(error.to_string().contains("scarcity"), "{error}");

        let error = Config::parse(
            r#"
            [quality.models]
            "gpt-4o" = 1.5
            "#,
        )
        .expect_err("quality must be bounded");
        assert!(error.to_string().contains("between 0.0 and 1.0"), "{error}");
    }

    #[test]
    fn pricing_preferences_and_overrides_parse() {
        let config = Config::parse(
            r#"
[router]
default_mode = "free"

[pricing.override]
"vendor/model" = { input = 0.5, output = 1.5 }

[providers.acme]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "none" }
pricing = { source = "models_dev", override = { "local-model" = { input = 1.0, output = 2.0 } } }
"#,
        )
        .expect("pricing config");

        let override_price = config
            .pricing_overrides
            .get("vendor/model")
            .expect("global override");
        assert!((override_price.prompt - 0.0000005).abs() < 1e-12);
        assert!((override_price.completion - 0.0000015).abs() < 1e-12);

        let provider = &config.providers[0];
        assert_eq!(
            provider.pricing.preference,
            crate::pricing::PricePreference::ModelsDev
        );
        let local = provider
            .pricing
            .overrides
            .get("local-model")
            .expect("provider override");
        assert!((local.prompt - 0.000001).abs() < 1e-12);
    }

    #[test]
    fn a_local_provider_with_all_free_gets_zero_prices() {
        let config = Config::parse(
            r#"
[router]
default_mode = "free"

[providers.local]
base_url = "http://127.0.0.1:11434/v1"
auth = { type = "none" }
free = { kind = "all" }
"#,
        )
        .expect("local config");
        assert_eq!(
            config.providers[0].pricing.preference,
            crate::pricing::PricePreference::AllFree
        );
    }

    #[test]
    fn unknown_pricing_source_is_rejected() {
        let error = Config::parse(
            r#"
[providers.acme]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
pricing = { source = "carrier-pigeon" }
"#,
        )
        .expect_err("unknown pricing source");
        assert!(error.to_string().contains("carrier-pigeon"), "{error}");
    }

    #[test]
    fn notify_defaults_on_and_can_be_turned_off() {
        let config = Config::parse("").expect("defaults");
        assert!(config.notify.provider_rejected);

        let off = Config::parse(
            r#"
            [notify]
            provider_rejected = false
            "#,
        )
        .expect("notify off");
        assert!(!off.notify.provider_rejected);
    }

    #[test]
    fn unknown_preset_lists_the_alternatives() {
        let error = Config::parse(
            r#"
            [providers.x]
            preset = "does-not-exist"
            "#,
        )
        .expect_err("unknown preset");
        let message = error.to_string();
        assert!(message.contains("openrouter"), "{message}");
    }

    #[test]
    fn a_stale_caveman_default_mode_falls_back_to_free() {
        let config = Config::parse(
            r#"
            [router]
            default_mode = "caveman"
            "#,
        )
        .expect("stale caveman default still loads");
        assert!(config.mode("caveman").is_none());
        assert_eq!(config.router.default_mode, "free");
    }

    #[test]
    fn compression_is_global_and_the_master_switch_defaults_on() {
        let config = Config::parse(
            r#"
            [compression]
            mode = "caveman+terse"
            "#,
        )
        .expect("global compression");
        assert_eq!(config.compression.mode, Compression::CavemanTerse);
        assert!(config.compression.enabled);
        assert!(!config.compression.compress_system);

        let off = Config::parse(
            r#"
            [compression]
            enabled = false
            min_saving = 0.25
            compress_system = false
            terse_directive = "Be brief."
            "#,
        )
        .expect("compression switch");
        assert!(!off.compression.enabled);
        assert_eq!(off.compression.min_saving, 0.25);
        assert_eq!(off.compression.terse_directive, "Be brief.");

        let error = Config::parse(
            r#"
            [compression]
            mode = "shrink"
            "#,
        )
        .expect_err("unknown compression mode");
        assert!(error.to_string().contains("shrink"), "{error}");
    }

    #[test]
    fn a_per_mode_compression_field_is_ignored_without_failing_the_load() {
        let config = Config::parse(
            r#"
            [modes.low]
            compression = "caveman"
            "#,
        )
        .expect("legacy per-mode compression still loads");
        assert_eq!(config.compression.mode, Compression::Caveman);
    }
}
