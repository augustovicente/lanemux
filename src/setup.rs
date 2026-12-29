//! `lanemux init`, `doctor` and `admit`.
//!
//! Setup is a reconciler, not a generator: every source is read-only, every
//! credential is displayed masked, and every write is compared first. The
//! whole module is injectable (home, env, commands, HTTP, clock) so the test
//! suite can exercise the owner's machine shape without touching it.

use std::collections::HashMap;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use futures_util::future::join_all;
use serde_json::{Value, json};
use tokio::time::timeout;

use crate::admission::{AdmissionOptions, Evidence};
use crate::catalog;
use crate::clock::{Clock, SystemClock};
use crate::config::{AuthMode, Config};
use crate::pricing::{PriceBook, PricePreference};
use crate::provider::{ChatRequest, HttpProvider, Provider, UnavailableProvider, UpstreamError};
use crate::router::{OpenState, Router};
use crate::secret::Secret;
use crate::spec::{AuthStrategy, FreeRule, Limits, ProviderSpec};
use crate::store;

pub const DEFAULT_CONFIG_RELATIVE: &str = ".config/lanemux/lanemux.toml";
pub const KEYCHAIN_PREFIX: &str = "lanemux/";
/// Keychain service holding the local client key (`lanemux key`).
pub const CLIENT_KEY_SERVICE: &str = "lanemux/client";
/// Environment variable every client sends as `Authorization: Bearer ...`.
pub const CLIENT_KEY_ENV: &str = "LANEMUX_KEY";
/// A LaunchAgent inherits a minimal PATH, so the service definition sets one.
/// Homebrew comes first: that is where `gh` lives on Apple Silicon.
pub const SERVICE_PATH_BASE: &str =
    "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
const VERIFY_TIMEOUT: Duration = Duration::from_secs(8);
const LOCAL_PROBE_TIMEOUT: Duration = Duration::from_millis(1_200);
const DOCTOR_HEALTH_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone)]
pub struct CommandOutput {
    pub status: i32,
    pub stdout: String,
    pub stderr: String,
}

impl CommandOutput {
    pub fn success(&self) -> bool {
        self.status == 0
    }
}

/// All external processes go through this seam. Tests record calls instead of
/// running `gh`, `security`, `launchctl` or `systemctl`.
pub trait CommandRunner: Send + Sync {
    fn run(
        &self,
        program: &str,
        args: &[String],
        stdin: Option<&str>,
    ) -> Result<CommandOutput, String>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ProcessRunner;

impl CommandRunner for ProcessRunner {
    fn run(
        &self,
        program: &str,
        args: &[String],
        stdin: Option<&str>,
    ) -> Result<CommandOutput, String> {
        let mut command = Command::new(program);
        command.args(args);
        if stdin.is_some() {
            command.stdin(std::process::Stdio::piped());
        }
        command.stdout(std::process::Stdio::piped());
        command.stderr(std::process::Stdio::piped());
        let mut child = command.spawn().map_err(|error| error.to_string())?;
        if let Some(input) = stdin {
            use std::io::Write;
            if let Some(mut pipe) = child.stdin.take() {
                let _ = pipe.write_all(input.as_bytes());
            }
        }
        let output = child
            .wait_with_output()
            .map_err(|error| error.to_string())?;
        Ok(CommandOutput {
            status: output.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&output.stdout).trim().to_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        })
    }
}

#[derive(Clone)]
pub struct SetupEnv {
    pub home: PathBuf,
    pub env: HashMap<String, String>,
    pub runner: Arc<dyn CommandRunner>,
    pub client: reqwest::Client,
    pub clock: Arc<dyn Clock>,
    /// Provider base URL overrides, primarily for tests.
    pub base_urls: HashMap<String, String>,
    /// Local runtime base URLs (`/v1`), primarily for tests.
    pub local_urls: HashMap<String, String>,
    /// Run `gh`, `security`, `launchctl`, `systemctl`. False in tests.
    pub commands_enabled: bool,
    pub interactive: bool,
    pub lanemux_bin: PathBuf,
    pub config_path: PathBuf,
    pub state_dir: PathBuf,
}

impl SetupEnv {
    pub fn production() -> Self {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        let env = std::env::vars().collect::<HashMap<_, _>>();
        let config_path = std::env::var_os("LANEMUX_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(DEFAULT_CONFIG_RELATIVE));
        let state_dir = store::state_dir();
        let lanemux_bin = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("lanemux"));
        Self {
            home,
            env,
            runner: Arc::new(ProcessRunner),
            client: crate::provider::build_client().expect("building the setup HTTP client"),
            clock: Arc::new(SystemClock),
            base_urls: HashMap::new(),
            local_urls: default_local_urls(),
            commands_enabled: true,
            interactive: std::io::stdin().is_terminal(),
            lanemux_bin,
            config_path,
            state_dir,
        }
    }

    pub fn db_path(&self) -> PathBuf {
        self.state_dir.join("lanemux.db")
    }

    fn env_value(&self, name: &str) -> Option<&str> {
        self.env
            .get(name)
            .map(String::as_str)
            .filter(|value| !value.trim().is_empty())
    }

    fn command(&self, program: &str, args: &[String]) -> Result<CommandOutput, String> {
        if !self.commands_enabled {
            return Ok(CommandOutput {
                status: 1,
                stdout: String::new(),
                stderr: "commands disabled".to_owned(),
            });
        }
        self.runner.run(program, args, None)
    }

    #[cfg_attr(target_os = "macos", allow(dead_code))]
    fn command_with_stdin(
        &self,
        program: &str,
        args: &[String],
        stdin: &str,
    ) -> Result<CommandOutput, String> {
        if !self.commands_enabled {
            return Ok(CommandOutput {
                status: 1,
                stdout: String::new(),
                stderr: "commands disabled".to_owned(),
            });
        }
        self.runner.run(program, args, Some(stdin))
    }
}

fn default_local_urls() -> HashMap<String, String> {
    [
        ("ollama", "http://127.0.0.1:11434/v1"),
        ("lmstudio", "http://127.0.0.1:1234/v1"),
        ("vllm", "http://127.0.0.1:8000/v1"),
        ("llamacpp", "http://127.0.0.1:8080/v1"),
    ]
    .into_iter()
    .map(|(name, url)| (name.to_owned(), url.to_owned()))
    .collect()
}

// ---- detection ----------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppleHealth {
    pub available: bool,
    pub reason: Option<String>,
    pub message: Option<String>,
}

impl AppleHealth {
    pub fn describe(&self) -> String {
        if self.available {
            return "available".to_owned();
        }
        let reason = self.reason.as_deref().unwrap_or("unknown");
        match &self.message {
            Some(message) => format!("unavailable ({reason}: {message})"),
            None => format!("unavailable ({reason})"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetectedAuth {
    Bearer,
    /// A single credential header, e.g. `x-api-key` for OpenCode Zen.
    Header(&'static str),
    GitHubCopilot,
    None,
}

#[derive(Clone)]
pub struct DetectedProvider {
    pub id: String,
    pub base_url: String,
    pub source: String,
    pub auth: DetectedAuth,
    pub secret: Option<Secret>,
    pub free: FreeRule,
    pub limits: Limits,
    pub pricing: PricePreference,
    /// Zero price per token, but a finite allowance (the Copilot preset).
    pub metered: bool,
    pub preset: Option<String>,
}

impl std::fmt::Debug for DetectedProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DetectedProvider")
            .field("id", &self.id)
            .field("base_url", &self.base_url)
            .field("source", &self.source)
            .field("auth", &self.auth)
            .field("secret", &self.secret.as_ref().map(|_| "<redacted>"))
            .field("free", &self.free)
            .field("limits", &self.limits)
            .field("pricing", &self.pricing)
            .field("metered", &self.metered)
            .field("preset", &self.preset)
            .finish()
    }
}

impl DetectedProvider {
    pub fn masked_key(&self) -> Option<String> {
        self.secret.as_ref().map(|secret| mask_key(secret.expose()))
    }
}

/// Always show only the last four characters, and never the whole value.
pub fn mask_key(value: &str) -> String {
    let trimmed = value.trim();
    let characters = trimmed.chars().collect::<Vec<_>>();
    if characters.len() <= 4 {
        "****".to_owned()
    } else {
        let tail = characters[characters.len() - 4..]
            .iter()
            .collect::<String>();
        format!("…{tail}")
    }
}

#[derive(Debug, Default)]
pub struct DetectReport {
    pub providers: Vec<DetectedProvider>,
    pub notes: Vec<String>,
}

pub async fn detect(env: &SetupEnv, filter: &[String]) -> DetectReport {
    let mut report = DetectReport::default();
    let opencode_urls = read_opencode_providers(env, &mut report.notes);

    report
        .providers
        .extend(detect_auth_store(env, &mut report.notes));
    for provider in detect_env(env, &mut report.notes) {
        report
            .providers
            .retain(|existing| existing.id != provider.id);
        report.providers.push(provider);
    }
    for provider in detect_local(env).await {
        report
            .providers
            .retain(|existing| existing.id != provider.id);
        report.providers.push(provider);
    }
    if let Some(provider) = detect_copilot(env) {
        report
            .providers
            .retain(|existing| existing.id != provider.id);
        report.providers.push(provider);
    }
    if let Some(provider) = detect_apple(env).await {
        report
            .providers
            .retain(|existing| existing.id != provider.id);
        report.providers.push(provider);
    }

    for provider in &mut report.providers {
        if let Some(url) = opencode_urls.get(&provider.id) {
            provider.base_url = url.clone();
        }
        if let Some(url) = env.base_urls.get(&provider.id) {
            provider.base_url = url.clone();
        }
    }

    if !filter.is_empty() {
        report
            .providers
            .retain(|provider| filter.iter().any(|id| id == &provider.id));
    }
    report
        .providers
        .sort_by(|left, right| left.id.cmp(&right.id));
    report
}

fn detect_auth_store(env: &SetupEnv, notes: &mut Vec<String>) -> Vec<DetectedProvider> {
    let path = env.home.join(".local/share/opencode/auth.json");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(_) => return Vec::new(),
    };
    let value: Value = match serde_json::from_str(&text) {
        Ok(value) => value,
        Err(error) => {
            notes.push(format!("could not parse {}: {error}", path.display()));
            return Vec::new();
        }
    };
    let Some(entries) = value.as_object() else {
        return Vec::new();
    };
    let mut providers = Vec::new();
    for (raw_id, entry) in entries {
        let id = if raw_id == "github-copilot" {
            "copilot"
        } else {
            raw_id.as_str()
        };
        let kind = entry.get("type").and_then(Value::as_str).unwrap_or("api");
        let key = match kind {
            "oauth" => entry.get("access").and_then(Value::as_str),
            _ => entry.get("key").and_then(Value::as_str),
        };
        let Some(key) = key.filter(|key| !key.trim().is_empty()) else {
            notes.push(format!("{id}: {kind} entry has no usable token"));
            continue;
        };
        let Some(preset) = preset_for(id) else {
            notes.push(format!("{id}: detected in OpenCode but has no preset"));
            continue;
        };
        providers.push(DetectedProvider {
            id: id.to_owned(),
            base_url: preset.base_url.to_owned(),
            source: format!("{} ({kind})", path.display()),
            auth: detected_auth(preset),
            secret: Some(Secret::new(key.trim())),
            free: free_rule(preset),
            limits: limits(preset),
            pricing: preset.pricing,
            metered: preset.metered,
            preset: Some(preset.name.to_owned()),
        });
    }
    providers
}

fn detect_env(env: &SetupEnv, notes: &mut Vec<String>) -> Vec<DetectedProvider> {
    const ENV_PROVIDERS: &[(&str, &str)] = &[
        ("openrouter", "OPENROUTER_API_KEY"),
        ("groq", "GROQ_API_KEY"),
        ("cerebras", "CEREBRAS_API_KEY"),
        ("together", "TOGETHER_API_KEY"),
        ("mistral", "MISTRAL_API_KEY"),
        ("deepseek", "DEEPSEEK_API_KEY"),
        ("gemini", "GEMINI_API_KEY"),
        ("openai", "OPENAI_API_KEY"),
    ];
    let mut providers = Vec::new();
    for (id, variable) in ENV_PROVIDERS {
        let Some(value) = env.env_value(variable) else {
            continue;
        };
        if let Some(preset) = preset_for(id) {
            providers.push(DetectedProvider {
                id: (*id).to_owned(),
                base_url: preset.base_url.to_owned(),
                source: format!("env:{variable}"),
                auth: detected_auth(preset),
                secret: Some(Secret::new(value)),
                free: free_rule(preset),
                limits: limits(preset),
                pricing: preset.pricing,
                metered: preset.metered,
                preset: Some(preset.name.to_owned()),
            });
        } else if *id == "openai" {
            providers.push(DetectedProvider {
                id: "openai".to_owned(),
                base_url: "https://api.openai.com/v1".to_owned(),
                source: format!("env:{variable}"),
                auth: DetectedAuth::Bearer,
                secret: Some(Secret::new(value)),
                free: FreeRule::None,
                limits: Limits::default(),
                pricing: PricePreference::Provider,
                metered: false,
                preset: None,
            });
        }
    }
    if env.env_value("ANTHROPIC_API_KEY").is_some() {
        notes.push(
            "ANTHROPIC_API_KEY found, skipped: the native Anthropic API is not \
             OpenAI-compatible"
                .to_owned(),
        );
    }
    providers
}

async fn detect_local(env: &SetupEnv) -> Vec<DetectedProvider> {
    let mut providers = Vec::new();
    let ollama = env
        .local_urls
        .get("ollama")
        .cloned()
        .unwrap_or_else(|| "http://127.0.0.1:11434/v1".to_owned());
    let tags = ollama.trim_end_matches("/v1").to_owned() + "/api/tags";
    if probe_url(env, &tags).await {
        if let Some(preset) = preset_for("ollama") {
            providers.push(local_provider(env, "ollama", preset, &ollama));
        }
    }
    for id in ["lmstudio", "vllm", "llamacpp"] {
        let Some(base) = env.local_urls.get(id).cloned() else {
            continue;
        };
        if probe_url(env, &format!("{}/models", base.trim_end_matches('/'))).await {
            if let Some(preset) = preset_for(id) {
                providers.push(local_provider(env, id, preset, &base));
            }
        }
    }
    providers
}

fn local_provider(
    _env: &SetupEnv,
    id: &str,
    preset: &'static crate::presets::Preset,
    base_url: &str,
) -> DetectedProvider {
    DetectedProvider {
        id: id.to_owned(),
        base_url: base_url.to_owned(),
        source: format!("local runtime at {base_url}"),
        auth: DetectedAuth::None,
        secret: None,
        free: free_rule(preset),
        limits: limits(preset),
        pricing: preset.pricing,
        metered: preset.metered,
        preset: Some(preset.name.to_owned()),
    }
}

fn detect_copilot(env: &SetupEnv) -> Option<DetectedProvider> {
    let output = env
        .command("gh", &["auth".to_owned(), "token".to_owned()])
        .ok()?;
    if !output.success() || output.stdout.trim().is_empty() {
        return None;
    }
    let preset = preset_for("copilot")?;
    Some(DetectedProvider {
        id: "copilot".to_owned(),
        base_url: preset.base_url.to_owned(),
        source: "gh auth token".to_owned(),
        auth: DetectedAuth::GitHubCopilot,
        secret: Some(Secret::new(output.stdout.trim())),
        free: free_rule(preset),
        limits: limits(preset),
        pricing: preset.pricing,
        metered: preset.metered,
        preset: Some(preset.name.to_owned()),
    })
}

async fn detect_apple(env: &SetupEnv) -> Option<DetectedProvider> {
    let preset = preset_for("apple")?;
    let base_url = env
        .base_urls
        .get("apple")
        .cloned()
        .unwrap_or_else(|| preset.base_url.to_owned());
    let helper = helper_bin(env);
    let health = probe_apple_health(&env.client, &base_url).await;

    if helper.is_none() && health.is_none() {
        return None;
    }

    let source = match &health {
        Some(health) => format!("lanemux-apple /health ({})", health.describe()),
        None => "lanemux-apple (installed; not running)".to_owned(),
    };

    Some(DetectedProvider {
        id: "apple".to_owned(),
        base_url,
        source,
        auth: DetectedAuth::None,
        secret: None,
        free: free_rule(preset),
        limits: limits(preset),
        pricing: preset.pricing,
        metered: preset.metered,
        preset: Some(preset.name.to_owned()),
    })
}

fn helper_bin(env: &SetupEnv) -> Option<PathBuf> {
    let candidates = [
        env.lanemux_bin.with_file_name("lanemux-apple"),
        env.home.join(".local/bin/lanemux-apple"),
        PathBuf::from("/usr/local/bin/lanemux-apple"),
    ];
    for candidate in candidates {
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    env.env
        .get("PATH")
        .into_iter()
        .flat_map(|path| path.split(':'))
        .map(|dir| Path::new(dir).join("lanemux-apple"))
        .find(|candidate| candidate.is_file())
}

async fn wait_for_apple_health(client: &reqwest::Client, base_url: &str, limit: Duration) {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if probe_apple_health(client, base_url).await.is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn probe_apple_health(client: &reqwest::Client, base_url: &str) -> Option<AppleHealth> {
    let trimmed = base_url.trim_end_matches('/');
    let origin = trimmed.strip_suffix("/v1").unwrap_or(trimmed);
    let url = format!("{origin}/health");
    let response = timeout(LOCAL_PROBE_TIMEOUT, client.get(&url).send())
        .await
        .ok()?
        .ok()?;
    let value: Value = response.json().await.ok()?;
    let available = value.get("status").and_then(Value::as_str) == Some("available");
    Some(AppleHealth {
        available,
        reason: value
            .get("reason")
            .and_then(Value::as_str)
            .map(str::to_owned),
        message: value
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

async fn probe_url(env: &SetupEnv, url: &str) -> bool {
    match timeout(LOCAL_PROBE_TIMEOUT, env.client.get(url).send()).await {
        Ok(Ok(response)) => response.status().is_success(),
        _ => false,
    }
}

fn preset_for(id: &str) -> Option<&'static crate::presets::Preset> {
    crate::presets::get(id)
}

fn detected_auth(preset: &crate::presets::Preset) -> DetectedAuth {
    match preset.auth {
        crate::presets::PresetAuth::None => DetectedAuth::None,
        crate::presets::PresetAuth::Env(_) => DetectedAuth::Bearer,
        crate::presets::PresetAuth::Header { header, .. } => DetectedAuth::Header(header),
        crate::presets::PresetAuth::GitHubCopilot => DetectedAuth::GitHubCopilot,
    }
}

/// Turn a detected credential into the strategy used to verify it. Detection
/// knows how a vendor wants its key presented; verification must use exactly
/// that, or a good key looks expired.
fn resolved_auth(auth: &DetectedAuth, secret: Option<&Secret>) -> AuthStrategy {
    match (auth, secret) {
        (DetectedAuth::Bearer, Some(secret)) => AuthStrategy::Resolved(secret.clone()),
        (DetectedAuth::Header(name), Some(secret)) => {
            let mut headers = HeaderMap::new();
            if let (Ok(header_name), Ok(header_value)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(secret.expose()),
            ) {
                headers.insert(header_name, header_value);
            }
            AuthStrategy::Header(headers)
        }
        (DetectedAuth::GitHubCopilot, Some(secret)) => AuthStrategy::GitHubCopilot {
            token: crate::secret::SecretRef::from_resolved(
                "gh:cli",
                crate::secret::Secret::new(secret.expose()),
            ),
        },
        _ => AuthStrategy::None,
    }
}

fn free_rule(preset: &crate::presets::Preset) -> FreeRule {
    match preset.free {
        crate::presets::PresetFree::PricingZero => FreeRule::PricingZero,
        crate::presets::PresetFree::All => FreeRule::All,
        crate::presets::PresetFree::Allow(models) => {
            FreeRule::Allow(models.iter().map(|model| (*model).to_owned()).collect())
        }
        crate::presets::PresetFree::None => FreeRule::None,
    }
}

fn limits(preset: &crate::presets::Preset) -> Limits {
    Limits {
        rpm: preset.limits.rpm,
        rpd: preset.limits.rpd,
        monthly: preset.limits.monthly,
        reset: None,
        headers: Default::default(),
    }
}

fn read_opencode_providers(env: &SetupEnv, notes: &mut Vec<String>) -> HashMap<String, String> {
    let path = env.home.join(".config/opencode/opencode.jsonc");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(_) => return HashMap::new(),
    };
    let value: Value = match serde_json::from_str(&strip_jsonc(&text)) {
        Ok(value) => value,
        Err(error) => {
            notes.push(format!("could not parse {}: {error}", path.display()));
            return HashMap::new();
        }
    };
    let mut urls = HashMap::new();
    let providers = value
        .get("providers")
        .and_then(Value::as_object)
        .or_else(|| value.get("provider").and_then(Value::as_object));
    if let Some(providers) = providers {
        for (id, block) in providers {
            let url = block
                .get("baseURL")
                .or_else(|| block.get("base_url"))
                .or_else(|| {
                    block
                        .get("options")
                        .and_then(|options| options.get("baseURL"))
                })
                .and_then(Value::as_str);
            if let Some(url) = url {
                urls.insert(id.clone(), url.to_owned());
            }
        }
    }
    urls
}

// ---- verify -------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum VerifyFailure {
    Auth(String),
    Quota(String),
    NotFound(String),
    Network(String),
    Unsupported(String),
    Unavailable(String),
}

impl VerifyFailure {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Auth(_) => "401 auth",
            Self::Quota(_) => "402 quota",
            Self::NotFound(_) => "404 base URL",
            Self::Network(_) => "network",
            Self::Unsupported(_) => "unsupported",
            Self::Unavailable(_) => "unavailable",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Auth(message)
            | Self::Quota(message)
            | Self::NotFound(message)
            | Self::Network(message)
            | Self::Unsupported(message)
            | Self::Unavailable(message) => message,
        }
    }
}

#[derive(Debug, Clone)]
pub struct VerifiedProvider {
    pub detected: DetectedProvider,
    pub base_url: String,
    pub models: usize,
    pub free_models: usize,
    pub failure: Option<VerifyFailure>,
    /// Secret-free credential state, e.g. the Copilot token expiry.
    pub auth_note: Option<String>,
}

impl VerifiedProvider {
    pub fn usable(&self, allow_paid: bool) -> bool {
        if self.failure.is_some() {
            return false;
        }
        self.free_models > 0 || allow_paid || self.detected.auth == DetectedAuth::None
    }
}

pub async fn verify(detected: &[DetectedProvider]) -> Vec<VerifiedProvider> {
    let client = crate::provider::build_client().expect("setup HTTP client");
    verify_with_client(detected, client, false).await
}

async fn verify_with_client(
    detected: &[DetectedProvider],
    client: reqwest::Client,
    copilot_direct: bool,
) -> Vec<VerifiedProvider> {
    join_all(detected.iter().cloned().map(|detected| {
        let client = client.clone();
        async move { verify_one(detected, client, copilot_direct).await }
    }))
    .await
}

async fn verify_one(
    detected: DetectedProvider,
    client: reqwest::Client,
    copilot_direct: bool,
) -> VerifiedProvider {
    let mut verified = VerifiedProvider {
        base_url: detected.base_url.clone(),
        models: 0,
        free_models: 0,
        failure: None,
        auth_note: None,
        detected: detected.clone(),
    };
    if detected.base_url.starts_with("stdio://") {
        verified.failure = Some(VerifyFailure::Unsupported(
            "Apple Intelligence now speaks HTTP on loopback; update the apple preset".to_owned(),
        ));
        return verified;
    }

    if detected.id == "apple" {
        match probe_apple_health(&client, &detected.base_url).await {
            Some(health) if health.available => {
                verified.auth_note = Some("available".to_owned());
            }
            Some(health) => {
                verified.failure = Some(VerifyFailure::Unavailable(health.describe()));
                return verified;
            }
            None => {
                verified.failure = Some(VerifyFailure::Unavailable(
                    "unavailable (health endpoint unreachable)".to_owned(),
                ));
                return verified;
            }
        }
    }

    let spec = ProviderSpec {
        id: detected.id.clone(),
        base_url: detected.base_url.clone(),
        auth: resolved_auth(&detected.auth, detected.secret.as_ref()),
        free: detected.free.clone(),
        limits: detected.limits.clone(),
        headers: Default::default(),
        pricing: crate::spec::ProviderPricing {
            preference: detected.pricing,
            overrides: HashMap::new(),
        },
        metered: detected.metered,
        direct_token_fallback: copilot_direct && detected.id == "copilot",
        manual_models: Vec::new(),
    };
    let provider = HttpProvider::new(spec, client);
    match timeout(VERIFY_TIMEOUT, provider.list_models()).await {
        Ok(Ok(models)) => {
            verified.models = models.len();
            verified.free_models = models
                .iter()
                .filter(|model| detected.free.is_free(model))
                .count();
            if let Some(note) = provider.auth_note() {
                verified.auth_note = Some(note);
            }
            if let Some(quota) = provider.monthly_quota() {
                verified.detected.limits.monthly =
                    Some(u32::try_from(quota.limit).unwrap_or(u32::MAX));
            }
            if let Some(token) = provider.copilot() {
                if let Some(base) = token
                    .cached()
                    .and_then(|token| token.api_base().map(str::to_owned))
                {
                    verified.base_url = base;
                }
            }
        }
        Ok(Err(error)) => verified.failure = Some(classify_verify(error)),
        Err(_) => {
            verified.failure = Some(VerifyFailure::Network(format!(
                "GET {}/models timed out after {}s",
                detected.base_url,
                VERIFY_TIMEOUT.as_secs()
            )))
        }
    }
    verified
}

fn classify_verify(error: UpstreamError) -> VerifyFailure {
    match error {
        UpstreamError::Auth { message } => VerifyFailure::Auth(message),
        UpstreamError::Quota { message, .. } => VerifyFailure::Quota(message),
        UpstreamError::NotFound { message } => VerifyFailure::NotFound(message),
        UpstreamError::Network { message } => VerifyFailure::Network(message),
        other => VerifyFailure::Network(other.to_string()),
    }
}

// ---- config rendering and writing --------------------------------------

/// Append a credential-free preset block to the config. Used by
/// `lanemux providers add apple`; it never invents or writes a secret.
pub fn add_provider_preset(path: &Path, preset_name: &str) -> anyhow::Result<bool> {
    let preset = crate::presets::get(preset_name)
        .ok_or_else(|| anyhow::anyhow!("unknown preset `{preset_name}`"))?;
    let mut text = std::fs::read_to_string(path).unwrap_or_default();
    let table = format!("[providers.{}]", preset.name);
    if text.lines().any(|line| line.trim() == table) {
        return Ok(false);
    }
    if text.trim().is_empty() {
        text.push_str("[router]\ndefault_mode = \"free\"\n");
    }
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(&format!(
        "\n[providers.{}]\npreset = \"{}\"\n",
        preset.name, preset.name
    ));
    write_private(path, &text)?;
    Ok(true)
}

fn copilot_direct_enabled(text: &str) -> bool {
    toml::from_str::<toml::Value>(text)
        .ok()
        .and_then(|value| {
            value
                .get("providers")?
                .get("copilot")?
                .get("direct_token_fallback")?
                .as_bool()
        })
        .unwrap_or(false)
}

/// The `[server] auth` value a config already states, if any. Only explicit
/// known values count; an absent field falls back to the default.
fn existing_server_auth(text: &str) -> Option<AuthMode> {
    let value = toml::from_str::<toml::Value>(text).ok()?;
    match value.get("server")?.get("auth")?.as_str()? {
        "bearer" => Some(AuthMode::Bearer),
        "none" => Some(AuthMode::None),
        _ => None,
    }
}

/// OpenCode keeps its config next to the auth store. Either spelling counts
/// as a client this gateway should be usable from.
fn opencode_config_detected(env: &SetupEnv) -> bool {
    ["opencode.jsonc", "opencode.json"]
        .iter()
        .any(|name| env.home.join(".config/opencode").join(name).is_file())
}

/// A fresh install stays on `bearer`. OpenCode is the one detected client
/// that cannot send a credential for a custom provider, so it opts into
/// loopback trust — unless the config already states a mode explicitly.
fn select_server_auth(existing: Option<&str>, opencode: bool) -> Option<AuthMode> {
    match existing.and_then(existing_server_auth) {
        Some(explicit) => Some(explicit),
        None if opencode => Some(AuthMode::None),
        None => None,
    }
}

/// The compression default chosen at install time. `Inherit` keeps the
/// built-in policy; `Off` writes the master switch off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompressionDefault {
    #[default]
    Inherit,
    Off,
    Caveman,
    Terse,
}

impl CompressionDefault {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            "inherit" => Some(Self::Inherit),
            "off" => Some(Self::Off),
            "caveman" => Some(Self::Caveman),
            "terse" => Some(Self::Terse),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Inherit => "inherit",
            Self::Off => "off",
            Self::Caveman => "caveman",
            Self::Terse => "terse",
        }
    }

    fn block(self) -> &'static str {
        match self {
            Self::Inherit | Self::Caveman => {
                "\n[compression]\nenabled = true\nmode = \"caveman\"\n\
                 min_saving = 0.15\ncompress_system = false\n"
            }
            Self::Off => {
                "\n[compression]\nenabled = false\nmode = \"none\"\n\
                 min_saving = 0.15\ncompress_system = false\n"
            }
            Self::Terse => {
                "\n[compression]\nenabled = true\nmode = \"terse\"\n\
                 min_saving = 0.15\ncompress_system = false\n"
            }
        }
    }
}

pub fn render_config(
    providers: &[VerifiedProvider],
    allow_paid: bool,
    copilot_direct: bool,
    auth: Option<AuthMode>,
) -> String {
    render_config_with_compression(
        providers,
        allow_paid,
        copilot_direct,
        auth,
        CompressionDefault::Inherit,
    )
}

pub fn render_config_with_compression(
    providers: &[VerifiedProvider],
    allow_paid: bool,
    copilot_direct: bool,
    auth: Option<AuthMode>,
    compression: CompressionDefault,
) -> String {
    let mut out = String::new();
    out.push_str("# Generated by `lanemux init`. Keys are references, never literals.\n");
    if allow_paid {
        out.push_str(
            "# --allow-paid: paid providers are enabled. Spend is still capped by mode.\n",
        );
    }
    out.push_str("\n[server]\nport = 8787\nbind = \"127.0.0.1\"\n");
    if let Some(auth) = auth {
        out.push_str(&format!("auth = \"{}\"\n", auth.as_str()));
    }
    out.push_str("\n[router]\nhedge_after_ms = 900\nmax_attempts = 3\nsticky_ttl_minutes = 30\n");
    out.push_str(&format!(
        "default_mode = \"{}\"\n",
        if allow_paid { "low" } else { "free" }
    ));
    // One global compression policy for every mode. `mode = "none"` or
    // `enabled = false` are the two off switches. `--compression` chooses the
    // install-time default; raw-prompt overrides are not written here.
    out.push_str(compression.block());
    let mut sorted = providers
        .iter()
        .filter(|provider| provider.usable(allow_paid))
        .collect::<Vec<_>>();
    sorted.sort_by(|left, right| left.detected.id.cmp(&right.detected.id));
    for provider in sorted {
        let detected = &provider.detected;
        out.push_str(&format!("\n[providers.{}]\n", detected.id));
        out.push_str(&format!("base_url = \"{}\"\n", escape(&provider.base_url)));
        match detected.auth {
            DetectedAuth::Bearer => out.push_str(&format!(
                "key = \"keychain:{}{}\"\n",
                KEYCHAIN_PREFIX, detected.id
            )),
            DetectedAuth::Header(header) => out.push_str(&format!(
                "auth = {{ type = \"header\", header = \"{header}\", key = \"keychain:{}{}\" }}\n",
                KEYCHAIN_PREFIX, detected.id
            )),
            DetectedAuth::GitHubCopilot => {
                out.push_str("auth = { type = \"github_copilot\", token = \"gh:cli\" }\n");
                out.push_str(&format!(
                    "direct_token_fallback = {}\n",
                    copilot_direct && detected.id == "copilot"
                ));
            }
            DetectedAuth::None => out.push_str("auth = { type = \"none\" }\n"),
        }
        out.push_str(&format!("free = {}\n", render_free(&detected.free)));
        // Zero price per token, finite allowance. Written explicitly because
        // the generated block does not keep the preset reference.
        if detected.metered {
            out.push_str("metered = true\n");
        }
        let limits = render_limits(&detected.limits);
        if !limits.is_empty() {
            out.push_str(&format!("limits = {{ {limits} }}\n"));
        }
        if detected.pricing == PricePreference::AllFree {
            out.push_str("pricing = { source = \"all_free\" }\n");
        }
    }
    out
}

fn render_free(free: &FreeRule) -> String {
    match free {
        FreeRule::PricingZero => "{ kind = \"pricing_zero\" }".to_owned(),
        FreeRule::All => "{ kind = \"all\" }".to_owned(),
        FreeRule::None => "{ kind = \"none\" }".to_owned(),
        FreeRule::IdSuffix(value) => {
            format!("{{ kind = \"id_suffix\", value = \"{}\" }}", escape(value))
        }
        FreeRule::Allow(models) => format!(
            "{{ kind = \"allow\", models = [{}] }}",
            models
                .iter()
                .map(|model| format!("\"{}\"", escape(model)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn render_limits(limits: &Limits) -> String {
    let mut parts = Vec::new();
    if let Some(rpm) = limits.rpm {
        parts.push(format!("rpm = {rpm}"));
    }
    if let Some(rpd) = limits.rpd {
        parts.push(format!("rpd = {rpd}"));
    }
    if let Some(monthly) = limits.monthly {
        parts.push(format!("monthly = {monthly}"));
    }
    parts.join(", ")
}

fn escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

/// The fields an existing config's provider blocks are missing from their
/// presets, and the config text with those assignments inserted.
#[derive(Debug, Clone)]
pub struct PresetPatch {
    pub text: String,
    pub additions: Vec<(String, crate::presets::PresetAddition)>,
}

/// Add the preset fields a provider block does not state, without
/// re-serializing the file. Lines are inserted at the end of the existing
/// `[providers.<id>]` table, so comments, ordering and unrelated tables are
/// untouched. Returns `None` when every block is already current.
pub fn patch_preset_fields(text: &str) -> Result<Option<PresetPatch>, String> {
    let document: toml::Value =
        toml::from_str(text).map_err(|error| format!("not valid TOML: {error}"))?;
    let Some(providers) = document.get("providers").and_then(toml::Value::as_table) else {
        return Ok(None);
    };

    let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let mut lines = text.lines().map(str::to_owned).collect::<Vec<_>>();
    let trailing_newline = text.ends_with('\n');
    let mut edits = Vec::new();
    let mut additions = Vec::new();

    for (id, block) in providers {
        let Some(table) = block.as_table() else {
            continue;
        };
        let preset = table
            .get("preset")
            .and_then(toml::Value::as_str)
            .and_then(crate::presets::get)
            .or_else(|| crate::presets::get(id));
        let Some(preset) = preset else {
            continue;
        };

        let mut stated = crate::presets::StatedFields::default();
        if table.contains_key("base_url") {
            stated.insert("base_url");
        }
        if table.contains_key("auth") || table.contains_key("key") {
            stated.insert("auth");
        }
        if table.contains_key("free") {
            stated.insert("free");
        }
        if table.contains_key("limits") {
            stated.insert("limits");
        }
        if table.contains_key("pricing") {
            stated.insert("pricing");
        }
        if table.contains_key("metered") {
            stated.insert("metered");
        }

        let missing = crate::presets::additions(preset, &stated);
        if missing.is_empty() {
            continue;
        }
        let Some(header) = provider_header_index(&lines, id) else {
            continue;
        };
        let end = provider_block_end(&lines, header);
        let insert_at = insertion_index(&lines, header, end);
        let assignments = missing
            .iter()
            .map(crate::presets::PresetAddition::assignment)
            .collect::<Vec<_>>();
        additions.extend(missing.into_iter().map(|addition| (id.clone(), addition)));
        edits.push((insert_at, assignments));
    }

    if edits.is_empty() {
        return Ok(None);
    }

    // Apply from the bottom so earlier line numbers stay valid.
    edits.sort_by_key(|edit| std::cmp::Reverse(edit.0));
    for (index, assignments) in edits {
        lines.splice(index..index, assignments);
    }

    let mut output = lines.join(newline);
    if trailing_newline {
        output.push_str(newline);
    }

    // The patch must remain valid TOML and must actually contain every field.
    let patched: toml::Value =
        toml::from_str(&output).map_err(|error| format!("patched config is invalid: {error}"))?;
    let patched_providers = patched.get("providers").and_then(toml::Value::as_table);
    for (id, addition) in &additions {
        let present = patched_providers
            .and_then(|providers| providers.get(id))
            .and_then(toml::Value::as_table)
            .is_some_and(|table| table.contains_key(addition.field));
        if !present {
            return Err(format!(
                "could not add {} to provider `{id}` without moving it",
                addition.field
            ));
        }
    }

    Ok(Some(PresetPatch {
        text: output,
        additions,
    }))
}

fn provider_header_index(lines: &[String], id: &str) -> Option<usize> {
    let mut found = None;
    for (index, line) in lines.iter().enumerate() {
        if provider_table_id(line).as_deref() == Some(id) {
            if found.is_some() {
                // The same header text appears twice; do not guess which table
                // the patch belongs to.
                return None;
            }
            found = Some(index);
        }
    }
    found
}

fn provider_table_id(line: &str) -> Option<String> {
    let trimmed = line.trim();
    let body = trimmed.strip_prefix('[')?;
    if body.starts_with('[') {
        return None;
    }
    let close = body.find(']')?;
    let rest = body[close + 1..].trim();
    if !rest.is_empty() && !rest.starts_with('#') {
        return None;
    }
    let inner = &body[..close];
    let mut parts = inner.split('.');
    if parts.next()? != "providers" {
        return None;
    }
    let id = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some(id.trim().trim_matches('"').trim_matches('\'').to_owned())
}

fn provider_block_end(lines: &[String], header: usize) -> usize {
    for (index, line) in lines.iter().enumerate().skip(header + 1) {
        if is_table_header(line) {
            return index;
        }
    }
    lines.len()
}

fn is_table_header(line: &str) -> bool {
    let trimmed = line.trim();
    if !trimmed.starts_with('[') {
        return false;
    }
    let Some(close) = trimmed.rfind(']') else {
        return false;
    };
    let rest = trimmed[close + 1..].trim();
    rest.is_empty() || rest.starts_with('#')
}

/// Insert after the last key/value line, leaving trailing blank lines and
/// comments where they were (comments usually introduce the next table).
fn insertion_index(lines: &[String], header: usize, end: usize) -> usize {
    let mut index = end;
    while index > header + 1 {
        let trimmed = lines[index - 1].trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            index -= 1;
        } else {
            break;
        }
    }
    index
}

fn backup_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".bak");
    PathBuf::from(name)
}

fn backup_config(path: &Path) -> anyhow::Result<PathBuf> {
    let backup = backup_path(path);
    std::fs::copy(path, &backup)
        .map_err(|error| anyhow::anyhow!("failed to back up {}: {error}", path.display()))?;
    Ok(backup)
}

/// True when `existing` already carries everything `rendered` would write.
/// Extra user fields, comments and field order do not matter. Inside a
/// provider block an explicit value wins for every preset-defined field, so
/// `metered = false` is not "drift" just because the preset says true.
fn config_reconciled(existing: &toml::Value, rendered: &toml::Value) -> bool {
    let (Some(existing), Some(rendered)) = (existing.as_table(), rendered.as_table()) else {
        return existing == rendered;
    };
    rendered.iter().all(|(key, value)| {
        let Some(current) = existing.get(key) else {
            return false;
        };
        if key == "providers" {
            providers_reconciled(current, value)
        } else {
            current == value
        }
    })
}

fn providers_reconciled(existing: &toml::Value, rendered: &toml::Value) -> bool {
    let (Some(existing), Some(rendered)) = (existing.as_table(), rendered.as_table()) else {
        return existing == rendered;
    };
    rendered.iter().all(|(id, block)| {
        let Some(current) = existing.get(id).and_then(toml::Value::as_table) else {
            return false;
        };
        let Some(block) = block.as_table() else {
            return false;
        };
        let delegates_to_preset = current.contains_key("preset");
        block.iter().all(|(field, value)| match current.get(field) {
            Some(explicit) => is_preset_field(field) || explicit == value,
            None => delegates_to_preset && is_preset_field(field),
        })
    })
}

fn is_preset_field(field: &str) -> bool {
    matches!(
        field,
        "base_url" | "key" | "auth" | "free" | "limits" | "pricing" | "metered"
    )
}

fn write_private(path: &Path, contents: &str) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, contents)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

fn write_plain(path: &Path, contents: &str) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, contents)?;
    Ok(())
}

fn redact(secret: &Secret, text: &str) -> String {
    if secret.expose().is_empty() {
        return text.to_owned();
    }
    text.replace(secret.expose(), &mask_key(secret.expose()))
}

fn store_secret(env: &SetupEnv, provider: &DetectedProvider) -> Result<(), String> {
    let Some(secret) = &provider.secret else {
        return Ok(());
    };
    if !env.commands_enabled {
        // Tests must never touch the real Keychain/Secret Service.
        return Ok(());
    }
    let service = format!("{}{}", KEYCHAIN_PREFIX, provider.id);
    #[cfg(target_os = "macos")]
    {
        let args = vec![
            "add-generic-password".to_owned(),
            "-s".to_owned(),
            service,
            "-a".to_owned(),
            "lanemux".to_owned(),
            "-w".to_owned(),
            secret.expose().to_owned(),
            "-U".to_owned(),
        ];
        let output = env.command("security", &args)?;
        if !output.success() {
            return Err(format!(
                "security add-generic-password failed: {}",
                redact(secret, &output.stderr)
            ));
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let args = vec![
            "store".to_owned(),
            "--label".to_owned(),
            service.clone(),
            "service".to_owned(),
            service,
            "account".to_owned(),
            "lanemux".to_owned(),
        ];
        let output = env.command_with_stdin("secret-tool", &args, secret.expose())?;
        if !output.success() {
            return Err(format!(
                "secret-tool store failed: {}",
                redact(secret, &output.stderr)
            ));
        }
    }
    Ok(())
}

// ---- OpenCode wiring ----------------------------------------------------

fn opencode_path(env: &SetupEnv) -> PathBuf {
    env.home.join(".config/opencode/opencode.jsonc")
}

/// The seven picker entries: the mode-level ids plus their `-raw` twins.
/// Class variants stay out of the block, because a person selects a mode, not
/// sixteen permutations. OpenCode's only reliable control surface for a
/// custom provider is the model id, so the picker is where compression is
/// chosen; the `X-Lanemux-Compression` header is for curl and scripts.
fn lanemux_client_models() -> Value {
    let mut models = serde_json::Map::new();
    for (id, label) in [
        ("auto", "Auto (compressed)"),
        ("free", "Free (compressed)"),
        ("free-raw", "Free (raw prompt)"),
        ("low", "Low cost (compressed)"),
        ("low-raw", "Low cost (raw prompt)"),
        ("best", "Best (compressed)"),
        ("best-raw", "Best (raw prompt)"),
    ] {
        models.insert(id.to_owned(), json!({ "name": label }));
    }
    Value::Object(models)
}

/// The default block for loopback trust mode: no credential plumbing, because
/// the server accepts requests without a key.
pub fn lanemux_client_block() -> Value {
    lanemux_client_block_for(AuthMode::None)
}

/// The block `init` writes. `env` is kept only when the gateway really wants a
/// bearer key; with `auth = "none"` it would tell the reader something untrue.
/// OpenCode V2.4.5 ignores provider-level headers either way.
pub fn lanemux_client_block_for(auth: AuthMode) -> Value {
    let mut block = json!({
        "name": "Lanemux",
        "package": "@opencode/ai/providers/openai-compatible",
        "settings": {
            "baseURL": "http://127.0.0.1:8787/v1"
        },
        "models": lanemux_client_models()
    });
    if auth == AuthMode::Bearer {
        block["env"] = json!(["LANEMUX_KEY"]);
    }
    block
}

/// Backwards-compatible name for the documented block: the raw twins are now
/// part of the block itself, so this is the same value.
pub fn lanemux_client_block_with_raw() -> Value {
    lanemux_client_block()
}

fn skip_jsonc_ws(text: &[u8], mut index: usize) -> usize {
    loop {
        while index < text.len() && text[index].is_ascii_whitespace() {
            index += 1;
        }
        if index + 1 < text.len() && text[index] == b'/' && text[index + 1] == b'/' {
            while index < text.len() && text[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        if index + 1 < text.len() && text[index] == b'/' && text[index + 1] == b'*' {
            index += 2;
            while index + 1 < text.len() && !(text[index] == b'*' && text[index + 1] == b'/') {
                index += 1;
            }
            index = (index + 2).min(text.len());
            continue;
        }
        return index;
    }
}

fn skip_jsonc_string(text: &[u8], index: usize) -> Option<usize> {
    if text.get(index) != Some(&b'"') {
        return None;
    }
    let mut index = index + 1;
    while index < text.len() {
        match text[index] {
            b'\\' => index += 2,
            b'"' => return Some(index + 1),
            _ => index += 1,
        }
    }
    None
}

fn matching_brace(text: &[u8], open: usize, open_char: u8, close_char: u8) -> Option<usize> {
    let mut depth = 0usize;
    let mut index = open;
    while index < text.len() {
        match text[index] {
            b'"' => index = skip_jsonc_string(text, index)?,
            b'/' if text.get(index + 1) == Some(&b'/') => {
                while index < text.len() && text[index] != b'\n' {
                    index += 1;
                }
            }
            b'/' if text.get(index + 1) == Some(&b'*') => {
                index += 2;
                while index + 1 < text.len() && !(text[index] == b'*' && text[index + 1] == b'/') {
                    index += 1;
                }
                index = (index + 2).min(text.len());
            }
            byte if byte == open_char => {
                depth += 1;
                index += 1;
            }
            byte if byte == close_char => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(index);
                }
                index += 1;
            }
            _ => index += 1,
        }
    }
    None
}

fn skip_jsonc_value(text: &[u8], index: usize) -> Option<usize> {
    let index = skip_jsonc_ws(text, index);
    match text.get(index) {
        Some(b'"') => skip_jsonc_string(text, index),
        Some(b'{') => matching_brace(text, index, b'{', b'}').map(|end| end + 1),
        Some(b'[') => matching_brace(text, index, b'[', b']').map(|end| end + 1),
        Some(_) => {
            let mut cursor = index;
            while cursor < text.len() {
                match text[cursor] {
                    b',' | b'}' | b']' => return Some(cursor),
                    b'"' => cursor = skip_jsonc_string(text, cursor)?,
                    _ => cursor += 1,
                }
            }
            Some(cursor)
        }
        None => None,
    }
}

/// Locate `"key": value` directly inside an object span. Returns
/// `(key_start, value_start, value_end)`.
fn object_key_span(
    text: &[u8],
    open: usize,
    close: usize,
    wanted: &str,
) -> Option<(usize, usize, usize)> {
    let mut index = open + 1;
    loop {
        index = skip_jsonc_ws(text, index);
        if index >= close {
            return None;
        }
        if text[index] != b'"' {
            return None;
        }
        let key_start = index;
        let key_end = skip_jsonc_string(text, index)?;
        let key = std::str::from_utf8(&text[key_start + 1..key_end - 1]).ok()?;
        index = skip_jsonc_ws(text, key_end);
        if text.get(index) != Some(&b':') {
            return None;
        }
        let value_start = skip_jsonc_ws(text, index + 1);
        let value_end = skip_jsonc_value(text, value_start)?;
        if key == wanted {
            return Some((key_start, value_start, value_end));
        }
        index = skip_jsonc_ws(text, value_end);
        if text.get(index) == Some(&b',') {
            index += 1;
        } else {
            return None;
        }
    }
}

fn line_indent(text: &str, position: usize) -> String {
    let start = text[..position].rfind('\n').map_or(0, |index| index + 1);
    text[start..position]
        .chars()
        .take_while(|character| *character == ' ' || *character == '\t')
        .collect()
}

fn indent_block(value: &Value, indent: &str) -> String {
    let pretty = serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".to_owned());
    pretty.replace('\n', &format!("\n{indent}"))
}

/// Public seam used by the surgical-patching test.
pub fn patch_opencode_client_text(text: &str) -> Result<Option<String>, String> {
    patch_opencode_text(text, &lanemux_client_block())
}

/// Insert or replace the lanemux provider without re-serializing the file.
/// Returns `None` when the block is already present and identical.
/// Public seam used by tests and by callers that already hold the desired
/// block. Never re-serializes the whole file.
fn patch_opencode_text(text: &str, block: &Value) -> Result<Option<String>, String> {
    let _: Value = serde_json::from_str(&strip_jsonc(text))
        .map_err(|error| format!("not valid JSONC: {error}"))?;
    let root_open = skip_jsonc_ws(text.as_bytes(), 0);
    if text.as_bytes().get(root_open) != Some(&b'{') {
        return Err("the root is not an object".to_owned());
    }
    let root_close = matching_brace(text.as_bytes(), root_open, b'{', b'}')
        .ok_or_else(|| "unbalanced root object".to_owned())?;

    let providers = object_key_span(text.as_bytes(), root_open, root_close, "providers");
    if let Some((_, providers_start, _providers_end)) = providers {
        if text.as_bytes().get(providers_start) != Some(&b'{') {
            return Err("`providers` is not an object".to_owned());
        }
        let providers_close = matching_brace(text.as_bytes(), providers_start, b'{', b'}')
            .ok_or_else(|| "unbalanced providers object".to_owned())?;
        if let Some((_, value_start, value_end)) =
            object_key_span(text.as_bytes(), providers_start, providers_close, "lanemux")
        {
            let current: Value = serde_json::from_str(&strip_jsonc(&text[value_start..value_end]))
                .map_err(|error| format!("lanemux block is not valid JSON: {error}"))?;
            if &current == block {
                return Ok(None);
            }
            let indent = line_indent(text, value_start);
            let replacement = indent_block(block, &indent);
            let mut output = String::with_capacity(text.len());
            output.push_str(&text[..value_start]);
            output.push_str(&replacement);
            output.push_str(&text[value_end..]);
            return Ok(Some(output));
        }

        let providers_indent = line_indent(text, providers_start);
        let property_indent = format!("{providers_indent}  ");
        let close_indent = line_indent(text, providers_close);
        let block_text = indent_block(block, &property_indent);
        let mut before = text[..providers_close].to_owned();
        let trimmed = before.trim_end();
        let empty = trimmed.ends_with('{');
        if !empty && !trimmed.ends_with(',') {
            before.push(',');
        }
        before.push('\n');
        before.push_str(&property_indent);
        before.push_str("\"lanemux\": ");
        before.push_str(&block_text);
        before.push('\n');
        before.push_str(&close_indent);
        let mut output = before;
        output.push_str(&text[providers_close..]);
        return Ok(Some(output));
    }

    // No providers object: add one at the root, preserving everything else.
    let property_indent = text
        .lines()
        .find(|line| line.trim_start().starts_with('"'))
        .map(|line| {
            line.chars()
                .take_while(|c| *c == ' ' || *c == '\t')
                .collect::<String>()
        })
        .unwrap_or_else(|| "  ".to_owned());
    let close_indent = line_indent(text, root_close);
    let providers_value = json!({ "lanemux": block });
    let block_text = indent_block(&providers_value, &property_indent);
    let mut before = text[..root_close].to_owned();
    let trimmed = before.trim_end();
    let empty = trimmed.ends_with('{');
    if !empty && !trimmed.ends_with(',') {
        before.push(',');
    }
    before.push('\n');
    before.push_str(&property_indent);
    before.push_str("\"providers\": ");
    before.push_str(&block_text);
    before.push('\n');
    before.push_str(&close_indent);
    let mut output = before;
    output.push_str(&text[root_close..]);
    Ok(Some(output))
}

fn jsonc_diff(old: &str, new: &str) -> String {
    let old_lines = old.lines().collect::<Vec<_>>();
    let new_lines = new.lines().collect::<Vec<_>>();
    let mut prefix = 0;
    while prefix < old_lines.len()
        && prefix < new_lines.len()
        && old_lines[prefix] == new_lines[prefix]
    {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < old_lines.len().saturating_sub(prefix)
        && suffix < new_lines.len().saturating_sub(prefix)
        && old_lines[old_lines.len() - 1 - suffix] == new_lines[new_lines.len() - 1 - suffix]
    {
        suffix += 1;
    }
    let mut out = String::new();
    for line in &old_lines[prefix..old_lines.len() - suffix] {
        out.push_str(&format!("- {line}\n"));
    }
    for line in &new_lines[prefix..new_lines.len() - suffix] {
        out.push_str(&format!("+ {line}\n"));
    }
    out
}

// ---- client key ---------------------------------------------------------

/// Where `init` keeps the local client key. 0600, and also the file systemd
/// reads with `EnvironmentFile=`.
pub fn client_key_path(env: &SetupEnv) -> PathBuf {
    env.home.join(".config/lanemux/lanemux.env")
}

fn parse_key_file(text: &str) -> Option<String> {
    for line in text.lines() {
        let line = line.trim();
        let Some(value) = line.strip_prefix("LANEMUX_KEY=") else {
            continue;
        };
        let value = value.trim().trim_matches('"').trim_matches('\'').trim();
        if !value.is_empty() {
            return Some(value.to_owned());
        }
    }
    None
}

fn env_file_contents(key: &Secret) -> String {
    format!(
        "# lanemux client key. Read with `lanemux key`; systemd loads it as LANEMUX_KEY.\nLANEMUX_KEY={}\n",
        key.expose()
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientKeySource {
    Environment,
    File,
    Keychain,
    Generated,
}

impl ClientKeySource {
    pub fn label(self) -> &'static str {
        match self {
            Self::Environment => "environment",
            Self::File => "file",
            Self::Keychain => "Keychain",
            Self::Generated => "generated",
        }
    }
}

#[derive(Debug)]
pub struct ClientKeyOutcome {
    pub secret: Secret,
    pub source: ClientKeySource,
    /// The durable copy, always written before the service references it.
    pub path: PathBuf,
    pub notes: Vec<String>,
}

fn keychain_client_key(env: &SetupEnv) -> Option<Secret> {
    if !env.commands_enabled {
        return None;
    }
    #[cfg(target_os = "macos")]
    {
        let output = env
            .command(
                "security",
                &[
                    "find-generic-password".to_owned(),
                    "-s".to_owned(),
                    CLIENT_KEY_SERVICE.to_owned(),
                    "-w".to_owned(),
                ],
            )
            .ok()?;
        if output.success() {
            let value = output.stdout.trim();
            if !value.is_empty() {
                return Some(Secret::new(value.to_owned()));
            }
        }
        None
    }
    #[cfg(not(target_os = "macos"))]
    {
        let output = env
            .command(
                "secret-tool",
                &[
                    "lookup".to_owned(),
                    "service".to_owned(),
                    CLIENT_KEY_SERVICE.to_owned(),
                ],
            )
            .ok()?;
        if output.success() {
            let value = output.stdout.trim();
            if !value.is_empty() {
                return Some(Secret::new(value.to_owned()));
            }
        }
        None
    }
}

fn store_keychain_client_key(env: &SetupEnv, key: &Secret) -> Result<(), String> {
    if !env.commands_enabled {
        // Tests must never touch the real Keychain/Secret Service.
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        let output = env.command(
            "security",
            &[
                "add-generic-password".to_owned(),
                "-s".to_owned(),
                CLIENT_KEY_SERVICE.to_owned(),
                "-a".to_owned(),
                "lanemux".to_owned(),
                "-w".to_owned(),
                key.expose().to_owned(),
                "-U".to_owned(),
            ],
        )?;
        if !output.success() {
            return Err(redact(key, &output.stderr));
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let output = env.command_with_stdin(
            "secret-tool",
            &[
                "store".to_owned(),
                "--label".to_owned(),
                CLIENT_KEY_SERVICE.to_owned(),
                "service".to_owned(),
                CLIENT_KEY_SERVICE.to_owned(),
                "account".to_owned(),
                "lanemux".to_owned(),
            ],
            key.expose(),
        )?;
        if !output.success() {
            return Err(redact(key, &output.stderr));
        }
    }
    Ok(())
}

/// The effective client key for this machine: environment, then the durable
/// env file, then the platform keychain.
pub fn load_client_key(env: &SetupEnv) -> Option<Secret> {
    if let Some(value) = env.env_value(CLIENT_KEY_ENV) {
        return Some(Secret::new(value.to_owned()));
    }
    if let Ok(text) = std::fs::read_to_string(client_key_path(env)) {
        if let Some(value) = parse_key_file(&text) {
            return Some(Secret::new(value));
        }
    }
    keychain_client_key(env)
}

fn existing_client_key(env: &SetupEnv) -> Option<(Secret, ClientKeySource)> {
    if let Some(value) = env.env_value(CLIENT_KEY_ENV) {
        return Some((Secret::new(value.to_owned()), ClientKeySource::Environment));
    }
    if let Ok(text) = std::fs::read_to_string(client_key_path(env)) {
        if let Some(value) = parse_key_file(&text) {
            return Some((Secret::new(value), ClientKeySource::File));
        }
    }
    keychain_client_key(env).map(|secret| (secret, ClientKeySource::Keychain))
}

fn generate_client_key() -> String {
    let mut bytes = [0u8; 32];
    #[cfg(unix)]
    {
        use std::io::Read;
        if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
            if file.read_exact(&mut bytes).is_ok() {
                return bytes.iter().map(|byte| format!("{byte:02x}")).collect();
            }
        }
    }
    // No OS entropy source: hash as much process-unique material as there is.
    let seed = format!(
        "{}:{}:{:?}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default(),
        std::thread::current().id()
    );
    let mut buffer = seed.into_bytes();
    for _ in 0..4_096 {
        buffer = crate::sha256::digest(&buffer).to_vec();
    }
    buffer.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Reuse the key if one exists and only generate when the machine has none.
/// A second `init` is therefore a no-op for the key, not a silent rotation.
pub fn ensure_client_key(env: &SetupEnv) -> anyhow::Result<ClientKeyOutcome> {
    let path = client_key_path(env);
    let mut notes = Vec::new();
    let (secret, source) = match existing_client_key(env) {
        Some(found) => found,
        None => (
            Secret::new(generate_client_key()),
            ClientKeySource::Generated,
        ),
    };
    if source != ClientKeySource::Keychain {
        // The plist cannot always read the Keychain before login, so the
        // Keychain copy is a convenience for clients, not the service seed.
        if let Err(error) = store_keychain_client_key(env, &secret) {
            notes.push(format!(
                "could not store the client key in the Keychain: {error}; \
                 the env file and service definition still carry it"
            ));
        }
    }
    write_private(&path, &env_file_contents(&secret))?;
    Ok(ClientKeyOutcome {
        secret,
        source,
        path,
        notes,
    })
}

// ---- service ------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ServiceOutcome {
    pub path: Option<PathBuf>,
    pub changed: bool,
    pub started: bool,
    pub note: String,
}

fn plist_path(env: &SetupEnv) -> PathBuf {
    env.home
        .join("Library/LaunchAgents/dev.lanemux.serve.plist")
}

fn systemd_path(env: &SetupEnv) -> PathBuf {
    env.home.join(".config/systemd/user/lanemux.service")
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn service_path(env: &SetupEnv) -> String {
    let mut segments = SERVICE_PATH_BASE
        .split(':')
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if let Some(inherited) = env.env_value("PATH") {
        // Keep the Homebrew-first base, then any inherited directory that is
        // not already covered. A longer developer PATH survives the install.
        if inherited.len() > SERVICE_PATH_BASE.len() {
            for segment in inherited.split(':').filter(|segment| !segment.is_empty()) {
                if !segments.iter().any(|existing| existing == segment) {
                    segments.push(segment.to_owned());
                }
            }
        }
    }
    segments.join(":")
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub fn render_plist(env: &SetupEnv, client_key: Option<&str>) -> String {
    let log_dir = env.home.join("Library/Logs/lanemux");
    let bin = env.lanemux_bin.display();
    let config = env.config_path.display();
    let path = service_path(env);
    let key_entry = client_key
        .map(|key| format!("    <key>{CLIENT_KEY_ENV}</key><string>{key}</string>\n"))
        .unwrap_or_default();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>dev.lanemux.serve</string>
  <key>ProgramArguments</key>
  <array>
    <string>{bin}</string>
    <string>serve</string>
    <string>--config</string>
    <string>{config}</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key><string>{path}</string>
{key_entry}  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>{}</string>
  <key>StandardErrorPath</key><string>{}</string>
</dict>
</plist>
"#,
        log_dir.join("serve.log").display(),
        log_dir.join("serve.err.log").display()
    )
}

#[cfg_attr(target_os = "macos", allow(dead_code))]
pub fn render_systemd(env: &SetupEnv, client_key: Option<&str>) -> String {
    let key_line = client_key
        .map(|key| format!("Environment={CLIENT_KEY_ENV}={key}\n"))
        .unwrap_or_default();
    format!(
        "[Unit]\nDescription=lanemux gateway\n\n[Service]\nExecStart={} serve --config {}\nEnvironmentFile={}\n{key_line}Restart=always\nRestartSec=3\n\n[Install]\nWantedBy=default.target\n",
        env.lanemux_bin.display(),
        env.config_path.display(),
        client_key_path(env).display()
    )
}

fn apple_plist_path(env: &SetupEnv) -> PathBuf {
    env.home
        .join("Library/LaunchAgents/dev.lanemux.apple.plist")
}

#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn render_apple_plist(env: &SetupEnv, helper: &Path) -> String {
    let log_dir = env.home.join("Library/Logs/lanemux");
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>dev.lanemux.apple</string>
  <key>ProgramArguments</key>
  <array>
    <string>{}</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>{}</string>
  <key>StandardErrorPath</key><string>{}</string>
</dict>
</plist>
"#,
        helper.display(),
        log_dir.join("apple.log").display(),
        log_dir.join("apple.err.log").display()
    )
}

pub fn install_apple_service(env: &SetupEnv, no_service: bool, dry_run: bool) -> ServiceOutcome {
    if no_service {
        return ServiceOutcome {
            path: None,
            changed: false,
            started: false,
            note: "service skipped (--no-service)".to_owned(),
        };
    }
    if !cfg!(target_os = "macos") {
        return ServiceOutcome {
            path: None,
            changed: false,
            started: false,
            note: "apple bridge is macOS-only".to_owned(),
        };
    }
    let Some(helper) = helper_bin(env) else {
        return ServiceOutcome {
            path: None,
            changed: false,
            started: false,
            note: "lanemux-apple is not installed".to_owned(),
        };
    };
    // The helper path is only read inside the macOS block; keep the binding
    // used on other platforms so clippy stays quiet.
    let _ = &helper;

    if dry_run {
        return ServiceOutcome {
            path: Some(apple_plist_path(env)),
            changed: false,
            started: false,
            note: "would install (dry run)".to_owned(),
        };
    }

    #[cfg(target_os = "macos")]
    {
        let _ = std::fs::create_dir_all(env.home.join("Library/Logs/lanemux"));
        let path = apple_plist_path(env);
        let contents = render_apple_plist(env, &helper);
        let changed = std::fs::read_to_string(&path)
            .map(|existing| existing != contents)
            .unwrap_or(true);
        if changed {
            if let Err(error) = write_plain(&path, &contents) {
                return ServiceOutcome {
                    path: Some(path),
                    changed: false,
                    started: false,
                    note: format!("could not write plist: {error}"),
                };
            }
        }
        let mut started = false;
        if changed && env.commands_enabled {
            let args = vec![
                "bootstrap".to_owned(),
                format!("gui/{}", uid()),
                path.display().to_string(),
            ];
            started = env
                .command("launchctl", &args)
                .map(|output| output.success())
                .unwrap_or(false);
        }
        ServiceOutcome {
            path: Some(path),
            changed,
            started,
            note: if changed {
                "launchd agent written".to_owned()
            } else {
                "launchd agent unchanged".to_owned()
            },
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        unreachable!("the platform check above returns before this block")
    }
}

pub fn install_service(env: &SetupEnv, no_service: bool, dry_run: bool) -> ServiceOutcome {
    if no_service {
        return ServiceOutcome {
            path: None,
            changed: false,
            started: false,
            note: "service skipped (--no-service)".to_owned(),
        };
    }
    if dry_run {
        #[cfg(target_os = "macos")]
        let path = plist_path(env);
        #[cfg(not(target_os = "macos"))]
        let path = systemd_path(env);
        return ServiceOutcome {
            path: Some(path),
            changed: false,
            started: false,
            note: "would install (dry run)".to_owned(),
        };
    }
    let client_key = load_client_key(env);
    let client_key = client_key.as_ref().map(Secret::expose);
    #[cfg(target_os = "macos")]
    {
        let path = plist_path(env);
        let contents = render_plist(env, client_key);
        if std::fs::create_dir_all(env.home.join("Library/Logs/lanemux")).is_err() {
            // Logs are a convenience; the service still works without them.
        }
        let changed = std::fs::read_to_string(&path)
            .map(|existing| existing != contents)
            .unwrap_or(true);
        if changed {
            if let Err(error) = write_private(&path, &contents) {
                return ServiceOutcome {
                    path: Some(path),
                    changed: false,
                    started: false,
                    note: format!("could not write plist: {error}"),
                };
            }
        }
        let mut started = false;
        if env.commands_enabled {
            // A LaunchAgent captures its environment at bootstrap time.
            // `bootstrap` refuses an already-loaded label and `kickstart -k`
            // starts the process with the *old* environment, so a rotated
            // `LANEMUX_KEY` would leave a service that rejects every client.
            // Boot the label out first, then bootstrap the plist we just wrote.
            let _ = env.command(
                "launchctl",
                &[
                    "bootout".to_owned(),
                    format!("gui/{}", uid()),
                    path.display().to_string(),
                ],
            );
            let args = vec![
                "bootstrap".to_owned(),
                format!("gui/{}", uid()),
                path.display().to_string(),
            ];
            started = env
                .command("launchctl", &args)
                .map(|output| output.success())
                .unwrap_or(false);
        }
        ServiceOutcome {
            path: Some(path),
            changed,
            started,
            note: if changed {
                "launchd agent written".to_owned()
            } else {
                "launchd agent unchanged".to_owned()
            },
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let path = systemd_path(env);
        let contents = render_systemd(env, client_key);
        let changed = std::fs::read_to_string(&path)
            .map(|existing| existing != contents)
            .unwrap_or(true);
        if changed {
            if let Err(error) = write_private(&path, &contents) {
                return ServiceOutcome {
                    path: Some(path),
                    changed: false,
                    started: false,
                    note: format!("could not write unit: {error}"),
                };
            }
        }
        let mut started = false;
        if changed && env.commands_enabled {
            let _ = env.command(
                "systemctl",
                &["--user".to_owned(), "daemon-reload".to_owned()],
            );
            started = env
                .command(
                    "systemctl",
                    &[
                        "--user".to_owned(),
                        "enable".to_owned(),
                        "--now".to_owned(),
                        "lanemux.service".to_owned(),
                    ],
                )
                .map(|output| output.success())
                .unwrap_or(false);
        }
        ServiceOutcome {
            path: Some(path),
            changed,
            started,
            note: if changed {
                "systemd unit written".to_owned()
            } else {
                "systemd unit unchanged".to_owned()
            },
        }
    }
}

#[cfg(target_os = "macos")]
fn uid() -> u32 {
    #[cfg(unix)]
    {
        // SAFETY: getuid is always safe and does not touch memory.
        unsafe { libc_getuid() }
    }
    #[cfg(not(unix))]
    {
        0
    }
}

#[cfg(target_os = "macos")]
unsafe fn libc_getuid() -> u32 {
    // Avoid a libc dependency for a single call.
    unsafe extern "C" {
        fn getuid() -> u32;
    }
    unsafe { getuid() }
}

pub fn uninstall_service(env: &SetupEnv) -> anyhow::Result<Option<PathBuf>> {
    let path = if cfg!(target_os = "macos") {
        plist_path(env)
    } else {
        systemd_path(env)
    };
    let existed = path.exists();
    if existed {
        let _ = std::fs::remove_file(&path);
    }
    if existed && env.commands_enabled {
        #[cfg(target_os = "macos")]
        {
            let _ = env.command(
                "launchctl",
                &[
                    "bootout".to_owned(),
                    format!("gui/{}", uid()),
                    path.display().to_string(),
                ],
            );
        }
        #[cfg(not(target_os = "macos"))]
        {
            let _ = env.command(
                "systemctl",
                &[
                    "--user".to_owned(),
                    "disable".to_owned(),
                    "--now".to_owned(),
                    "lanemux.service".to_owned(),
                ],
            );
        }
    }
    #[cfg(target_os = "macos")]
    {
        let apple = apple_plist_path(env);
        if apple.exists() {
            let _ = std::fs::remove_file(&apple);
            if env.commands_enabled {
                let _ = env.command(
                    "launchctl",
                    &[
                        "bootout".to_owned(),
                        format!("gui/{}", uid()),
                        apple.display().to_string(),
                    ],
                );
            }
        }
    }
    Ok(existed.then_some(path))
}

// ---- cli on PATH --------------------------------------------------------

/// Ask the user's shell, not this process. The owner's bug was exactly this
/// divergence: a login shell found `lanemux`, an interactive shell did not,
/// because `.zshrc` replaced `PATH` instead of appending to it. Inspecting
/// `std::env::var("PATH")` here would see the caller's PATH and call it fine.
pub const SHELL_LOOKUP_COMMAND: &str = "printf '\\n%s\\n' \"$(command -v lanemux)\"";
/// The interactive PATH. The delimiters keep rc-file chatter on stdout from
/// being mistaken for the answer.
pub const SHELL_PATH_COMMAND: &str = "printf '\\n%s\\n' \"$PATH\"";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliPathStatus {
    pub shell: String,
    pub login: Option<PathBuf>,
    pub interactive: Option<PathBuf>,
    /// True only when both probes actually ran. False means "unknown", never
    /// "absent": init must not fail on a machine where it could not look.
    pub probed: bool,
}

impl CliPathStatus {
    /// The failure this milestone exists for: visible to a login shell only.
    pub fn diverges(&self) -> bool {
        self.probed && self.login.is_some() && self.interactive.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliPathOutcome {
    /// An interactive shell already resolves the binary; nothing was written.
    Reachable { path: PathBuf },
    /// A symlink was created (or already pointed at the binary).
    Linked { link: PathBuf, target: PathBuf },
    /// `--dry-run` found a directory; nothing was written.
    WouldLink { link: PathBuf, target: PathBuf },
    /// No writable directory on the interactive PATH. The CLI stays
    /// unreachable until the printed line is added by hand.
    Unreachable { export_line: String },
    /// The shell probes could not run, so reachability is unknown.
    Unknown { reason: String },
}

fn shell_program(env: &SetupEnv) -> String {
    let fallback = if cfg!(target_os = "macos") {
        "/bin/zsh"
    } else {
        "/bin/sh"
    };
    // fish, nu, csh and friends cannot run the POSIX probe below. Their users
    // still get an answer: ask a login shell this code can actually parse.
    let posix = |shell: &str| {
        Path::new(shell)
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                matches!(
                    name.trim_start_matches('-'),
                    "sh" | "bash" | "zsh" | "dash" | "ksh" | "ash" | "mksh"
                )
            })
    };
    match env.env_value("SHELL") {
        Some(shell) if shell.contains('/') => {
            if Path::new(shell).is_file() && posix(shell) {
                shell.to_owned()
            } else {
                fallback.to_owned()
            }
        }
        Some(shell) if posix(shell) => shell.to_owned(),
        _ => fallback.to_owned(),
    }
}

fn probe_shell(
    env: &SetupEnv,
    shell: &str,
    flags: &str,
    command: &str,
) -> Result<CommandOutput, String> {
    env.runner
        .run(shell, &[flags.to_owned(), command.to_owned()], None)
}

fn parse_shell_path(output: &CommandOutput) -> Option<PathBuf> {
    // rc files may print banners; the probe's own answer is the last non-empty
    // line.
    let line = output
        .stdout
        .lines()
        .map(str::trim)
        .rev()
        .find(|line| !line.is_empty())?;
    let path = PathBuf::from(line);
    path.is_absolute().then_some(path)
}

pub fn detect_cli_path(env: &SetupEnv) -> CliPathStatus {
    let mut status = CliPathStatus {
        shell: shell_program(env),
        ..CliPathStatus::default()
    };
    if !env.commands_enabled {
        return status;
    }
    let login = probe_shell(env, &status.shell, "-lc", SHELL_LOOKUP_COMMAND);
    let interactive = probe_shell(env, &status.shell, "-ic", SHELL_LOOKUP_COMMAND);
    if let (Ok(login), Ok(interactive)) = (login, interactive) {
        status.probed = true;
        status.login = parse_shell_path(&login);
        status.interactive = parse_shell_path(&interactive);
    }
    status
}

fn interactive_path_dirs(env: &SetupEnv, shell: &str) -> Option<Vec<PathBuf>> {
    let output = probe_shell(env, shell, "-ic", SHELL_PATH_COMMAND).ok()?;
    let line = output
        .stdout
        .lines()
        .map(str::trim)
        .rev()
        .find(|line| !line.is_empty())?;
    let dirs = line
        .split(':')
        .filter(|entry| !entry.is_empty())
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .collect::<Vec<_>>();
    (!dirs.is_empty()).then_some(dirs)
}

fn preferred_cli_dirs(env: &SetupEnv) -> Vec<PathBuf> {
    vec![
        PathBuf::from("/opt/homebrew/bin"),
        PathBuf::from("/usr/local/bin"),
        env.home.join(".local/bin"),
    ]
}

fn cli_candidates(env: &SetupEnv, path_dirs: &[PathBuf]) -> Vec<PathBuf> {
    let mut candidates: Vec<PathBuf> = Vec::new();
    for preferred in preferred_cli_dirs(env) {
        if path_dirs.contains(&preferred) && !candidates.contains(&preferred) {
            candidates.push(preferred);
        }
    }
    for dir in path_dirs {
        if !candidates.contains(dir) {
            candidates.push(dir.clone());
        }
    }
    candidates
}

fn directory_is_writable(dir: &Path, probe_write: bool) -> bool {
    if !dir.is_dir() {
        return false;
    }
    if !probe_write {
        return !std::fs::metadata(dir)
            .map(|metadata| metadata.permissions().readonly())
            .unwrap_or(true);
    }
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let name = format!(
        ".lanemux-write-probe-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let path = dir.join(name);
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
    {
        Ok(_) => {
            let _ = std::fs::remove_file(&path);
            true
        }
        Err(_) => false,
    }
}

fn symlink_binary(dir: &Path, target: &Path) -> Result<PathBuf, String> {
    let link = dir.join("lanemux");
    if let Ok(metadata) = std::fs::symlink_metadata(&link) {
        let already_ours = metadata.file_type().is_symlink()
            && std::fs::read_link(&link)
                .map(|existing| existing == target)
                .unwrap_or(false);
        if already_ours {
            return Ok(link);
        }
        return Err(format!(
            "{} already exists and is not a link to {}",
            link.display(),
            target.display()
        ));
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, &link)
            .map_err(|error| format!("{}: {error}", link.display()))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::copy(target, &link).map_err(|error| format!("{}: {error}", link.display()))?;
    }
    Ok(link)
}

fn cli_export_line(env: &SetupEnv) -> String {
    let directory = env.lanemux_bin.parent().unwrap_or_else(|| Path::new(""));
    let shown = if directory == env.home {
        "$HOME".to_owned()
    } else if let Ok(relative) = directory.strip_prefix(&env.home) {
        format!("$HOME/{}", relative.display())
    } else {
        directory.display().to_string()
    };
    format!("export PATH=\"{shown}:$PATH\"")
}

/// Leave the machine in a state where `lanemux` resolves in an interactive
/// shell. A symlink into a directory that shell already searches is preferred:
/// it is one reversible file, and no dotfile is ever rewritten.
pub fn ensure_cli_on_path(env: &SetupEnv, dry_run: bool) -> CliPathOutcome {
    let status = detect_cli_path(env);
    if let Some(path) = status.interactive {
        return CliPathOutcome::Reachable { path };
    }
    if !status.probed {
        return CliPathOutcome::Unknown {
            reason: format!("could not run {} -lc / -ic", status.shell),
        };
    }
    let Some(path_dirs) = interactive_path_dirs(env, &status.shell) else {
        return CliPathOutcome::Unreachable {
            export_line: cli_export_line(env),
        };
    };
    let target = if env.lanemux_bin.is_absolute() {
        env.lanemux_bin.clone()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(&env.lanemux_bin))
            .unwrap_or_else(|_| env.lanemux_bin.clone())
    };
    for dir in cli_candidates(env, &path_dirs) {
        if !directory_is_writable(&dir, !dry_run) {
            continue;
        }
        if dry_run {
            return CliPathOutcome::WouldLink {
                link: dir.join("lanemux"),
                target,
            };
        }
        if let Ok(link) = symlink_binary(&dir, &target) {
            return CliPathOutcome::Linked { link, target };
        }
    }
    CliPathOutcome::Unreachable {
        export_line: cli_export_line(env),
    }
}

// ---- init ---------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct InitOptions {
    pub yes: bool,
    pub dry_run: bool,
    pub no_service: bool,
    pub no_probe: bool,
    pub print_config: bool,
    pub providers: Vec<String>,
    pub allow_paid: bool,
    /// Write `direct_token_fallback = true` for the copilot provider. Never
    /// read from the environment, so enabling it is one explicit action.
    pub copilot_direct: bool,
    pub force: bool,
    pub config_path: Option<PathBuf>,
}

#[derive(Debug)]
pub struct InitOutcome {
    pub verified: Vec<VerifiedProvider>,
    pub config_path: PathBuf,
    pub config_changed: bool,
    pub wired: bool,
    pub service: ServiceOutcome,
    pub smoked: Option<SmokeResult>,
    pub healthy: bool,
    pub notes: Vec<String>,
    /// Exact `provider <id>: added <field> = <value> (preset)` lines, also
    /// printed, so a test can assert what an upgrade made visible.
    pub preset_additions: Vec<String>,
    /// What init did (or could not do) about reaching the CLI from a shell.
    pub cli: Option<CliPathOutcome>,
}

#[derive(Debug, Clone)]
pub struct SmokeResult {
    pub endpoint: String,
    pub mode: String,
    pub latency_ms: u64,
}

pub async fn run_init(env: &SetupEnv, options: &InitOptions) -> anyhow::Result<InitOutcome> {
    run_init_with_compression(env, options, CompressionDefault::Inherit).await
}

pub async fn run_init_with_compression(
    env: &SetupEnv,
    options: &InitOptions,
    compression_default: CompressionDefault,
) -> anyhow::Result<InitOutcome> {
    let mut notes = Vec::new();
    println!("lanemux init");
    // Before anything can fail: an install the user cannot invoke is not an
    // install. `--print-config` promises to write nothing, so it is exempt.
    let cli = if options.print_config {
        None
    } else {
        Some(ensure_cli_on_path(env, options.dry_run))
    };
    let mut cli_ok = true;
    if let Some(outcome) = &cli {
        match outcome {
            CliPathOutcome::Reachable { path } => {
                println!("  ✓ cli on PATH: {}", path.display());
            }
            CliPathOutcome::Linked { link, target } => {
                println!(
                    "  ✓ cli on PATH: linked {} → {}",
                    link.display(),
                    target.display()
                );
            }
            CliPathOutcome::WouldLink { link, target } => {
                println!(
                    "  · cli: would link {} → {}",
                    link.display(),
                    target.display()
                );
            }
            CliPathOutcome::Unreachable { export_line } => {
                println!(
                    "  ✗ cli not on PATH: the CLI is not reachable from an interactive shell until you add:"
                );
                println!("      {export_line}");
                notes.push(format!(
                    "cli not on PATH; add {export_line} and run `lanemux init` again — \
                     until then the CLI is not reachable"
                ));
                cli_ok = false;
            }
            CliPathOutcome::Unknown { reason } => {
                println!("  · cli: could not check PATH reachability ({reason})");
            }
        }
    }
    let config_path = options
        .config_path
        .clone()
        .unwrap_or_else(|| env.config_path.clone());
    // The flag is the only way to turn the fallback on. An existing explicit
    // `true` is preserved so a re-run without the flag never silently disables
    // a deliberate opt-in; a `false` can never become `true` without the flag.
    let existing_config = std::fs::read_to_string(&config_path).ok();
    // Preset fields the file predates. Computed once, before detection can
    // change anything, and applied as a plain additive patch so comments and
    // user overrides survive.
    let preset_patch =
        existing_config
            .as_deref()
            .and_then(|text| match patch_preset_fields(text) {
                Ok(patch) => patch,
                Err(error) => {
                    notes.push(format!("preset reconciliation skipped: {error}"));
                    None
                }
            });
    let copilot_direct = options.copilot_direct
        || existing_config
            .as_deref()
            .is_some_and(copilot_direct_enabled);
    println!("\n  detecting credentials");
    let mut detection = detect(env, &options.providers).await;
    if !options.yes && env.interactive {
        prompt_missing(env, &mut detection, &options.providers);
    }
    for provider in &detection.providers {
        let key = provider.masked_key().unwrap_or_else(|| "no key".to_owned());
        println!("  ✓ {:<16} from {} ({key})", provider.id, provider.source);
    }
    for note in &detection.notes {
        println!("  · {note}");
    }
    notes.extend(detection.notes);
    if copilot_direct {
        println!(
            "\n  Copilot direct-credential fallback: LANEMUX will send the GitHub CLI token\n  (`gh auth token`) directly to the Copilot account host with the VS Code Copilot\n  identity headers (Copilot-Integration-Id: vscode-chat, Editor-Version: vscode/1.104.1,\n  Editor-Plugin-Version: copilot-chat/0.48.1). That is a terms-of-service judgement you\n  are making; it stays off unless direct_token_fallback = true is written."
        );
    }

    // The bridge is its own LaunchAgent. If the helper is installed but not
    // running yet, start it before verification so this first `init` can see
    // its real availability instead of asking the user to run init twice.
    let apple_base = detection
        .providers
        .iter()
        .find(|provider| provider.id == "apple")
        .map(|provider| provider.base_url.clone());
    let apple_service = if options.print_config {
        None
    } else {
        apple_base
            .as_ref()
            .map(|_| install_apple_service(env, options.no_service, options.dry_run))
    };
    if let Some(base) = &apple_base {
        if !options.print_config && !options.no_service && !options.dry_run {
            wait_for_apple_health(&env.client, base, Duration::from_secs(4)).await;
        }
    }

    if detection.providers.is_empty() {
        println!("  no credentials detected");
        return Ok(InitOutcome {
            verified: Vec::new(),
            config_path: options
                .config_path
                .clone()
                .unwrap_or_else(|| env.config_path.clone()),
            config_changed: false,
            wired: false,
            service: ServiceOutcome {
                path: None,
                changed: false,
                started: false,
                note: "not installed".to_owned(),
            },
            smoked: None,
            healthy: false,
            notes,
            preset_additions: Vec::new(),
            cli: cli.clone(),
        });
    }

    println!("\n  verifying");
    let mut verified =
        verify_with_client(&detection.providers, env.client.clone(), copilot_direct).await;
    for provider in &verified {
        match &provider.failure {
            None => {
                let note = provider
                    .auth_note
                    .as_deref()
                    .map(|note| format!(" ({note})"))
                    .unwrap_or_default();
                println!(
                    "  ✓ {:<16} {} models, {} free{}",
                    provider.detected.id, provider.models, provider.free_models, note
                );
            }
            Some(failure) => println!(
                "  ✗ {:<16} {}: {}",
                provider.detected.id,
                failure.kind(),
                failure.message()
            ),
        }
    }
    let usable = verified
        .iter()
        .filter(|provider| provider.usable(options.allow_paid))
        .count();
    if usable == 0 {
        notes
            .push("no provider passed verification; set a key or start a local runtime".to_owned());
    }

    let opencode_detected = opencode_config_detected(env);
    let existing_auth = existing_config.as_deref().and_then(existing_server_auth);
    let auth = select_server_auth(existing_config.as_deref(), opencode_detected);
    if auth == Some(AuthMode::None) {
        notes.push(format!(
            "server.auth = \"none\" on loopback: OpenCode was detected and cannot send a \
             bearer header; any process running as this user can use the gateway without \
             a key. To switch back, set [server] auth = \"bearer\" in {} and restart the \
             service; the trade-off is that OpenCode would then fail again, because it \
             does not send an Authorization header for this custom provider.",
            config_path.display()
        ));
    } else if existing_auth == Some(AuthMode::Bearer) && opencode_detected {
        notes.push(
            "server.auth = \"bearer\" kept because the existing config sets it explicitly; \
             OpenCode cannot authenticate against this gateway until it can send a header"
                .to_owned(),
        );
    }

    let config = render_config_with_compression(
        &verified,
        options.allow_paid,
        copilot_direct,
        auth,
        compression_default,
    );

    if options.print_config {
        print!("{config}");
        return Ok(InitOutcome {
            verified,
            config_path,
            config_changed: false,
            wired: false,
            service: ServiceOutcome {
                path: None,
                changed: false,
                started: false,
                note: "config printed, nothing written".to_owned(),
            },
            smoked: None,
            healthy: usable > 0,
            notes,
            preset_additions: Vec::new(),
            cli: cli.clone(),
        });
    }

    if usable == 0 {
        println!("  setup stopped: no provider passed verification");
        return Ok(InitOutcome {
            verified,
            config_path,
            config_changed: false,
            wired: false,
            service: ServiceOutcome {
                path: None,
                changed: false,
                started: false,
                note: "not installed (no providers)".to_owned(),
            },
            smoked: None,
            healthy: false,
            notes,
            preset_additions: Vec::new(),
            cli: cli.clone(),
        });
    }

    // Admit before writing, per the setup pipeline. Evidence updates the
    // smoke request's eligibility as well.
    let mut evidence =
        Evidence::from_records(store::load_evidence(&env.db_path()).unwrap_or_default());
    if !options.no_probe {
        let providers = build_runtime_providers(env, &verified, options.allow_paid, copilot_direct);
        let price_book = PriceBook::default();
        let catalog = catalog::discover(&providers, Duration::from_secs(8), &price_book).await;
        let admission_options = AdmissionOptions {
            all: false,
            free_only: true,
            provider: None,
            dry_run: options.dry_run,
            run_context: true,
            max_models_per_provider: 64,
        };
        let outcomes =
            crate::admission::run(&providers, &catalog, &evidence, None, &admission_options).await;
        let checked = outcomes.iter().filter(|outcome| !outcome.skipped).count();
        let passed = outcomes
            .iter()
            .filter(|outcome| outcome.probes.smoke_passed())
            .count();
        let unproven = outcomes
            .iter()
            .filter(|outcome| outcome.probes.smoke_inconclusive())
            .count();
        let reason = outcomes
            .iter()
            .find_map(|outcome| outcome.probes.unproven_reason());
        println!(
            "\n  probing free models: {} checked, {} passed smoke, {} unproven{}",
            checked,
            passed,
            unproven,
            reason
                .as_deref()
                .map(|reason| format!(" ({reason})"))
                .unwrap_or_default()
        );
        if !options.dry_run {
            crate::admission::persist_to_path(&env.db_path(), &outcomes)?;
        }
        for outcome in &outcomes {
            evidence.insert(
                &outcome.provider,
                &outcome.model,
                &outcome.version,
                outcome.probes.clone(),
            );
        }
    }

    if options.dry_run {
        if let Ok(existing) = std::fs::read_to_string(&config_path) {
            println!("\n  proposed config diff ({}):", config_path.display());
            print!("{}", jsonc_diff(&existing, &config));
        } else {
            println!("\n  dry run: would write {config_path:?}");
        }
        let client_path = opencode_path(env);
        let client_auth = auth.unwrap_or(AuthMode::Bearer);
        let _ = wire_opencode(env, &client_path, client_auth, options, &mut notes)?;
        println!(
            "  key: would create {} (0600) and wire it in; `lanemux key` prints it",
            client_key_path(env).display()
        );
        let mut service_env = env.clone();
        service_env.config_path = config_path.clone();
        let service_plan = install_service(&service_env, options.no_service, true);
        if let Some(path) = service_plan.path {
            println!(
                "  would install service: {} ({})",
                path.display(),
                service_plan.note
            );
            let preview = if cfg!(target_os = "macos") {
                render_plist(&service_env, Some("__lanemux_key__"))
            } else {
                render_systemd(&service_env, Some("__lanemux_key__"))
            };
            println!(
                "  --- {} (preview; install writes the real key) ---",
                path.display()
            );
            print!("{preview}");
            println!("  ---");
        }
        let providers = build_runtime_providers(env, &verified, options.allow_paid, copilot_direct);
        let smoked = if usable > 0 {
            match smoke(env, &providers, &evidence).await {
                Ok(result) => {
                    println!(
                        "  smoke: {} mode={} {}ms",
                        result.endpoint, result.mode, result.latency_ms
                    );
                    Some(result)
                }
                Err(error) => {
                    println!("  smoke: {error}");
                    notes.push(format!("smoke: {error}"));
                    None
                }
            }
        } else {
            None
        };
        let preset_additions = preset_patch
            .as_ref()
            .map(|patch| {
                patch
                    .additions
                    .iter()
                    .map(|(id, addition)| addition.log_line(id))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if !preset_additions.is_empty() {
            println!("\n  preset reconciliation (would add):");
            for line in &preset_additions {
                println!("  {line}");
            }
        }
        println!("  dry run: nothing written");
        return Ok(InitOutcome {
            verified,
            config_path,
            config_changed: false,
            wired: false,
            service: ServiceOutcome {
                path: None,
                changed: false,
                started: false,
                note: "dry run".to_owned(),
            },
            smoked,
            healthy: usable > 0,
            notes,
            preset_additions,
            cli: cli.clone(),
        });
    }

    // Keys first: the config only ever holds references.
    let mut key_failures = HashMap::new();
    for provider in verified.iter().filter(|p| p.usable(options.allow_paid)) {
        if let Err(error) = store_secret(env, &provider.detected) {
            key_failures.insert(provider.detected.id.clone(), error);
        }
    }
    for (id, error) in &key_failures {
        notes.push(format!("{id}: keychain write failed: {error}"));
    }
    verified.retain(|provider| !key_failures.contains_key(&provider.detected.id));
    if !verified
        .iter()
        .any(|provider| provider.usable(options.allow_paid))
    {
        notes.push("no provider survived keychain writes; setup stopped".to_owned());
        return Ok(InitOutcome {
            verified,
            config_path,
            config_changed: false,
            wired: false,
            service: ServiceOutcome {
                path: None,
                changed: false,
                started: false,
                note: "not installed (no keys stored)".to_owned(),
            },
            smoked: None,
            healthy: false,
            notes,
            preset_additions: Vec::new(),
            cli: cli.clone(),
        });
    }
    let config = render_config_with_compression(
        &verified,
        options.allow_paid,
        copilot_direct,
        auth,
        compression_default,
    );

    let rendered_value: toml::Value = toml::from_str(&config)?;
    let mut preset_additions = Vec::new();
    let mut preset_applied = false;
    if let Some(patch) = &preset_patch {
        preset_additions = patch
            .additions
            .iter()
            .map(|(id, addition)| addition.log_line(id))
            .collect();
        let patched_value: toml::Value = toml::from_str(&patch.text)?;
        if config_reconciled(&patched_value, &rendered_value) {
            // The additions are the only difference. Keep the user's text,
            // comments and ordering, and back the file up first.
            println!("\n  preset reconciliation ({}):", config_path.display());
            for line in &preset_additions {
                println!("  {line}");
            }
            let backup = backup_config(&config_path)?;
            write_private(&config_path, &patch.text)?;
            println!(
                "  ✓ wrote {} (0600; backup {})",
                config_path.display(),
                backup.display()
            );
            preset_applied = true;
        } else {
            // Something else also drifted (a new provider, a changed table).
            // The full render below applies the whole change and already
            // contains these fields.
            for line in &preset_additions {
                println!("  {line}");
            }
        }
    }

    let existing = std::fs::read_to_string(&config_path).ok();
    // Compare semantics, not text: a hand-maintained file may order fields
    // differently or carry extra tables, and a preset patch deliberately
    // leaves those alone. A missing field or a changed value is real drift.
    let existing_value = existing
        .as_deref()
        .and_then(|text| toml::from_str::<toml::Value>(text).ok());
    let up_to_date = existing_value.is_some_and(|value| config_reconciled(&value, &rendered_value));
    let changed = preset_applied || !up_to_date;
    let mut config_ready = !changed || preset_applied;
    if preset_applied {
        println!(
            "  ✓ config reconciled ({} preset field(s))",
            preset_additions.len()
        );
    } else if changed {
        if let Some(existing) = &existing {
            println!("\n  proposed config diff ({}):", config_path.display());
            print!("{}", jsonc_diff(existing, &config));
            let apply = options.force || options.yes || prompt_yes(env);
            if !apply {
                notes.push("config drift not applied; rerun with --yes or --force".to_owned());
            } else {
                write_private(&config_path, &config)?;
                config_ready = true;
                println!("  ✓ wrote {} (0600)", config_path.display());
            }
        } else {
            write_private(&config_path, &config)?;
            config_ready = true;
            println!("  ✓ wrote {} (0600)", config_path.display());
        }
    } else {
        println!("  ✓ config unchanged ({})", config_path.display());
    }

    if !config_ready {
        notes.push(
            "config not applied; service and smoke skipped to avoid a half-finished setup"
                .to_owned(),
        );
        return Ok(InitOutcome {
            verified,
            config_path,
            config_changed: changed,
            wired: false,
            service: ServiceOutcome {
                path: None,
                changed: false,
                started: false,
                note: "not installed (config not applied)".to_owned(),
            },
            smoked: None,
            healthy: false,
            notes,
            preset_additions,
            cli: cli.clone(),
        });
    }

    let client_key = ensure_client_key(env)?;
    for note in &client_key.notes {
        println!("  · {note}");
        notes.push(note.clone());
    }
    println!(
        "  key: {} in {} (0600, {}); print it with `lanemux key`",
        CLIENT_KEY_ENV,
        client_key.path.display(),
        client_key.source.label()
    );

    let client_config = opencode_path(env);
    let client_auth = auth.unwrap_or(AuthMode::Bearer);
    let wired = wire_opencode(env, &client_config, client_auth, options, &mut notes)?;

    let mut service_env = env.clone();
    service_env.config_path = config_path.clone();
    let service = install_service(&service_env, options.no_service, options.dry_run);

    let mut smoke_error = None;
    let smoked = if usable > 0 {
        let providers = build_runtime_providers(env, &verified, options.allow_paid, copilot_direct);
        match smoke(env, &providers, &evidence).await {
            Ok(result) => {
                println!(
                    "\n  ready → http://127.0.0.1:8787/v1\n  first request: {} mode={} {}ms",
                    result.endpoint, result.mode, result.latency_ms
                );
                Some(result)
            }
            Err(error) => {
                println!("\n  smoke: {error}");
                notes.push(format!("smoke: {error}"));
                smoke_error = Some(error.to_string());
                None
            }
        }
    } else {
        None
    };

    let healthy = usable > 0 && smoked.is_some() && cli_ok;
    let compression = match compression_default {
        CompressionDefault::Inherit => "caveman",
        CompressionDefault::Off => "off (master switch)",
        CompressionDefault::Caveman => "caveman",
        CompressionDefault::Terse => "terse",
    };
    println!("  compression: {compression} (all modes; set per request with a `-raw` model id)");
    if let Some(path) = &service.path {
        println!("  service: {} ({})", path.display(), service.note);
    } else if options.no_service {
        println!(
            "  service: not installed (--no-service); run `lanemux init --yes` to install it non-interactively"
        );
    }
    if let Some(apple) = &apple_service {
        if let Some(path) = &apple.path {
            println!("  apple service: {} ({})", path.display(), apple.note);
        } else {
            println!("  apple service: {}", apple.note);
        }
    }
    for note in &notes {
        println!("  · {note}");
    }
    if !healthy {
        if !cli_ok {
            println!("  setup is not finished: the CLI is not on the interactive PATH (see above)");
        } else {
            match &smoke_error {
                Some(error) => println!("  setup is not finished: {error}"),
                None => println!("  setup is not finished: no provider answered a smoke request"),
            }
        }
    }

    Ok(InitOutcome {
        verified,
        config_path,
        config_changed: changed,
        wired,
        service,
        smoked,
        healthy,
        notes,
        preset_additions,
        cli,
    })
}

fn prompt_missing(_env: &SetupEnv, detection: &mut DetectReport, filter: &[String]) {
    const CANDIDATES: &[&str] = &[
        "openrouter",
        "groq",
        "cerebras",
        "together",
        "mistral",
        "deepseek",
        "gemini",
        "openai",
    ];
    use std::io::Write;
    for id in CANDIDATES {
        if !filter.is_empty() && !filter.iter().any(|wanted| wanted == id) {
            continue;
        }
        if detection
            .providers
            .iter()
            .any(|provider| provider.id == *id)
        {
            continue;
        }
        let Some(preset) = preset_for(id) else {
            continue;
        };
        print!("  · {id:<16} paste a key, or leave blank to skip: ");
        let _ = std::io::stdout().flush();
        let mut answer = String::new();
        if std::io::stdin().read_line(&mut answer).is_err() {
            return;
        }
        let answer = answer.trim();
        if answer.is_empty() {
            continue;
        }
        detection.providers.push(DetectedProvider {
            id: (*id).to_owned(),
            base_url: preset.base_url.to_owned(),
            source: "prompt".to_owned(),
            auth: detected_auth(preset),
            secret: Some(Secret::new(answer)),
            free: free_rule(preset),
            limits: limits(preset),
            pricing: preset.pricing,
            metered: preset.metered,
            preset: Some(preset.name.to_owned()),
        });
    }
    detection
        .providers
        .sort_by(|left, right| left.id.cmp(&right.id));
}

fn prompt_yes(env: &SetupEnv) -> bool {
    if !env.interactive {
        return false;
    }
    use std::io::Write;
    print!("  apply? [y/N] ");
    let _ = std::io::stdout().flush();
    let mut answer = String::new();
    if std::io::stdin().read_line(&mut answer).is_err() {
        return false;
    }
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

fn wire_opencode(
    env: &SetupEnv,
    path: &Path,
    auth: AuthMode,
    options: &InitOptions,
    notes: &mut Vec<String>,
) -> anyhow::Result<bool> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(_) => return Ok(false),
    };
    let block = lanemux_client_block_for(auth);
    let rendered = match patch_opencode_text(&text, &block) {
        Ok(Some(rendered)) => rendered,
        Ok(None) => return Ok(false),
        Err(error) => {
            notes.push(format!(
                "client config {}: {error}; not touched, paste this block manually:",
                path.display()
            ));
            println!("\n  proposed client block for {}", path.display());
            println!("{}", serde_json::to_string_pretty(&block)?);
            return Ok(false);
        }
    };
    println!("\n  proposed client block for {}", path.display());
    println!("{}", serde_json::to_string_pretty(&block)?);
    println!("  diff:");
    print!("{}", jsonc_diff(&text, &rendered));
    if options.dry_run || options.print_config {
        return Ok(false);
    }
    let apply = options.force || options.yes || prompt_yes(env);
    if !apply {
        notes.push(format!(
            "client {} not patched; rerun with --yes to apply",
            path.display()
        ));
        return Ok(false);
    }
    let backup = path.with_extension("jsonc.bak");
    std::fs::copy(path, &backup).with_context(|| format!("backing up {}", path.display()))?;
    write_plain(path, &rendered)?;
    println!(
        "  ✓ patched {} (backup: {})",
        path.display(),
        backup.display()
    );
    Ok(true)
}

fn build_runtime_providers(
    env: &SetupEnv,
    verified: &[VerifiedProvider],
    allow_paid: bool,
    copilot_direct: bool,
) -> Vec<Arc<dyn Provider>> {
    let client = env.client.clone();
    verified
        .iter()
        .filter(|provider| provider.usable(allow_paid))
        .map(|provider| {
            let detected = &provider.detected;
            if detected.base_url.starts_with("stdio://") {
                let spec = ProviderSpec {
                    id: detected.id.clone(),
                    base_url: detected.base_url.clone(),
                    auth: AuthStrategy::None,
                    free: detected.free.clone(),
                    limits: detected.limits.clone(),
                    headers: Default::default(),
                    pricing: Default::default(),
                    metered: detected.metered,
                    direct_token_fallback: false,
                    manual_models: Vec::new(),
                };
                return Arc::new(UnavailableProvider::new(
                    spec,
                    "Apple Intelligence bridge is not available yet",
                )) as Arc<dyn Provider>;
            }
            let spec = ProviderSpec {
                id: detected.id.clone(),
                base_url: provider.base_url.clone(),
                auth: resolved_auth(&detected.auth, detected.secret.as_ref()),
                free: detected.free.clone(),
                limits: detected.limits.clone(),
                headers: Default::default(),
                pricing: crate::spec::ProviderPricing {
                    preference: detected.pricing,
                    overrides: HashMap::new(),
                },
                metered: detected.metered,
                direct_token_fallback: copilot_direct && detected.id == "copilot",
                manual_models: Vec::new(),
            };
            Arc::new(HttpProvider::new(spec, client.clone())) as Arc<dyn Provider>
        })
        .collect()
}

/// Smoke is a connectivity check, not a routing decision. It may only read
/// the catalog and talk to providers directly: it never writes evidence, the
/// ledger or a breaker, so a rate-limited smoke cannot poison real traffic.
/// It tries up to three eligible endpoints in a deterministic order instead
/// of betting the whole install on one unlucky model.
pub async fn smoke(
    env: &SetupEnv,
    providers: &[Arc<dyn Provider>],
    evidence: &Evidence,
) -> anyhow::Result<SmokeResult> {
    const MAX_CANDIDATES: usize = 3;
    let price_book = PriceBook::default();
    let mut catalog = catalog::discover(providers, Duration::from_secs(8), &price_book).await;
    catalog::apply_evidence(&mut catalog, evidence, !evidence.is_empty());
    let router = Router::configured(
        vec![
            crate::mode::Mode::free(),
            crate::mode::Mode::low(),
            crate::mode::Mode::best(),
        ],
        "free".to_owned(),
        900,
        30,
        crate::quality::QualityTable::default(),
        env.clock.clone(),
    );
    let body = json!({
        "messages": [{"role": "user", "content": "Reply with the single word: ready."}],
        "max_tokens": 16
    });
    let request = router
        .request("auto", None, &body)
        .map_err(|error| anyhow::anyhow!("{error}"))?;

    struct Candidate {
        provider_id: String,
        model_id: String,
        mode: String,
        max_tokens: u64,
    }
    let mut candidates: Vec<Candidate> = Vec::new();
    match router.choose_with(&request, &catalog, &OpenState) {
        Ok(decision) => candidates.push(Candidate {
            provider_id: decision.provider_id,
            model_id: decision.model_id,
            mode: decision.mode.unwrap_or_else(|| "auto".to_owned()),
            max_tokens: decision.max_tokens,
        }),
        Err(error) => {
            // `auto` can be legitimately empty on a cold or fully
            // rate-limited pool. Fall through to the eligible endpoints
            // below and name the one that answers, instead of failing on the
            // routing error alone.
            println!("  smoke: auto has no eligible model ({error}); trying free endpoints");
        }
    }

    // Deterministic order, so a retry picks the same candidates rather than
    // whatever the hash map happened to yield.
    let mut eligible = catalog
        .endpoints
        .iter()
        .filter(|endpoint| {
            endpoint.free
                && endpoint.model.text_output
                && !matches!(endpoint.admission, catalog::AdmissionStatus::Failed(_))
        })
        .collect::<Vec<_>>();
    eligible.sort_by(|left, right| {
        (left.provider_id.as_str(), left.model.id.as_str())
            .cmp(&(right.provider_id.as_str(), right.model.id.as_str()))
    });
    for endpoint in eligible {
        if candidates.len() >= MAX_CANDIDATES {
            break;
        }
        if candidates.iter().any(|candidate| {
            candidate.provider_id == endpoint.provider_id && candidate.model_id == endpoint.model.id
        }) {
            continue;
        }
        candidates.push(Candidate {
            provider_id: endpoint.provider_id.clone(),
            model_id: endpoint.model.id.clone(),
            mode: "free".to_owned(),
            max_tokens: endpoint.model.max_output_tokens.unwrap_or(16).min(16),
        });
    }
    candidates.truncate(MAX_CANDIDATES);
    if candidates.is_empty() {
        anyhow::bail!("no eligible endpoint to smoke");
    }

    let mut attempted = 0usize;
    let mut rate_limited = 0usize;
    let mut earliest_reset: Option<Duration> = None;
    let mut last_error: Option<anyhow::Error> = None;
    for candidate in candidates {
        let provider = providers
            .iter()
            .find(|provider| provider.id() == candidate.provider_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("smoke selected an unconfigured provider"))?;
        let mut upstream_body = body.clone();
        if let Some(object) = upstream_body.as_object_mut() {
            object.insert("model".to_owned(), json!(candidate.model_id));
            object.insert("max_tokens".to_owned(), json!(candidate.max_tokens));
        }
        attempted += 1;
        let started = Instant::now();
        match provider
            .chat(ChatRequest {
                body: upstream_body,
            })
            .await
        {
            Ok(response) if (200..300).contains(&response.status.as_u16()) => {
                return Ok(SmokeResult {
                    endpoint: format!("{}/{}", candidate.provider_id, candidate.model_id),
                    mode: candidate.mode,
                    latency_ms: started.elapsed().as_millis() as u64,
                });
            }
            Ok(response) => {
                last_error = Some(anyhow::anyhow!(
                    "{}/{} returned HTTP {}",
                    candidate.provider_id,
                    candidate.model_id,
                    response.status.as_u16()
                ));
            }
            Err(UpstreamError::RateLimit { retry_after }) => {
                rate_limited += 1;
                earliest_reset = match (earliest_reset, retry_after) {
                    (Some(current), Some(next)) => Some(current.min(next)),
                    (current, next) => current.or(next),
                };
            }
            Err(error) => {
                println!(
                    "  smoke: {}/{} unavailable ({error}); trying the next endpoint",
                    candidate.provider_id, candidate.model_id
                );
                last_error = Some(anyhow::anyhow!("{error}"));
            }
        }
    }

    if attempted > 0 && rate_limited == attempted {
        let reset = earliest_reset
            .map(|duration| format!("in {}", human_duration(duration)))
            .unwrap_or_else(|| "unknown".to_owned());
        anyhow::bail!("no provider with headroom right now (earliest reset {reset})");
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("no provider answered the smoke request")))
}

fn human_duration(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds >= 3_600 {
        let hours = seconds / 3_600;
        let minutes = (seconds % 3_600) / 60;
        if minutes > 0 {
            format!("{hours}h{minutes:02}m")
        } else {
            format!("{hours}h")
        }
    } else if seconds >= 60 {
        format!("{}m{:02}s", seconds / 60, seconds % 60)
    } else {
        format!("{seconds}s")
    }
}

// ---- admit CLI ----------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct AdmitOptions {
    pub provider: Option<String>,
    pub all: bool,
    pub dry_run: bool,
    pub config_path: Option<PathBuf>,
}

pub async fn run_admit(env: &SetupEnv, options: &AdmitOptions) -> anyhow::Result<usize> {
    let config_path = resolve_config_for(env, options.config_path.clone());
    let config_text = std::fs::read_to_string(&config_path)
        .with_context(|| format!("reading config {}", config_path.display()))?;
    let mut config = Config::parse(&config_text)
        .with_context(|| format!("parsing config {}", config_path.display()))?;
    config.apply_env().context("applying LANEMUX_* overrides")?;
    let providers = build_providers_from_config(&config, env.client.clone());
    let price_book = PriceBook::new(config.pricing_overrides.clone(), None);
    let catalog = catalog::discover(&providers, Duration::from_secs(8), &price_book).await;
    let mut evidence =
        Evidence::from_records(store::load_evidence(&env.db_path()).unwrap_or_default());
    let admission_options = AdmissionOptions {
        all: options.all,
        free_only: false,
        provider: options.provider.clone(),
        dry_run: options.dry_run,
        run_context: true,
        max_models_per_provider: 64,
    };
    let outcomes =
        crate::admission::run(&providers, &catalog, &evidence, None, &admission_options).await;
    println!(
        "{:<16} {:<32} {:<6} {:<6} {:<6} {:<6}",
        "provider", "model", "smoke", "tools", "json", "context"
    );
    for outcome in &outcomes {
        println!(
            "{:<16} {:<32} {:<6} {:<6} {:<6} {:<6}",
            outcome.provider,
            outcome.model,
            pass(outcome.probes.smoke_passed()),
            pass(outcome.probes.tools_passed()),
            pass(outcome.probes.json_passed()),
            pass(outcome.probes.context_passed()),
        );
    }
    if !options.dry_run {
        crate::admission::persist_to_path(&env.db_path(), &outcomes)?;
    }
    for outcome in &outcomes {
        evidence.insert(
            &outcome.provider,
            &outcome.model,
            &outcome.version,
            outcome.probes.clone(),
        );
    }
    Ok(outcomes.len())
}

fn pass(value: bool) -> &'static str {
    if value { "pass" } else { "fail" }
}

fn build_providers_from_config(config: &Config, client: reqwest::Client) -> Vec<Arc<dyn Provider>> {
    config
        .providers
        .iter()
        .map(|spec| {
            if spec.is_local_transport() {
                Arc::new(UnavailableProvider::new(
                    spec.clone(),
                    "stdio providers are not available",
                )) as Arc<dyn Provider>
            } else {
                Arc::new(HttpProvider::new(spec.clone(), client.clone())) as Arc<dyn Provider>
            }
        })
        .collect()
}

// ---- doctor -------------------------------------------------------------

pub fn resolve_config_for(env: &SetupEnv, explicit: Option<PathBuf>) -> PathBuf {
    if let Some(path) = explicit {
        return path;
    }
    if let Some(path) = env
        .env
        .get("LANEMUX_CONFIG")
        .filter(|path| !path.is_empty())
    {
        return PathBuf::from(path);
    }
    env.config_path.clone()
}

#[derive(Debug, Default)]
pub struct DoctorReport {
    pub healthy: bool,
    pub lines: Vec<String>,
}

pub async fn run_doctor(env: &SetupEnv) -> anyhow::Result<DoctorReport> {
    let mut report = DoctorReport::default();
    // A CLI the user's shell cannot find is a broken installation even when
    // the service is running, so this is the first line and it can fail the
    // report on its own.
    let cli = detect_cli_path(env);
    let mut cli_ok = true;
    match &cli.interactive {
        Some(path) => report
            .lines
            .push(format!("cli on PATH: {}", path.display())),
        None if cli.probed => {
            cli_ok = false;
            report
                .lines
                .push(format!("cli not on PATH (add {})", cli_export_line(env)));
        }
        None => report
            .lines
            .push(format!("cli unknown (could not run {} -ic)", cli.shell)),
    }
    if cli.diverges() {
        if let Some(login) = &cli.login {
            report.lines.push(format!(
                "            login shell finds {}; the interactive shell does not",
                login.display()
            ));
        }
    }
    let config_path = resolve_config_for(env, None);
    report
        .lines
        .push(format!("config      {}", config_path.display()));
    let config_text = match std::fs::read_to_string(&config_path) {
        Ok(text) => text,
        Err(error) => {
            report
                .lines
                .push(format!("            missing or unreadable ({error})"));
            report.healthy = false;
            return Ok(report);
        }
    };
    let config = match Config::parse(&config_text) {
        Ok(mut config) => match config.apply_env() {
            Ok(()) => config,
            Err(error) => {
                report
                    .lines
                    .push(format!("            invalid environment override: {error}"));
                report.healthy = false;
                return Ok(report);
            }
        },
        Err(error) => {
            report.lines.push(format!("            invalid: {error}"));
            report.healthy = false;
            return Ok(report);
        }
    };
    report.lines.push("            ok".to_owned());
    report.lines.push(format!(
        "bind        {}:{}",
        config.server.bind, config.server.port
    ));
    let compression = if config.compression.enabled {
        format!(
            "enabled, mode {} (all modes; min_saving {}%, system prompts {})",
            config.compression.mode.as_str(),
            config.compression.min_saving_percent(),
            if config.compression.compress_system {
                "on"
            } else {
                "off"
            }
        )
    } else {
        "off (master switch)".to_owned()
    };
    report.lines.push(format!("compression {compression}"));

    let db_path = env.db_path();
    match std::fs::metadata(&db_path) {
        Ok(metadata) => report.lines.push(format!(
            "database    ok, {:.1} MB, {}",
            metadata.len() as f64 / 1_048_576.0,
            db_path.display()
        )),
        Err(_) => {
            report
                .lines
                .push(format!("database    missing at {}", db_path.display()));
            report.healthy = false;
        }
    }

    let service = doctor_service(env, &config).await;
    report.lines.extend(service);

    let mut provider_ok = true;
    let mut db_rows: HashMap<String, (u64, u64)> = HashMap::new();
    let evidence_rows = store::load_evidence(&db_path).unwrap_or_default();
    if let Ok(database) = store::Database::open_readonly(&db_path) {
        if let Ok(rows) = database.load_outcomes(env.clock.now_ms()) {
            for row in rows {
                let entry = db_rows.entry(row.provider).or_default();
                entry.0 += 1;
                if !row.ok {
                    entry.1 += 1;
                }
            }
        }
    }

    report.lines.push(String::new());
    report.lines.push(format!(
        "  {:<16} {:<14} {:<16} {:<26} {}",
        "provider", "auth", "quota", "admission", "health"
    ));
    for spec in &config.providers {
        let mut auth_note = None;
        let mut auth_error = None;
        let mut live_rejection = None;
        let mut auth = if spec.is_local_transport() {
            "none".to_owned()
        } else {
            let provider = HttpProvider::new(spec.clone(), env.client.clone());
            let auth = match timeout(VERIFY_TIMEOUT, provider.list_models()).await {
                Ok(Ok(models)) => {
                    auth_note = provider.auth_note();
                    format!("ok ({} models)", models.len())
                }
                Ok(Err(error)) => {
                    provider_ok = false;
                    auth_error = Some(error.to_string());
                    error_kind(&error).to_string()
                }
                Err(_) => {
                    provider_ok = false;
                    "network timeout".to_owned()
                }
            };
            live_rejection = provider.credential_rejection();
            auth
        };
        if spec.id == "apple" {
            match probe_apple_health(&env.client, &spec.base_url).await {
                Some(health) if health.available => {
                    auth_note = Some("available".to_owned());
                }
                Some(health) => {
                    provider_ok = false;
                    auth = "unavailable".to_owned();
                    auth_error = Some(health.describe());
                }
                None => {
                    provider_ok = false;
                    auth = "unavailable".to_owned();
                    auth_error = Some("unavailable (health endpoint unreachable)".to_owned());
                }
            }
        }
        let (total, errors) = db_rows.get(&spec.id).copied().unwrap_or_default();
        let health = if total == 0 {
            "no requests".to_owned()
        } else {
            format!("{errors} err / {total} ok")
        };
        let quota = quota_summary(&db_path, &spec.limits, &spec.id);
        let admission = admission_summary(&evidence_rows, &spec.id);
        report.lines.push(format!(
            "  {:<16} {:<14} {:<16} {:<26} {}",
            spec.id, auth, quota, admission, health
        ));
        if let Some(note) = auth_note {
            report.lines.push(format!("  {}: {}", spec.id, note));
        }
        if let Some(error) = auth_error {
            report.lines.push(format!("  {}: {}", spec.id, error));
        }
        // A metered provider is zero-price but not unbounded; doctor shows the
        // allowance so `free` falling back to it is never a surprise.
        if spec.metered {
            report.lines.push(format!(
                "  {}: metered ({})",
                spec.id,
                metered_summary(&db_path, &spec.id, env.clock.now_ms())
            ));
        }
        if spec.id == "copilot" {
            report.lines.push(format!(
                "  copilot: direct_token_fallback = {}",
                spec.direct_token_fallback
            ));
            if let Some(rejection) = live_rejection {
                report.lines.push(format!(
                    "  copilot: rejected HTTP {} at {}: {}",
                    rejection.status,
                    crate::clock::iso_utc(rejection.at),
                    rejection.message.replace('\n', " ")
                ));
            }
        }
    }
    if config.providers.is_empty() {
        provider_ok = false;
        report.lines.push("  no providers configured".to_owned());
    }
    report.healthy = provider_ok && cli_ok;

    report.lines.push(String::new());
    report.lines.push("last rejection".to_owned());
    match store::Database::open_readonly(&db_path) {
        Ok(database) => match database.load_rejections() {
            Ok(rejections) => match rejections.iter().max_by_key(|record| record.at) {
                Some(record) => report.lines.push(format!(
                    "  {} HTTP {} at {}: {}",
                    record.provider,
                    record.status,
                    crate::clock::iso_utc(record.at),
                    record.message.replace('\n', " ")
                )),
                None => report.lines.push("  none".to_owned()),
            },
            Err(error) => {
                if error.to_string().contains("provider_rejections") {
                    report.lines.push("  none".to_owned());
                } else {
                    report.lines.push(format!("  unavailable ({error})"));
                }
            }
        },
        Err(_) => report.lines.push("  unavailable".to_owned()),
    }

    report.lines.push(String::new());
    report.lines.push("last 3 fallbacks".to_owned());
    if let Ok(database) = store::Database::open_readonly(&db_path) {
        if let Ok(requests) = database.recent_requests(3) {
            for request in requests {
                report.lines.push(format!(
                    "  {}/{} {} → {}",
                    request.provider,
                    request.model,
                    request.outcome,
                    request.mode.as_deref().unwrap_or("unrouted")
                ));
            }
        }
    } else {
        report.lines.push("  unavailable".to_owned());
    }

    Ok(report)
}

fn error_kind(error: &UpstreamError) -> &'static str {
    match error {
        UpstreamError::Auth { message }
            if message.contains("Copilot token exchange is not available") =>
        {
            "unavailable"
        }
        UpstreamError::Auth { .. } => "401 rejected",
        UpstreamError::Quota { .. } => "402 exhausted",
        UpstreamError::NotFound { .. } => "404 wrong base URL",
        UpstreamError::Network { .. } => "network error",
        _ => "error",
    }
}

fn admission_summary(records: &[store::EvidenceRecord], provider: &str) -> String {
    let rows = records
        .iter()
        .filter(|record| record.provider == provider)
        .collect::<Vec<_>>();
    if rows.is_empty() {
        return "unproven (not probed)".to_owned();
    }
    let mut passed = 0;
    let mut failed = 0;
    let mut reason = None;
    for record in &rows {
        match record.status.as_str() {
            "passed" => passed += 1,
            "failed" => {
                failed += 1;
                reason = reason.or_else(|| record.detail.clone());
            }
            "inconclusive" => {
                reason = reason.or_else(|| {
                    Some(
                        record
                            .detail
                            .clone()
                            .unwrap_or_else(|| "inconclusive".to_owned()),
                    )
                });
            }
            _ => {}
        }
    }
    if failed > 0 {
        return format!(
            "failed {failed}: {}",
            reason.unwrap_or_else(|| "probe failed".to_owned())
        );
    }
    if passed == rows.len() {
        return format!("ok ({passed} probes)");
    }
    format!(
        "unproven ({}): {}",
        rows.len() - passed,
        reason.unwrap_or_else(|| "not probed".to_owned())
    )
}

/// The provider's own monthly allowance, for the `metered` doctor line. The
/// seeded Copilot window carries its limit even when the config declares none.
/// A window whose reset already passed is last month's, not this month's.
fn metered_summary(database_path: &Path, provider: &str, now: i64) -> String {
    let Ok(database) = store::Database::open_readonly(database_path) else {
        return "allowance unknown this month".to_owned();
    };
    let Ok(rows) = database.load_quota() else {
        return "allowance unknown this month".to_owned();
    };
    let Some(row) = rows.iter().find(|row| {
        row.provider == provider
            && row.kind == "monthly"
            && row.window_start <= now
            && now < row.reset_at
    }) else {
        return "allowance unknown this month".to_owned();
    };
    match row.limit {
        Some(limit) => format!("{}/{} this month", row.used, limit),
        None => format!("{} used this month", row.used),
    }
}

fn quota_summary(database_path: &Path, limits: &crate::spec::Limits, provider: &str) -> String {
    let Ok(database) = store::Database::open_readonly(database_path) else {
        return "—".to_owned();
    };
    let Ok(rows) = database.load_quota() else {
        return "—".to_owned();
    };
    let mut parts = Vec::new();
    for row in rows.into_iter().filter(|row| row.provider == provider) {
        // A stale row from an older config must never look current. The
        // service reconciles it on the next load; doctor hides it until then.
        let Some(kind) = crate::state::QuotaKind::parse(&row.kind) else {
            continue;
        };
        if kind.configured_limit(limits).is_none() {
            continue;
        }
        if let Some(limit) = row.limit {
            parts.push(format!("{} {}/{}", row.kind, row.used, limit));
        }
    }
    if parts.is_empty() {
        "—".to_owned()
    } else {
        parts.join(", ")
    }
}

fn health_url(bind: &str, port: u16) -> String {
    let host = match bind {
        "0.0.0.0" => "127.0.0.1".to_owned(),
        "::" | "[::]" => "[::1]".to_owned(),
        value if value.contains(':') && !value.starts_with('[') => format!("[{value}]"),
        value => value.to_owned(),
    };
    format!("http://{host}:{port}/_system/health")
}

/// The only truthful answer to "is the service running?" is an authenticated
/// request to the gateway itself. Registration in launchd/systemd says nothing
/// about a process that exits immediately and is respawned by KeepAlive.
async fn doctor_service(env: &SetupEnv, config: &Config) -> Vec<String> {
    let mut lines = Vec::new();
    let url = health_url(&config.server.bind, config.server.port);
    match load_client_key(env) {
        None => {
            lines.push(
                "service     not serving (no client key; run `lanemux init` or `lanemux key`)"
                    .to_owned(),
            );
            lines.extend(service_diagnostics(env));
        }
        Some(key) => {
            let request = env
                .client
                .get(&url)
                .header("authorization", format!("Bearer {}", key.expose()));
            let outcome = match timeout(DOCTOR_HEALTH_TIMEOUT, request.send()).await {
                Ok(Ok(response)) if response.status().is_success() => Ok(()),
                Ok(Ok(response)) => Err(format!("HTTP {} from {url}", response.status())),
                Ok(Err(error)) => Err(format!("{url}: {error}")),
                Err(_) => Err(format!(
                    "{url}: no answer within {}s",
                    DOCTOR_HEALTH_TIMEOUT.as_secs()
                )),
            };
            match outcome {
                Ok(()) => {
                    lines.push(format!("service     running ({url} ok)"));
                }
                Err(reason) => {
                    lines.push(format!("service     not serving ({reason})"));
                    lines.extend(service_diagnostics(env));
                }
            }
        }
    }
    lines
}

fn service_diagnostics(env: &SetupEnv) -> Vec<String> {
    let mut lines = Vec::new();
    #[cfg(target_os = "macos")]
    {
        if env.commands_enabled {
            match env.command(
                "launchctl",
                &[
                    "print".to_owned(),
                    format!("gui/{}/dev.lanemux.serve", uid()),
                ],
            ) {
                Ok(output) if output.success() => {
                    let exit = output
                        .stdout
                        .lines()
                        .find_map(|line| line.trim().strip_prefix("last exit code = "))
                        .map(str::trim)
                        .map(str::to_owned);
                    if let Some(exit) = exit {
                        lines.push(format!("            last exit code {exit}"));
                    }
                    let pid = output
                        .stdout
                        .lines()
                        .find_map(|line| line.trim().strip_prefix("pid = "))
                        .map(str::trim)
                        .and_then(|pid| pid.parse::<u32>().ok());
                    if let Some(pid) = pid {
                        lines.push(format!("            launchd pid {pid}{}", uptime(env, pid)));
                    }
                }
                _ => lines.push("            launchd: not loaded".to_owned()),
            }
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        if env.commands_enabled {
            match env.command(
                "systemctl",
                &[
                    "--user".to_owned(),
                    "show".to_owned(),
                    "lanemux.service".to_owned(),
                    "--property=ActiveState,MainPID,ExecMainStatus".to_owned(),
                ],
            ) {
                Ok(output) if output.success() => {
                    let mut exit = None;
                    for line in output.stdout.lines() {
                        if let Some(value) = line.trim().strip_prefix("ExecMainStatus=") {
                            exit = Some(value.trim().to_owned());
                        }
                    }
                    match exit {
                        Some(exit) => lines.push(format!("            last exit code {exit}")),
                        None => lines.push("            last exit code unknown".to_owned()),
                    }
                }
                _ => lines.push("            systemd: not loaded".to_owned()),
            }
        }
    }
    if let Some(tail) = service_log_tail(env) {
        if !tail.is_empty() {
            lines.push("            stderr (tail):".to_owned());
            for line in tail {
                lines.push(format!("              {line}"));
            }
        }
    }
    lines
}

fn service_log_tail(env: &SetupEnv) -> Option<Vec<String>> {
    #[cfg(target_os = "macos")]
    {
        let path = env.home.join("Library/Logs/lanemux/serve.err.log");
        let text = std::fs::read_to_string(path).ok()?;
        Some(tail_lines(&text, 8))
    }
    #[cfg(not(target_os = "macos"))]
    {
        if !env.commands_enabled {
            return None;
        }
        let output = env
            .command(
                "journalctl",
                &[
                    "--user".to_owned(),
                    "-u".to_owned(),
                    "lanemux.service".to_owned(),
                    "-n".to_owned(),
                    "8".to_owned(),
                    "--no-pager".to_owned(),
                    "-o".to_owned(),
                    "cat".to_owned(),
                ],
            )
            .ok()?;
        if !output.success() {
            return None;
        }
        Some(tail_lines(&output.stdout, 8))
    }
}

fn tail_lines(text: &str, count: usize) -> Vec<String> {
    let all = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect::<Vec<_>>();
    all[all.len().saturating_sub(count)..]
        .iter()
        .map(|line| (*line).to_owned())
        .collect()
}

#[cfg(target_os = "macos")]
fn uptime(env: &SetupEnv, pid: u32) -> String {
    match env.command(
        "ps",
        &[
            "-o".to_owned(),
            "etime=".to_owned(),
            "-p".to_owned(),
            pid.to_string(),
        ],
    ) {
        Ok(output) if output.success() && !output.stdout.trim().is_empty() => {
            format!(", up {}", output.stdout.trim())
        }
        _ => String::new(),
    }
}

// ---- JSONC --------------------------------------------------------------

/// Strip `//` and `/* */` comments and trailing commas. Strings are tracked so
/// `http://` inside a value is not mistaken for a comment.
pub fn strip_jsonc(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut index = 0;
    let mut in_string = false;
    let mut escaped = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            out.push(byte as char);
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        match byte {
            b'"' => {
                in_string = true;
                out.push('"');
                index += 1;
            }
            b'/' if bytes.get(index + 1) == Some(&b'/') => {
                while index < bytes.len() && bytes[index] != b'\n' {
                    index += 1;
                }
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index += 2;
                while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/')
                {
                    index += 1;
                }
                index = (index + 2).min(bytes.len());
            }
            _ => {
                out.push(byte as char);
                index += 1;
            }
        }
    }

    // Trailing commas: iterate again outside strings.
    let mut cleaned = String::with_capacity(out.len());
    let characters = out.chars().collect::<Vec<_>>();
    let mut index = 0;
    let mut in_string = false;
    let mut escaped = false;
    while index < characters.len() {
        let character = characters[index];
        if in_string {
            cleaned.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        if character == '"' {
            in_string = true;
            cleaned.push(character);
            index += 1;
            continue;
        }
        if character == ',' {
            let mut lookahead = index + 1;
            while lookahead < characters.len() && characters[lookahead].is_whitespace() {
                lookahead += 1;
            }
            if lookahead < characters.len()
                && (characters[lookahead] == '}' || characters[lookahead] == ']')
            {
                index += 1;
                continue;
            }
        }
        cleaned.push(character);
        index += 1;
    }
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_masked_to_the_last_four() {
        assert_eq!(mask_key("sk-or-v1-abcdef1234"), "…1234");
        assert_eq!(mask_key("abc"), "****");
        assert!(!mask_key("sk-or-v1-abcdef1234").contains("abcdef"));
    }

    #[test]
    fn doctor_hides_quota_windows_the_config_no_longer_declares() {
        let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp");
        std::fs::create_dir_all(&directory).expect("test tmp");
        let path = directory.join(format!("m13-doctor-{}.db", std::process::id()));
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }

        let old = Config::parse(
            r#"
[router]
default_mode = "low"

[modes.low]
monthly_budget = 10.0

[providers.acme]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }
limits = { rpd = 3, monthly = 200 }
"#,
        )
        .expect("old config");
        let clock = Arc::new(crate::clock::ManualClock::new(1_767_225_600_000));
        {
            let state =
                crate::state::RuntimeState::open(&path, &old, clock).expect("runtime state");
            for _ in 0..3 {
                state.take_quota("acme");
            }
            state.flush();
        }

        // Doctor reads the database even when the service has not reloaded
        // yet, so it must apply the current config itself.
        let new = Config::parse(
            r#"
[router]
default_mode = "low"

[modes.low]
monthly_budget = 10.0

[providers.acme]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }
limits = { monthly = 200 }
"#,
        )
        .expect("new config");
        let limits = &new
            .providers
            .iter()
            .find(|provider| provider.id == "acme")
            .expect("provider")
            .limits;
        let summary = quota_summary(&path, limits, "acme");
        assert!(!summary.contains("rpd"), "stale rpd shown: {summary}");
        assert!(
            summary.contains("monthly"),
            "configured monthly hidden: {summary}"
        );

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    #[test]
    fn doctor_reads_the_metered_monthly_allowance() {
        let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join("test-tmp");
        std::fs::create_dir_all(&directory).expect("test tmp");
        let path = directory.join(format!("m20-doctor-{}.db", std::process::id()));
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }

        let config = Config::parse(
            r#"
[router]
default_mode = "free"

[providers.copilot]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }
metered = true
"#,
        )
        .expect("config");
        let clock = Arc::new(crate::clock::ManualClock::new(1_767_225_600_000));
        {
            let state =
                crate::state::RuntimeState::open(&path, &config, clock.clone()).expect("state");
            state.seed_monthly_quota("copilot", 200, 51, 1_769_000_000_000);
            state.flush();
        }

        let now = clock.now_ms();
        assert_eq!(metered_summary(&path, "copilot", now), "51/200 this month");
        assert_eq!(
            metered_summary(&path, "other", now),
            "allowance unknown this month"
        );
        // A window that already reset is last month's number, not this one.
        assert_eq!(
            metered_summary(&path, "copilot", 1_769_500_000_000),
            "allowance unknown this month"
        );

        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    #[test]
    fn jsonc_comments_and_trailing_commas_are_stripped() {
        let input = r#"{
            // a comment with http://inside
            "providers": {
                "x": {"baseURL": "http://example.invalid/v1",},
            },
            /* block */
        }"#;
        let cleaned = strip_jsonc(input);
        let value: Value = serde_json::from_str(&cleaned).expect("valid json");
        assert_eq!(
            value["providers"]["x"]["baseURL"],
            "http://example.invalid/v1"
        );
    }
}
