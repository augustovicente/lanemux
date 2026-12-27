//! Presets are data, not code paths.
//!
//! A preset pre-fills the four declarative axes. Any field can be overridden by
//! the user's provider block, and a provider that is not listed here works
//! exactly the same way with an explicit block.

use crate::pricing::PricePreference;

/// How a preset authenticates. The env name is only a default reference; the
/// user may replace it with `key = "keychain:..."`.
#[derive(Debug, Clone, Copy)]
pub enum PresetAuth {
    None,
    /// `Authorization: Bearer <env value>`.
    Env(&'static str),
    /// A provider-specific header, for vendors that do not read
    /// `Authorization` (OpenCode Zen reads `x-api-key`).
    Header {
        header: &'static str,
        env: &'static str,
    },
    GitHubCopilot,
}

#[derive(Debug, Clone, Copy)]
pub enum PresetFree {
    PricingZero,
    All,
    Allow(&'static [&'static str]),
    None,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PresetLimits {
    pub rpm: Option<u32>,
    pub rpd: Option<u32>,
    pub monthly: Option<u32>,
}

#[derive(Debug, Clone, Copy)]
pub struct Preset {
    pub name: &'static str,
    pub base_url: &'static str,
    pub auth: PresetAuth,
    pub free: PresetFree,
    pub limits: PresetLimits,
    pub pricing: PricePreference,
    /// Zero price per token, but a finite allowance/quota window. Providers
    /// with metered pools are excluded from `free` mode unless explicitly
    /// allowlisted by router.free_metered_allow.
    pub metered: bool,
    /// M0 quirks live next to the value that needs them.
    pub notes: &'static str,
}

const NO_LIMITS: PresetLimits = PresetLimits {
    rpm: None,
    rpd: None,
    monthly: None,
};

const fn limits(rpm: u32, rpd: u32) -> PresetLimits {
    PresetLimits {
        rpm: Some(rpm),
        rpd: Some(rpd),
        monthly: None,
    }
}

/// All known presets. Adding one is adding an entry here, not a code path.
pub const PRESETS: &[Preset] = &[
    Preset {
        name: "openrouter",
        base_url: "https://openrouter.ai/api/v1",
        auth: PresetAuth::Env("OPENROUTER_API_KEY"),
        free: PresetFree::PricingZero,
        pricing: PricePreference::Provider,
        limits: limits(20, 50),
        metered: false,
        notes: "widest free pool; /models is public so sync costs nothing",
    },
    Preset {
        name: "opencode",
        base_url: "https://opencode.ai/zen/v1",
        auth: PresetAuth::Header {
            header: "x-api-key",
            env: "OPENCODE_API_KEY",
        },
        // Zen "free" models still consume OpenCode pool/quota in practice
        // and can exhaust it, so treat the provider as metered/quota-limited
        // for free-mode admission. Specific models can be opted in via
        // router.free_metered_allow when confirmed quota-free.
        free: PresetFree::PricingZero,
        pricing: PricePreference::Provider,
        limits: limits(20, 100),
        metered: true,
        notes: "Zen reads x-api-key, not Authorization; /models prices are nested per Mtok;                 promotions rotate out without notice; 402 means evict, do not retry;                 treated as metered/quota-limited for free-mode admission (pool is finite)",
    },
    Preset {
        name: "opencode-go",
        base_url: "https://opencode.ai/zen/v1",
        auth: PresetAuth::Header {
            header: "x-api-key",
            env: "OPENCODE_API_KEY",
        },
        // Go plan models are zero-priced but consume monthly/weekly plan quota.
        // The free rule stays PricingZero (the catalog still sees them as free),
        // but `metered` excludes them from `free` mode, which only allows
        // genuinely quota-free upstreams. Specific quota-free models can be
        // admitted via router.free_metered_allow once confirmed by the owner.
        free: PresetFree::PricingZero,
        pricing: PricePreference::Provider,
        limits: limits(20, 100),
        metered: true,
        notes: "same endpoint and x-api-key header as opencode; Go plan quota is finite (metered);                 allow confirmed quota-free models via router.free_metered_allow",
    },
    Preset {
        name: "copilot",
        base_url: "https://api.githubcopilot.com",
        auth: PresetAuth::GitHubCopilot,
        // The account's monthly allowance covers every model the exchange
        // leaves enabled; disabled policy entries never reach the catalog.
        free: PresetFree::All,
        pricing: PricePreference::Provider,
        limits: PresetLimits {
            rpm: None,
            rpd: None,
            monthly: None,
        },
        // Verified 2026-12-07: /user reports the account host; individual
        // accounts use api.individual.githubcopilot.com and answer /models
        // with `Authorization: Bearer <github oauth token>`.
        metered: true,
        notes: "monthly allowance, not a rate limit; token refresh 5 min before expiry",
    },
    Preset {
        name: "apple",
        base_url: "http://127.0.0.1:8790/v1",
        auth: PresetAuth::None,
        free: PresetFree::All,
        pricing: PricePreference::AllFree,
        limits: NO_LIMITS,
        metered: false,
        notes: "on-device floor: 3800-token context, no tools, no vision; needs lanemux-apple",
    },
    Preset {
        name: "groq",
        base_url: "https://api.groq.com/openai/v1",
        auth: PresetAuth::Env("GROQ_API_KEY"),
        free: PresetFree::PricingZero,
        pricing: PricePreference::Provider,
        limits: limits(30, 1_000),
        metered: false,
        notes: "very fast; free tier is per-model",
    },
    Preset {
        name: "cerebras",
        base_url: "https://api.cerebras.ai/v1",
        auth: PresetAuth::Env("CEREBRAS_API_KEY"),
        free: PresetFree::PricingZero,
        pricing: PricePreference::Provider,
        limits: limits(30, 1_000),
        metered: false,
        notes: "fast",
    },
    Preset {
        name: "together",
        base_url: "https://api.together.xyz/v1",
        auth: PresetAuth::Env("TOGETHER_API_KEY"),
        free: PresetFree::Allow(&[]),
        pricing: PricePreference::Provider,
        limits: limits(20, 50),
        metered: false,
        notes: "free list is explicit; list the models you can use",
    },
    Preset {
        name: "mistral",
        base_url: "https://api.mistral.ai/v1",
        auth: PresetAuth::Env("MISTRAL_API_KEY"),
        free: PresetFree::Allow(&[]),
        pricing: PricePreference::Provider,
        limits: limits(20, 50),
        metered: false,
        notes: "free list is explicit",
    },
    Preset {
        name: "deepseek",
        base_url: "https://api.deepseek.com/v1",
        auth: PresetAuth::Env("DEEPSEEK_API_KEY"),
        free: PresetFree::Allow(&[]),
        pricing: PricePreference::Provider,
        limits: limits(20, 50),
        metered: false,
        notes: "free list is explicit",
    },
    Preset {
        name: "gemini",
        base_url: "https://generativelanguage.googleapis.com/v1beta/openai",
        auth: PresetAuth::Env("GEMINI_API_KEY"),
        free: PresetFree::PricingZero,
        pricing: PricePreference::Provider,
        limits: limits(15, 1_000),
        metered: false,
        notes: "OpenAI-compatible path; pricing metadata varies by model",
    },
    Preset {
        name: "ollama",
        base_url: "http://127.0.0.1:11434/v1",
        auth: PresetAuth::None,
        free: PresetFree::All,
        pricing: PricePreference::AllFree,
        limits: NO_LIMITS,
        metered: false,
        notes: "auto-detected local runtime",
    },
    Preset {
        name: "lmstudio",
        base_url: "http://127.0.0.1:1234/v1",
        auth: PresetAuth::None,
        free: PresetFree::All,
        pricing: PricePreference::AllFree,
        limits: NO_LIMITS,
        metered: false,
        notes: "auto-detected local runtime",
    },
    Preset {
        name: "vllm",
        base_url: "http://127.0.0.1:8000/v1",
        auth: PresetAuth::None,
        free: PresetFree::All,
        pricing: PricePreference::AllFree,
        limits: NO_LIMITS,
        metered: false,
        notes: "auto-detected local runtime",
    },
    Preset {
        name: "llamacpp",
        base_url: "http://127.0.0.1:8080/v1",
        auth: PresetAuth::None,
        free: PresetFree::All,
        pricing: PricePreference::AllFree,
        limits: NO_LIMITS,
        metered: false,
        notes: "auto-detected local runtime",
    },
];

pub fn get(name: &str) -> Option<&'static Preset> {
    PRESETS.iter().find(|preset| preset.name == name)
}

pub fn names() -> impl Iterator<Item = &'static str> {
    PRESETS.iter().map(|preset| preset.name)
}

/// The preset-defined fields a provider block states for itself.
///
/// A block that only says `preset = "..."` delegating everything is *not*
/// stale when the preset gains a field: the missing field is already inherited
/// by definition. Only a block that pins some fields can lag behind, so the
/// reconciler adds fields only when at least one is stated.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatedFields {
    names: std::collections::BTreeSet<&'static str>,
}

impl StatedFields {
    pub fn insert(&mut self, field: &'static str) {
        self.names.insert(field);
    }

    pub fn contains(&self, field: &str) -> bool {
        self.names.contains(field)
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }
}

/// One preset value that a provider block does not state. `value` is TOML,
/// exactly as it is written to the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PresetAddition {
    pub field: &'static str,
    pub value: String,
}

impl PresetAddition {
    pub fn assignment(&self) -> String {
        format!("{} = {}", self.field, self.value)
    }

    /// The load-time and `init` log line, identical in both places.
    pub fn log_line(&self, provider: &str) -> String {
        format!(
            "provider {provider}: added {} = {} (preset)",
            self.field, self.value
        )
    }
}

/// Every field a preset defines that is not already the provider default.
///
/// This is the one list the reconciler iterates. A future preset field is
/// reconciled by adding its value here; no call site knows about `metered` in
/// particular. Fields whose preset value is the provider default are omitted
/// because writing them would add noise without changing behaviour.
pub fn defined_fields(preset: &Preset) -> Vec<PresetAddition> {
    let mut fields = vec![
        PresetAddition {
            field: "base_url",
            value: toml_string(preset.base_url),
        },
        PresetAddition {
            field: "auth",
            value: auth_value(preset.auth),
        },
        PresetAddition {
            field: "free",
            value: free_value(preset.free),
        },
    ];
    if let Some(value) = limits_value(preset.limits) {
        fields.push(PresetAddition {
            field: "limits",
            value,
        });
    }
    if let Some(value) = pricing_value(preset.pricing) {
        fields.push(PresetAddition {
            field: "pricing",
            value,
        });
    }
    if preset.metered {
        fields.push(PresetAddition {
            field: "metered",
            value: "true".to_owned(),
        });
    }
    fields
}

/// The additive merge: preset fields the block does not state. Explicit
/// values are never returned, so they always win.
pub fn additions(preset: &Preset, stated: &StatedFields) -> Vec<PresetAddition> {
    if stated.is_empty() {
        return Vec::new();
    }
    defined_fields(preset)
        .into_iter()
        .filter(|addition| !stated.contains(addition.field))
        .collect()
}

fn toml_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn auth_value(auth: PresetAuth) -> String {
    match auth {
        PresetAuth::None => "{ type = \"none\" }".to_owned(),
        PresetAuth::Env(variable) => {
            format!("{{ type = \"bearer\", key = \"env:{variable}\" }}")
        }
        PresetAuth::Header { header, env } => {
            format!("{{ type = \"header\", header = \"{header}\", key = \"env:{env}\" }}")
        }
        PresetAuth::GitHubCopilot => "{ type = \"github_copilot\", token = \"gh:cli\" }".to_owned(),
    }
}

fn free_value(free: PresetFree) -> String {
    match free {
        PresetFree::PricingZero => "{ kind = \"pricing_zero\" }".to_owned(),
        PresetFree::All => "{ kind = \"all\" }".to_owned(),
        PresetFree::None => "{ kind = \"none\" }".to_owned(),
        PresetFree::Allow(models) => format!(
            "{{ kind = \"allow\", models = [{}] }}",
            models
                .iter()
                .map(|model| toml_string(model))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn limits_value(limits: PresetLimits) -> Option<String> {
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
    (!parts.is_empty()).then(|| format!("{{ {} }}", parts.join(", ")))
}

fn pricing_value(pricing: PricePreference) -> Option<String> {
    match pricing {
        PricePreference::Provider => None,
        other => Some(format!("{{ source = \"{}\" }}", other.as_str())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_documented_preset_exists() {
        let mut names = PRESETS.iter().map(|preset| preset.name).collect::<Vec<_>>();
        names.sort_unstable();
        let expected = [
            "apple",
            "cerebras",
            "copilot",
            "deepseek",
            "gemini",
            "groq",
            "llamacpp",
            "lmstudio",
            "mistral",
            "ollama",
            "opencode",
            "opencode-go",
            "openrouter",
            "together",
            "vllm",
        ];
        assert_eq!(names, expected);
    }

    #[test]
    fn presets_have_urls_and_names() {
        for preset in PRESETS {
            assert!(!preset.name.is_empty());
            assert!(!preset.base_url.is_empty());
            assert!(!preset.notes.is_empty());
        }
    }
}
