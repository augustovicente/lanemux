//! The declarative provider surface: transport, auth, free rule and limits.
//!
//! Nothing in the router knows a vendor name. A provider is this struct; a
//! preset is a pre-filled instance of it.

use std::fmt;

use axum::http::HeaderMap;

use std::collections::HashMap;

use crate::model::UpstreamModel;
use crate::pricing::PricePreference;
use crate::secret::{Secret, SecretRef};

/// How to authenticate an upstream request.
///
/// Headers hold values that were already resolved at configuration load; the
/// `Debug` implementation still redacts everything so logs stay clean.
#[derive(Clone)]
pub enum AuthStrategy {
    None,
    Bearer(SecretRef),
    /// A credential resolved by setup/doctor, never written to config. This is
    /// how `init` verifies a key before it reaches the Keychain.
    Resolved(Secret),
    Header(HeaderMap),
    GitHubCopilot {
        token: SecretRef,
    },
}

impl AuthStrategy {
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Secret-free description of how the credential goes on the wire. Used in
    /// `401` messages so "expired key" is never the whole explanation.
    pub fn describe(&self) -> String {
        match self {
            Self::None => "no credential header (strategy: none)".to_owned(),
            Self::Bearer(_) | Self::Resolved(_) => {
                "header authorization: Bearer (strategy: bearer)".to_owned()
            }
            Self::Header(headers) => {
                let names = headers
                    .keys()
                    .map(|name| name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                if names.is_empty() {
                    "no credential header (strategy: header)".to_owned()
                } else {
                    format!("header {names} (strategy: header)")
                }
            }
            Self::GitHubCopilot { .. } => {
                "header authorization: Bearer (strategy: github_copilot)".to_owned()
            }
        }
    }
}

impl fmt::Debug for AuthStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Bearer(reference) => f.debug_tuple("Bearer").field(reference).finish(),
            Self::Resolved(_) => f.write_str("Resolved(<redacted>)"),
            Self::Header(headers) => {
                let names = headers.keys().map(|name| name.as_str()).collect::<Vec<_>>();
                f.debug_tuple("Header").field(&names).finish()
            }
            Self::GitHubCopilot { token } => f
                .debug_struct("GitHubCopilot")
                .field("token", token)
                .finish(),
        }
    }
}

/// Every provider defines "free" differently, so it is data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FreeRule {
    /// `/models` reports `pricing.prompt == 0 && pricing.completion == 0`.
    PricingZero,
    /// Free models carry a suffix, e.g. `:free`.
    IdSuffix(String),
    /// An explicit list of free model IDs.
    Allow(Vec<String>),
    /// Everything is free (local runtimes).
    All,
    /// Never free; excluded unless paid routing is explicitly enabled.
    None,
}

impl FreeRule {
    pub fn is_free(&self, model: &UpstreamModel) -> bool {
        match self {
            Self::PricingZero => model.pricing.is_some_and(|price| price.is_zero()),
            Self::IdSuffix(suffix) => model.id.ends_with(suffix),
            Self::Allow(models) => models.iter().any(|allowed| allowed == &model.id),
            Self::All => true,
            Self::None => false,
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::PricingZero => "free rule pricing_zero".to_owned(),
            Self::IdSuffix(suffix) => format!("free rule id_suffix({suffix})"),
            Self::Allow(models) => format!("free rule allow({} models)", models.len()),
            Self::All => "free rule all".to_owned(),
            Self::None => "free rule none (paid only)".to_owned(),
        }
    }
}

/// Estimated quota seeds. M1 records them but does not enforce them yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Limits {
    pub rpm: Option<u32>,
    pub rpd: Option<u32>,
    pub monthly: Option<u32>,
    pub reset: Option<String>,
    pub headers: HeaderLimits,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeaderLimits {
    pub remaining: Option<String>,
    pub reset: Option<String>,
}

/// Where a provider's prices should come from. Provider-specific so a
/// reseller can force models.dev while a local runtime declares everything
/// free.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderPricing {
    pub preference: PricePreference,
    /// Provider-scoped model overrides, keyed by upstream model id.
    pub overrides: HashMap<String, crate::model::Pricing>,
}

/// A model declared in config so it exists in the local catalog even when the
/// upstream /models list does not return it. Merged during discover/sync and
/// never dropped by a refresh.
#[derive(Debug, Clone, PartialEq)]
pub struct ManualModelSpec {
    pub model: UpstreamModel,
    /// Extra IDs that should route to the same model definition.
    pub aliases: Vec<String>,
}

impl ManualModelSpec {
    /// The declared IDs (canonical + aliases) in catalog order.
    pub fn ids(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.model.id.as_str()).chain(self.aliases.iter().map(String::as_str))
    }
}

impl Default for ProviderPricing {
    fn default() -> Self {
        Self {
            preference: PricePreference::Provider,
            overrides: HashMap::new(),
        }
    }
}

/// Everything the provider layer needs, and nothing vendor-specific.
#[derive(Debug, Clone)]
pub struct ProviderSpec {
    pub id: String,
    pub base_url: String,
    pub auth: AuthStrategy,
    pub free: FreeRule,
    pub limits: Limits,
    /// Extra non-secret headers (for example OpenRouter attribution headers).
    pub headers: HeaderMap,
    /// Price trust preference and any provider-local overrides.
    pub pricing: ProviderPricing,
    /// Zero price per token, but a finite allowance. `free` mode prefers an
    /// unmetered zero-price model and only falls back to this provider when
    /// nothing unmetered can serve the request. Off by default.
    pub metered: bool,
    /// GitHub Copilot only: allow the GitHub token to be used as the API
    /// credential when the exchange is unavailable. Off by default because it
    /// presents the credential as the VS Code Copilot client.
    pub direct_token_fallback: bool,
    /// Models declared in config. They are merged into the local catalog even
    /// when the upstream /models list does not return them, and sync never
    /// drops them.
    pub manual_models: Vec<ManualModelSpec>,
}

impl ProviderSpec {
    pub fn is_local_transport(&self) -> bool {
        !(self.base_url.starts_with("http://") || self.base_url.starts_with("https://"))
    }
}
