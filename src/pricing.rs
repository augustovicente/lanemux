//! Price resolution: provider `/models` → models.dev → config override.
//!
//! Prices are stored per token, because that is how OpenAI-compatible catalogs
//! report them. models.dev publishes USD per million tokens, so it is divided
//! once at parse time and never again.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::model::{Pricing, UpstreamModel};
use crate::spec::ProviderSpec;

pub const MODELS_DEV_URL: &str = "https://models.dev/api.json";
const MODELS_DEV_TIMEOUT: Duration = Duration::from_secs(30);

/// Where a price came from. Exposed on `/_system/catalog` so a surprising bill
/// has exactly one place to look.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceSource {
    Provider,
    ModelsDev,
    Override,
    AllFree,
}

impl PriceSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::ModelsDev => "models.dev",
            Self::Override => "override",
            Self::AllFree => "all_free",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "provider" => Some(Self::Provider),
            "models_dev" | "models.dev" => Some(Self::ModelsDev),
            "override" => Some(Self::Override),
            "all_free" => Some(Self::AllFree),
            _ => None,
        }
    }
}

/// A resolved price plus its provenance.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ResolvedPrice {
    pub pricing: Pricing,
    pub source: PriceSource,
}

/// How a provider prefers its prices to be found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PricePreference {
    /// Provider `/models` first, then models.dev, then config override.
    Provider,
    /// Never trust the provider's own numbers.
    ModelsDev,
    /// Local runtimes: everything is free.
    AllFree,
    /// Only a config override can price this provider.
    None,
}

impl PricePreference {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "provider" | "all" => Some(Self::Provider),
            "models_dev" | "models.dev" => Some(Self::ModelsDev),
            "all_free" => Some(Self::AllFree),
            "none" => Some(Self::None),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::ModelsDev => "models.dev",
            Self::AllFree => "all_free",
            Self::None => "none",
        }
    }
}

/// The parts of models.dev that pricing needs. The full file is ~6.5 MB; it is
/// parsed once per sync, never per request.
#[derive(Debug, Default, Clone)]
pub struct ModelsDev {
    by_provider: HashMap<String, HashMap<String, Pricing>>,
    by_model: HashMap<String, Pricing>,
    output_limits: HashMap<String, HashMap<String, u64>>,
    global_output_limits: HashMap<String, u64>,
}

impl ModelsDev {
    pub fn parse(text: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let providers = value
            .as_object()
            .ok_or_else(|| "models.dev payload must be an object".to_owned())?;

        let mut parsed = Self::default();
        // Sorted for determinism: the global fallback picks the first provider
        // that knows the model, and tests must not depend on map order.
        let mut provider_ids = providers.keys().cloned().collect::<Vec<_>>();
        provider_ids.sort();

        for provider_id in provider_ids {
            let Some(provider) = providers.get(&provider_id) else {
                continue;
            };
            let Some(models) = provider.get("models").and_then(Value::as_object) else {
                continue;
            };
            let mut prices = HashMap::new();
            let mut limits = HashMap::new();
            for (model_id, model) in models {
                if let Some(output) = model
                    .get("limit")
                    .and_then(|limit| limit.get("output"))
                    .and_then(as_u64)
                {
                    limits.insert(model_id.clone(), output);
                    parsed
                        .global_output_limits
                        .entry(model_id.clone())
                        .or_insert(output);
                }
                let Some(cost) = model.get("cost") else {
                    continue;
                };
                let Some(prompt) = cost.get("input").and_then(as_f64) else {
                    continue;
                };
                let Some(completion) = cost.get("output").and_then(as_f64) else {
                    continue;
                };
                let pricing = Pricing {
                    prompt: prompt / 1_000_000.0,
                    completion: completion / 1_000_000.0,
                };
                prices.insert(model_id.clone(), pricing);
                parsed.by_model.entry(model_id.clone()).or_insert(pricing);
            }
            if !prices.is_empty() {
                parsed.by_provider.insert(provider_id.clone(), prices);
            }
            if !limits.is_empty() {
                parsed.output_limits.insert(provider_id, limits);
            }
        }

        Ok(parsed)
    }

    pub fn lookup(&self, provider: &str, model: &str) -> Option<Pricing> {
        self.by_provider
            .get(provider)
            .and_then(|models| models.get(model).copied())
            .or_else(|| self.by_model.get(model).copied())
    }

    pub fn output_limit(&self, provider: &str, model: &str) -> Option<u64> {
        self.output_limits
            .get(provider)
            .and_then(|models| models.get(model).copied())
            .or_else(|| self.global_output_limits.get(model).copied())
    }

    pub fn model_count(&self) -> usize {
        self.by_model.len()
    }

    pub fn provider_count(&self) -> usize {
        self.by_provider.len()
    }
}

/// Fetch models.dev once. Called at startup and refreshed with the catalog
/// sync; never on the request path and never from a test.
pub async fn fetch_models_dev(client: &reqwest::Client) -> Result<ModelsDev, String> {
    let response = tokio::time::timeout(MODELS_DEV_TIMEOUT, client.get(MODELS_DEV_URL).send())
        .await
        .map_err(|_| {
            format!(
                "GET {MODELS_DEV_URL} timed out after {}s",
                MODELS_DEV_TIMEOUT.as_secs()
            )
        })?
        .map_err(|error| format!("GET {MODELS_DEV_URL}: {error}"))?;

    let status = response.status();
    if !status.is_success() {
        return Err(format!("GET {MODELS_DEV_URL} returned HTTP {status}"));
    }
    let text = response
        .text()
        .await
        .map_err(|error| format!("GET {MODELS_DEV_URL}: could not read body: {error}"))?;
    ModelsDev::parse(&text)
}

/// The resolved price book shared by catalog sync and admission.
#[derive(Debug, Default, Clone)]
pub struct PriceBook {
    overrides: HashMap<String, Pricing>,
    models_dev: Option<Arc<ModelsDev>>,
}

impl PriceBook {
    pub fn new(overrides: HashMap<String, Pricing>, models_dev: Option<Arc<ModelsDev>>) -> Self {
        Self {
            overrides,
            models_dev,
        }
    }

    pub fn with_models_dev(mut self, models_dev: Arc<ModelsDev>) -> Self {
        self.models_dev = Some(models_dev);
        self
    }

    pub fn models_dev(&self) -> Option<&Arc<ModelsDev>> {
        self.models_dev.as_ref()
    }

    pub fn output_limit(&self, provider: &str, model: &str) -> Option<u64> {
        self.models_dev
            .as_ref()
            .and_then(|catalog| catalog.output_limit(provider, model))
    }

    pub fn overrides(&self) -> &HashMap<String, Pricing> {
        &self.overrides
    }

    pub fn override_for(&self, provider: &ProviderSpec, model: &str) -> Option<Pricing> {
        provider
            .pricing
            .overrides
            .get(model)
            .copied()
            .or_else(|| {
                self.overrides
                    .get(&format!("{}/{model}", provider.id))
                    .copied()
            })
            .or_else(|| self.overrides.get(model).copied())
    }

    /// The documented trust order for the default preference:
    /// provider `/models`, then models.dev, then `[pricing.override]`.
    pub fn resolve(&self, provider: &ProviderSpec, model: &UpstreamModel) -> Option<ResolvedPrice> {
        match provider.pricing.preference {
            PricePreference::AllFree => Some(ResolvedPrice {
                pricing: Pricing {
                    prompt: 0.0,
                    completion: 0.0,
                },
                source: PriceSource::AllFree,
            }),
            PricePreference::None => {
                self.override_for(provider, &model.id)
                    .map(|pricing| ResolvedPrice {
                        pricing,
                        source: PriceSource::Override,
                    })
            }
            PricePreference::ModelsDev => self
                .models_dev
                .as_ref()
                .and_then(|catalog| catalog.lookup(&provider.id, &model.id))
                .map(|pricing| ResolvedPrice {
                    pricing,
                    source: PriceSource::ModelsDev,
                })
                .or_else(|| {
                    self.override_for(provider, &model.id)
                        .map(|pricing| ResolvedPrice {
                            pricing,
                            source: PriceSource::Override,
                        })
                }),
            PricePreference::Provider => model
                .pricing
                .map(|pricing| ResolvedPrice {
                    pricing,
                    source: PriceSource::Provider,
                })
                .or_else(|| {
                    self.models_dev
                        .as_ref()
                        .and_then(|catalog| catalog.lookup(&provider.id, &model.id))
                        .map(|pricing| ResolvedPrice {
                            pricing,
                            source: PriceSource::ModelsDev,
                        })
                })
                .or_else(|| {
                    self.override_for(provider, &model.id)
                        .map(|pricing| ResolvedPrice {
                            pricing,
                            source: PriceSource::Override,
                        })
                }),
        }
    }
}

fn as_u64(value: &Value) -> Option<u64> {
    match value {
        Value::Number(number) => number.as_u64(),
        Value::String(text) => text.trim().parse().ok(),
        _ => None,
    }
}

fn as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.trim().parse().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{FreeRule, ProviderSpec};
    use axum::http::HeaderMap;

    pub(crate) const FIXTURE: &str = include_str!("../tests/fixtures/models_dev.json");

    fn provider(id: &str, preference: PricePreference) -> ProviderSpec {
        ProviderSpec {
            id: id.to_owned(),
            base_url: "https://example.invalid/v1".to_owned(),
            auth: crate::spec::AuthStrategy::None,
            free: FreeRule::None,
            limits: Default::default(),
            headers: HeaderMap::new(),
            pricing: crate::spec::ProviderPricing {
                preference,
                overrides: HashMap::new(),
            },
            metered: false,
            direct_token_fallback: false,
            manual_models: Vec::new(),
        }
    }

    fn model(id: &str, pricing: Option<Pricing>) -> UpstreamModel {
        UpstreamModel {
            id: id.to_owned(),
            family: None,
            context_length: Some(131_072),
            max_output_tokens: None,
            text_output: true,
            pricing,
            supported_parameters: Vec::new(),
            capabilities: Default::default(),
        }
    }

    #[test]
    fn models_dev_costs_are_per_token_after_parsing() {
        let catalog = ModelsDev::parse(FIXTURE).expect("fixture");
        assert_eq!(catalog.model_count(), 4);
        assert_eq!(catalog.provider_count(), 3);
        let price = catalog.lookup("groq", "llama-fast").expect("groq price");
        assert!((price.prompt - 0.0000001).abs() < 1e-12);
        assert!((price.completion - 0.0000002).abs() < 1e-12);
        assert_eq!(catalog.output_limit("acme", "dev-priced"), Some(8192));
    }

    #[test]
    fn provider_price_wins_then_models_dev_then_override() {
        let catalog = Arc::new(ModelsDev::parse(FIXTURE).expect("fixture"));
        let mut overrides = HashMap::new();
        overrides.insert(
            "groq/llama-fast".to_owned(),
            Pricing {
                prompt: 9.0,
                completion: 9.0,
            },
        );
        let book = PriceBook::new(overrides, Some(catalog));

        let provider_price = Pricing {
            prompt: 0.001,
            completion: 0.002,
        };
        let resolved = book
            .resolve(
                &provider("groq", PricePreference::Provider),
                &model("llama-fast", Some(provider_price)),
            )
            .expect("provider price");
        assert_eq!(resolved.source, PriceSource::Provider);
        assert_eq!(resolved.pricing, provider_price);

        let resolved = book
            .resolve(
                &provider("groq", PricePreference::Provider),
                &model("llama-fast", None),
            )
            .expect("models.dev price");
        assert_eq!(resolved.source, PriceSource::ModelsDev);

        let resolved = book
            .resolve(
                &provider("groq", PricePreference::ModelsDev),
                &model("llama-fast", Some(provider_price)),
            )
            .expect("models.dev preference");
        assert_eq!(resolved.source, PriceSource::ModelsDev);

        let resolved = book
            .resolve(
                &provider("acme", PricePreference::Provider),
                &model("llama-fast", None),
            )
            .expect("global models.dev fallback");
        assert_eq!(resolved.source, PriceSource::ModelsDev);

        let resolved = book
            .resolve(
                &provider("groq", PricePreference::None),
                &model("llama-fast", Some(provider_price)),
            )
            .expect("override");
        assert_eq!(resolved.source, PriceSource::Override);
        assert_eq!(resolved.pricing.prompt, 9.0);
    }

    #[test]
    fn all_free_is_zero_and_unknown_stays_unknown() {
        let book = PriceBook::default();
        let resolved = book
            .resolve(
                &provider("local", PricePreference::AllFree),
                &model("anything", None),
            )
            .expect("all free");
        assert_eq!(resolved.source, PriceSource::AllFree);
        assert!(resolved.pricing.is_zero());

        assert!(
            book.resolve(
                &provider("acme", PricePreference::Provider),
                &model("mystery", None)
            )
            .is_none()
        );
    }
}
