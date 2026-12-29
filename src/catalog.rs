//! The in-memory catalog: endpoints, resolved prices and provider status.
//!
//! M1 discovered once at startup. M2 keeps the same endpoint shape and adds a
//! diffing sync loop ([`sync`]) that hot-swaps the catalog without a restart.

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;

use crate::model::UpstreamModel;
use crate::pricing::{PriceBook, ResolvedPrice};
use crate::provider::Provider;
use crate::spec::FreeRule;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum AdmissionStatus {
    #[default]
    Pending,
    Passed,
    /// Eligible with a confidence penalty: no complete evidence yet, or the
    /// probe was inconclusive (429/402/5xx/network). Never a hard failure.
    Unproven(String),
    Failed(String),
}

impl AdmissionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Passed => "passed",
            Self::Unproven(_) => "unproven",
            Self::Failed(_) => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ObservedCaps {
    pub smoke: bool,
    pub tools: bool,
    pub json_schema: bool,
    pub context: bool,
}

#[derive(Debug, Clone)]
pub struct Endpoint {
    /// Index into `Catalog::providers`, preserving config order.
    pub provider_index: usize,
    pub provider_id: String,
    pub model: UpstreamModel,
    pub free: bool,
    /// Zero price per token, but a finite allowance. `free` mode prefers any
    /// unmetered zero-price endpoint over this one.
    pub metered: bool,
    /// The price that admission and spend actually use, with provenance.
    pub price: Option<ResolvedPrice>,
    /// Admission gate state. M4 refuses to route models that have not passed
    /// smoke (and, for tools/json routes, the matching probe).
    pub admission: AdmissionStatus,
    pub observed: Option<ObservedCaps>,
}

impl Endpoint {
    pub fn pricing(&self) -> Option<crate::model::Pricing> {
        self.price.map(|resolved| resolved.pricing)
    }
}

#[derive(Debug, Clone)]
pub struct ProviderStatus {
    pub id: String,
    pub base_url: String,
    pub reachable: bool,
    pub model_count: usize,
    pub free_count: usize,
    pub error: Option<String>,
    pub free_rule: FreeRule,
    /// The provider's `metered` attribute, surfaced to `models` and `doctor`.
    pub metered: bool,
}

#[derive(Debug, Clone, Default)]
pub struct Catalog {
    pub endpoints: Vec<Endpoint>,
    pub providers: Vec<ProviderStatus>,
}

impl Catalog {
    pub fn provider(&self, id: &str) -> Option<&ProviderStatus> {
        self.providers.iter().find(|provider| provider.id == id)
    }

    pub fn endpoint(&self, provider_id: &str, model_id: &str) -> Option<&Endpoint> {
        self.endpoints
            .iter()
            .find(|endpoint| endpoint.provider_id == provider_id && endpoint.model.id == model_id)
    }

    pub fn free_model_count(&self) -> usize {
        self.endpoints
            .iter()
            .filter(|endpoint| endpoint.free)
            .count()
    }

    /// Models this provider currently contributes, in catalog order.
    pub fn models_for(&self, provider_index: usize) -> Vec<UpstreamModel> {
        self.endpoints
            .iter()
            .filter(|endpoint| endpoint.provider_index == provider_index)
            .map(|endpoint| endpoint.model.clone())
            .collect()
    }
}

/// One provider's contribution to a catalog build.
struct ProviderData {
    index: usize,
    id: String,
    base_url: String,
    free_rule: FreeRule,
    models: Vec<UpstreamModel>,
    error: Option<String>,
    reachable: bool,
}

/// Ask every provider for its catalog concurrently. Failures are data, not
/// startup errors: a dead provider must not stop the gateway from serving.
pub async fn discover(
    providers: &[Arc<dyn Provider>],
    timeout: Duration,
    prices: &PriceBook,
) -> Catalog {
    let results = join_all(providers.iter().enumerate().map(|(index, provider)| {
        let id = provider.id().to_owned();
        let base_url = provider.spec().base_url.clone();
        let free_rule = provider.spec().free.clone();
        async move {
            let outcome = tokio::time::timeout(timeout, provider.list_models()).await;
            (index, id, base_url, free_rule, outcome)
        }
    }))
    .await;

    let data = results
        .into_iter()
        .map(|(index, id, base_url, free_rule, outcome)| match outcome {
            Ok(Ok(models)) => ProviderData {
                index,
                id,
                base_url,
                free_rule,
                models,
                error: None,
                reachable: true,
            },
            Ok(Err(error)) => ProviderData {
                index,
                id,
                base_url,
                free_rule,
                models: Vec::new(),
                error: Some(error.to_string()),
                reachable: false,
            },
            Err(_) => ProviderData {
                index,
                id,
                base_url,
                free_rule,
                models: Vec::new(),
                error: Some(format!(
                    "catalog request timed out after {}s",
                    timeout.as_secs()
                )),
                reachable: false,
            },
        })
        .collect::<Vec<_>>();

    assemble(providers, data, prices)
}

/// Refresh the catalog. `only` limits the fetch to one provider (the forced
/// refresh after a burst of `404`/`402`); a failed refresh keeps the previous
/// models instead of evicting a working pool.
pub async fn sync(
    providers: &[Arc<dyn Provider>],
    current: &Catalog,
    prices: &PriceBook,
    only: Option<&str>,
    timeout: Duration,
) -> Catalog {
    let selected = providers
        .iter()
        .enumerate()
        .filter(|(_, provider)| only.is_none_or(|wanted| provider.id() == wanted))
        .map(|(index, provider)| (index, provider.clone()))
        .collect::<Vec<_>>();

    let results = join_all(selected.into_iter().map(|(index, provider)| async move {
        let outcome = tokio::time::timeout(timeout, provider.list_models()).await;
        (index, outcome)
    }))
    .await;

    let fetched = results
        .into_iter()
        .map(|(index, outcome)| {
            (
                index,
                match outcome {
                    Ok(Ok(models)) => Some(models),
                    _ => None,
                },
            )
        })
        .collect::<std::collections::HashMap<_, _>>();

    let data = providers
        .iter()
        .enumerate()
        .map(|(index, provider)| {
            let previous = current.models_for(index);
            let error = match fetched.get(&index) {
                // Not selected: keep serving the last known model list.
                None => None,
                Some(Some(_)) => None,
                Some(None) => {
                    Some("catalog refresh failed; keeping the previous snapshot".to_owned())
                }
            };
            let reachable = match fetched.get(&index) {
                None => current
                    .providers
                    .get(index)
                    .map(|status| status.reachable)
                    .unwrap_or(true),
                Some(Some(_)) => true,
                Some(None) => false,
            };
            let models = match fetched.get(&index) {
                Some(Some(models)) => models.clone(),
                _ => previous,
            };
            ProviderData {
                index,
                id: provider.id().to_owned(),
                base_url: provider.spec().base_url.clone(),
                free_rule: provider.spec().free.clone(),
                models,
                error,
                reachable,
            }
        })
        .collect::<Vec<_>>();

    assemble(providers, data, prices)
}

/// Overlay admission evidence onto a freshly built catalog. With admission
/// disabled (tests and `--no-probe` smoke), every endpoint is marked passed
/// and declared caps are kept.
pub fn apply_evidence(catalog: &mut Catalog, evidence: &crate::admission::Evidence, enforce: bool) {
    for endpoint in &mut catalog.endpoints {
        if !enforce {
            endpoint.admission = AdmissionStatus::Passed;
            endpoint.observed = None;
            continue;
        }
        let version = crate::admission::model_version(&endpoint.model);
        let Some(probes) = evidence.get(&endpoint.provider_id, &endpoint.model.id, &version) else {
            // A cold install must be able to serve: no evidence is unproven,
            // not ineligible.
            endpoint.admission = AdmissionStatus::Unproven("not probed".to_owned());
            endpoint.observed = None;
            continue;
        };
        if probes.smoke_failed() {
            endpoint.admission = AdmissionStatus::Failed(
                probes
                    .smoke_detail()
                    .unwrap_or("smoke probe failed")
                    .to_owned(),
            );
            endpoint.observed = Some(probes.observed());
            continue;
        }
        if probes.smoke_inconclusive() {
            endpoint.admission = AdmissionStatus::Unproven(
                probes
                    .smoke_detail()
                    .unwrap_or("smoke probe was inconclusive")
                    .to_owned(),
            );
            endpoint.observed = Some(probes.observed());
            continue;
        }
        // Smoke passed. Only a definitive probe failure removes a capability;
        // an inconclusive one keeps the declared capability and marks the
        // whole model unproven so it ranks below proven models.
        let mut unproven = probes.unproven_reason();
        if probes.tools_failed() {
            endpoint.model.capabilities.tools = false;
        } else if probes.tools.is_none() {
            unproven.get_or_insert_with(|| "tools probe not run".to_owned());
        }
        if probes.json_failed() {
            endpoint.model.capabilities.json_schema = false;
        } else if probes.json.is_none() {
            unproven.get_or_insert_with(|| "json probe not run".to_owned());
        }
        if probes.context_failed() {
            let floor = 32_768;
            endpoint.model.context_length = Some(
                endpoint
                    .model
                    .context_length
                    .map_or(floor, |declared| declared.min(floor)),
            );
        } else if probes.context.is_none() && endpoint.model.context_length.unwrap_or(0) >= 32_768 {
            unproven.get_or_insert_with(|| "context probe not run".to_owned());
        }
        endpoint.observed = Some(probes.observed());
        endpoint.admission = match unproven {
            Some(reason) => AdmissionStatus::Unproven(reason),
            None => AdmissionStatus::Passed,
        };
    }
}

/// Meta-routers are routers, not models: they have no single family, price or
/// capability set, so they are excluded from admission and quality scoring.
pub fn is_meta_router(provider_id: &str, model_id: &str) -> bool {
    if provider_id != "openrouter" {
        return false;
    }
    let name = model_id.strip_prefix("openrouter/").unwrap_or(model_id);
    name == "auto" || name.starts_with("auto-") || name == "free" || name.starts_with("pareto-")
}

fn assemble(
    providers: &[Arc<dyn Provider>],
    data: Vec<ProviderData>,
    prices: &PriceBook,
) -> Catalog {
    let mut catalog = Catalog::default();

    for mut provider in data {
        provider
            .models
            .sort_by(|left, right| left.id.cmp(&right.id));

        let spec = providers
            .get(provider.index)
            .map(|provider| provider.spec());

        // Manual/config-declared models are merged in so they exist even when
        // upstream /models sync does not return them. Upstream wins on
        // collision (it has fresher metadata); manual entries fill gaps.
        if let Some(spec) = spec {
            for manual in &spec.manual_models {
                for id in manual.ids() {
                    if provider.models.iter().any(|model| model.id == id) {
                        continue;
                    }
                    let mut model = manual.model.clone();
                    model.id = id.to_owned();
                    provider.models.push(model);
                }
            }
            provider
                .models
                .sort_by(|left, right| left.id.cmp(&right.id));
        }

        let mut free_count = 0;

        for model in &provider.models {
            if is_meta_router(&provider.id, &model.id) {
                continue;
            }
            let free = provider.free_rule.is_free(model);
            if free {
                free_count += 1;
            }
            let price = spec.and_then(|spec| prices.resolve(spec, model));
            // Provider `/models` wins; models.dev is the fallback for the
            // completion clamp as well as the price.
            let mut resolved_model = model.clone();
            if resolved_model.max_output_tokens.is_none() {
                resolved_model.max_output_tokens = prices.output_limit(&provider.id, &model.id);
            }
            catalog.endpoints.push(Endpoint {
                provider_index: provider.index,
                provider_id: provider.id.clone(),
                model: resolved_model,
                free,
                metered: spec.is_some_and(|spec| spec.metered),
                price,
                admission: AdmissionStatus::Pending,
                observed: None,
            });
        }

        catalog.providers.push(ProviderStatus {
            id: provider.id,
            base_url: provider.base_url,
            reachable: provider.reachable,
            model_count: provider.models.len(),
            free_count,
            error: provider.error,
            free_rule: provider.free_rule,
            metered: spec.is_some_and(|spec| spec.metered),
        });
    }

    // Stable order: config provider order, then model id.
    catalog.endpoints.sort_by(|left, right| {
        (left.provider_index, &left.model.id).cmp(&(right.provider_index, &right.model.id))
    });

    catalog
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Capabilities, Pricing};
    use crate::pricing::PriceSource;
    use crate::spec::{AuthStrategy, ProviderSpec};
    use axum::http::HeaderMap;

    fn spec(id: &str) -> Arc<dyn Provider> {
        struct Stub(ProviderSpec);
        impl Provider for Stub {
            fn id(&self) -> &str {
                &self.0.id
            }
            fn spec(&self) -> &ProviderSpec {
                &self.0
            }
            fn list_models(
                &self,
            ) -> crate::provider::ProviderFuture<
                '_,
                Result<Vec<UpstreamModel>, crate::provider::UpstreamError>,
            > {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn chat(
                &self,
                _request: crate::provider::ChatRequest,
            ) -> crate::provider::ProviderFuture<
                '_,
                Result<crate::provider::ChatResponse, crate::provider::UpstreamError>,
            > {
                Box::pin(async {
                    Err(crate::provider::UpstreamError::Unimplemented(
                        "stub".to_owned(),
                    ))
                })
            }
        }
        Arc::new(Stub(ProviderSpec {
            id: id.to_owned(),
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            auth: AuthStrategy::None,
            free: FreeRule::All,
            limits: Default::default(),
            headers: HeaderMap::new(),
            pricing: Default::default(),
            metered: false,
            direct_token_fallback: false,
            manual_models: Vec::new(),
        }))
    }

    fn spec_with_manual(id: &str, manual: Vec<crate::spec::ManualModelSpec>) -> Arc<dyn Provider> {
        struct Stub(ProviderSpec);
        impl Provider for Stub {
            fn id(&self) -> &str {
                &self.0.id
            }
            fn spec(&self) -> &ProviderSpec {
                &self.0
            }
            fn list_models(
                &self,
            ) -> crate::provider::ProviderFuture<
                '_,
                Result<Vec<UpstreamModel>, crate::provider::UpstreamError>,
            > {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn chat(
                &self,
                _request: crate::provider::ChatRequest,
            ) -> crate::provider::ProviderFuture<
                '_,
                Result<crate::provider::ChatResponse, crate::provider::UpstreamError>,
            > {
                Box::pin(async {
                    Err(crate::provider::UpstreamError::Unimplemented(
                        "stub".to_owned(),
                    ))
                })
            }
        }
        Arc::new(Stub(ProviderSpec {
            id: id.to_owned(),
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            auth: AuthStrategy::None,
            free: FreeRule::All,
            limits: Default::default(),
            headers: HeaderMap::new(),
            pricing: Default::default(),
            metered: false,
            direct_token_fallback: false,
            manual_models: manual,
        }))
    }

    fn manual_model(id: &str) -> crate::spec::ManualModelSpec {
        crate::spec::ManualModelSpec {
            model: crate::model::UpstreamModel {
                id: id.to_owned(),
                family: None,
                context_length: Some(128_000),
                max_output_tokens: Some(8192),
                text_output: true,
                pricing: None,
                supported_parameters: vec!["tools".to_owned()],
                capabilities: Capabilities::from_supported_parameters(&["tools".to_owned()]),
            },
            aliases: Vec::new(),
        }
    }

    #[test]
    fn manual_models_are_merged_when_missing_from_upstream() {
        let providers = vec![spec_with_manual(
            "opencode-go",
            vec![
                manual_model("iceman-contributor-free"),
                manual_model("beam-contributor"),
            ],
        )];
        let data = vec![ProviderData {
            index: 0,
            id: "opencode-go".to_owned(),
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            free_rule: FreeRule::PricingZero,
            models: vec![crate::model::UpstreamModel {
                id: "existing".to_owned(),
                family: None,
                context_length: None,
                max_output_tokens: None,
                text_output: true,
                pricing: Some(Pricing {
                    prompt: 0.0,
                    completion: 0.0,
                }),
                supported_parameters: Vec::new(),
                capabilities: Capabilities::default(),
            }],
            error: None,
            reachable: true,
        }];

        let catalog = assemble(&providers, data, &PriceBook::default());
        let ids = catalog
            .endpoints
            .iter()
            .map(|e| (e.provider_id.as_str(), e.model.id.as_str()))
            .collect::<Vec<_>>();
        assert!(ids.contains(&("opencode-go", "beam-contributor")));
        assert!(ids.contains(&("opencode-go", "iceman-contributor-free")));
        assert!(ids.contains(&("opencode-go", "existing")));
        // manual models present even though upstream did not return them
        assert_eq!(catalog.endpoints.len(), 3);
    }

    #[test]
    fn manual_models_do_not_override_upstream_model() {
        let mut manual = manual_model("same");
        manual.model.context_length = Some(1);
        let providers = vec![spec_with_manual("acme", vec![manual])];
        let data = vec![ProviderData {
            index: 0,
            id: "acme".to_owned(),
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            free_rule: FreeRule::All,
            models: vec![crate::model::UpstreamModel {
                id: "same".to_owned(),
                family: None,
                context_length: Some(999),
                max_output_tokens: None,
                text_output: true,
                pricing: None,
                supported_parameters: Vec::new(),
                capabilities: Capabilities::default(),
            }],
            error: None,
            reachable: true,
        }];
        let catalog = assemble(&providers, data, &PriceBook::default());
        assert_eq!(catalog.endpoints.len(), 1);
        assert_eq!(catalog.endpoints[0].model.context_length, Some(999));
    }

    #[test]
    fn manual_model_aliases_are_added_as_catalog_entries() {
        let mut manual = manual_model("canonical");
        manual.aliases = vec!["alias-one".to_owned()];
        let providers = vec![spec_with_manual("acme", vec![manual])];
        let data = vec![ProviderData {
            index: 0,
            id: "acme".to_owned(),
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            free_rule: FreeRule::All,
            models: Vec::new(),
            error: None,
            reachable: true,
        }];
        let catalog = assemble(&providers, data, &PriceBook::default());
        let ids = catalog
            .endpoints
            .iter()
            .map(|e| e.model.id.as_str())
            .collect::<Vec<_>>();
        assert!(ids.contains(&"canonical"));
        assert!(ids.contains(&"alias-one"));
    }

    #[test]
    fn endpoints_carry_resolved_prices() {
        let providers = vec![spec("local")];
        let data = vec![ProviderData {
            index: 0,
            id: "local".to_owned(),
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            free_rule: FreeRule::All,
            models: vec![crate::model::UpstreamModel {
                id: "m".to_owned(),
                family: None,
                context_length: Some(4_096),
                max_output_tokens: None,
                text_output: true,
                pricing: None,
                supported_parameters: Vec::new(),
                capabilities: Capabilities::default(),
            }],
            error: None,
            reachable: true,
        }];
        // AllFree comes from the preset/config, not from the free rule.
        let prices = PriceBook::default();
        let catalog = assemble(&providers, data, &prices);
        assert_eq!(catalog.endpoints.len(), 1);
        // The stub's default preference is Provider and its model has no
        // price, so it stays unknown.
        assert!(catalog.endpoints[0].price.is_none());
        assert!(catalog.endpoints[0].free);
        assert_eq!(catalog.providers[0].free_count, 1);
    }

    #[test]
    fn meta_routers_are_not_catalog_models() {
        let providers = vec![spec("openrouter")];
        let data = vec![ProviderData {
            index: 0,
            id: "openrouter".to_owned(),
            base_url: "http://127.0.0.1:9/v1".to_owned(),
            free_rule: FreeRule::PricingZero,
            models: ["auto", "free", "pareto-code", "gemini-2-pro"]
                .into_iter()
                .map(|id| UpstreamModel {
                    id: id.to_owned(),
                    family: None,
                    context_length: Some(131_072),
                    max_output_tokens: None,
                    text_output: true,
                    pricing: Some(Pricing {
                        prompt: 0.0,
                        completion: 0.0,
                    }),
                    supported_parameters: Vec::new(),
                    capabilities: Capabilities::default(),
                })
                .collect(),
            error: None,
            reachable: true,
        }];
        let catalog = assemble(&providers, data, &PriceBook::default());
        let ids = catalog
            .endpoints
            .iter()
            .map(|endpoint| endpoint.model.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, vec!["gemini-2-pro"]);
    }

    #[test]
    fn unknown_prices_stay_none() {
        let endpoint = Endpoint {
            provider_index: 0,
            provider_id: "a".to_owned(),
            model: UpstreamModel {
                id: "m".to_owned(),
                family: None,
                context_length: None,
                max_output_tokens: None,
                text_output: true,
                pricing: Some(Pricing {
                    prompt: 0.0,
                    completion: 0.0,
                }),
                supported_parameters: Vec::new(),
                capabilities: Capabilities::default(),
            },
            free: true,
            metered: false,
            price: None,
            admission: AdmissionStatus::Pending,
            observed: None,
        };
        let _ = PriceSource::Provider;
        assert!(endpoint.pricing().is_none());
    }
}
