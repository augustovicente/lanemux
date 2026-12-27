//! M20: `free` mode prefers unmetered zero-price pools.
//!
//! A metered provider costs nothing per token but has a finite allowance.
//! `free` means unbounded, so it excludes metered/quota-limited pools entirely.
//! Quota-consuming upstreams must never be selected by free mode.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};

use lanemux::catalog::{AdmissionStatus, Catalog, Endpoint, ProviderStatus};
use lanemux::clock::ManualClock;
use lanemux::config::Config;
use lanemux::mode::Mode;
use lanemux::model::{Capabilities, Pricing, UpstreamModel};
use lanemux::pricing::{PriceSource, ResolvedPrice};
use lanemux::quality::QualityTable;
use lanemux::router::{Decision, RouteError, Router};
use lanemux::spec::FreeRule;

const NOW: i64 = 1_767_225_600_000;
const MTOK: f64 = 1_000_000.0;

fn zero() -> Pricing {
    Pricing {
        prompt: 0.0,
        completion: 0.0,
    }
}

fn priced(input_per_mtok: f64, output_per_mtok: f64) -> Pricing {
    Pricing {
        prompt: input_per_mtok / MTOK,
        completion: output_per_mtok / MTOK,
    }
}

fn caps() -> Capabilities {
    Capabilities {
        tools: true,
        vision: false,
        json_schema: true,
    }
}

fn endpoint(provider: &str, model: &str, pricing: Pricing, metered: bool) -> Endpoint {
    Endpoint {
        provider_index: 0,
        provider_id: provider.to_owned(),
        model: UpstreamModel {
            id: model.to_owned(),
            family: None,
            context_length: Some(131_072),
            max_output_tokens: Some(8_192),
            text_output: true,
            pricing: Some(pricing),
            supported_parameters: Vec::new(),
            capabilities: caps(),
        },
        free: pricing.is_zero(),
        metered,
        price: Some(ResolvedPrice {
            pricing,
            source: PriceSource::Provider,
        }),
        admission: AdmissionStatus::Passed,
        observed: None,
    }
}

fn provider(id: &str, metered: bool) -> ProviderStatus {
    ProviderStatus {
        id: id.to_owned(),
        base_url: format!("http://{id}.invalid/v1"),
        reachable: true,
        model_count: 1,
        free_count: 1,
        error: None,
        free_rule: FreeRule::All,
        metered,
    }
}

fn catalog(endpoints: Vec<Endpoint>, providers: Vec<ProviderStatus>) -> Catalog {
    Catalog {
        endpoints,
        providers,
    }
}

fn quality(scores: &[(&str, f64)]) -> QualityTable {
    let models = scores
        .iter()
        .map(|(model, score)| ((*model).to_owned(), *score))
        .collect::<HashMap<_, _>>();
    QualityTable::from_config_with_models(&HashMap::new(), &models)
}

fn router(modes: Vec<Mode>, quality: QualityTable) -> Router {
    Router::configured(
        modes,
        "free".to_owned(),
        900,
        30,
        quality,
        Arc::new(ManualClock::new(NOW)),
    )
}

fn body() -> Value {
    json!({
        "messages": [{"role": "user", "content": "Name three cities in Brazil."}],
        "max_tokens": 128
    })
}

fn choose(router: &Router, catalog: &Catalog, mode: &str) -> Result<Decision, RouteError> {
    let request = router.request(mode, None, &body()).expect("route request");
    router.choose_with(&request, catalog, &lanemux::router::OpenState)
}

/// One metered and one unmetered zero-price model of equal quality: `free`
/// chooses the unmetered one.
#[test]
fn free_prefers_an_unmetered_model_of_equal_quality() {
    let catalog = catalog(
        vec![
            endpoint("copilot", "metered-b", zero(), true),
            endpoint("local", "unmetered-a", zero(), false),
        ],
        vec![provider("copilot", true), provider("local", false)],
    );
    let router = router(
        vec![Mode::free()],
        quality(&[("metered-b", 0.80), ("unmetered-a", 0.80)]),
    );

    let decision = choose(&router, &catalog, "free").expect("free choice");
    assert_eq!(decision.provider_id, "local", "{decision:?}");
    assert_eq!(decision.model_id, "unmetered-a");
    assert!(
        !decision.why.contains(&"metered-fallback".to_owned()),
        "{decision:?}"
    );
}

/// A 0.15 quality advantage is not enough to make `free` drain a finite
/// allowance: the unmetered model still wins.
#[test]
fn free_prefers_a_slightly_weaker_unmetered_model() {
    let catalog = catalog(
        vec![
            endpoint("copilot", "metered-b", zero(), true),
            endpoint("local", "unmetered-a", zero(), false),
        ],
        vec![provider("copilot", true), provider("local", false)],
    );
    let router = router(
        vec![Mode::free()],
        quality(&[("metered-b", 0.90), ("unmetered-a", 0.75)]),
    );

    let decision = choose(&router, &catalog, "free").expect("free choice");
    assert_eq!(decision.provider_id, "local", "{decision:?}");
    assert_eq!(decision.model_id, "unmetered-a");
}

/// With only a metered/quota-limited model available, `free` excludes it
/// instead of consuming its allowance.
#[test]
fn free_excludes_metered_model_even_when_it_is_the_only_option() {
    let catalog = catalog(
        vec![endpoint("copilot", "metered-b", zero(), true)],
        vec![provider("copilot", true)],
    );
    let router = router(vec![Mode::free()], quality(&[("metered-b", 0.80)]));

    match choose(&router, &catalog, "free") {
        Err(RouteError::NoEligible { mode, excluded, .. }) => {
            assert_eq!(mode, "free");
            assert!(
                excluded
                    .iter()
                    .any(|e| e.reason.contains("metered/quota-limited")),
                "excluded: {excluded:?}"
            );
        }
        other => panic!("expected NoEligible, got {other:?}"),
    }
}

/// No eligible endpoint at all stays a 503.
#[test]
fn free_still_fails_when_nothing_is_eligible() {
    let catalog = catalog(
        vec![endpoint("acme", "priced-model", priced(2.5, 10.0), false)],
        vec![provider("acme", false)],
    );
    let router = router(vec![Mode::free()], quality(&[("priced-model", 0.92)]));

    match choose(&router, &catalog, "free") {
        Err(RouteError::NoEligible { mode, .. }) => assert_eq!(mode, "free"),
        other => panic!("expected NoEligible, got {other:?}"),
    }
}

/// `low` and `best` treat a metered model normally: it is zero-price, so it
/// scores on quality like any other free model.
#[test]
fn low_and_best_are_not_affected_by_the_flag() {
    let catalog = catalog(
        vec![
            endpoint("copilot", "metered-b", zero(), true),
            endpoint("local", "unmetered-a", zero(), false),
        ],
        vec![provider("copilot", true), provider("local", false)],
    );
    let router = router(
        vec![Mode::free(), Mode::low(), Mode::best()],
        quality(&[("metered-b", 0.90), ("unmetered-a", 0.75)]),
    );

    for mode in ["low", "best"] {
        let decision = choose(&router, &catalog, mode).expect("paid mode choice");
        assert_eq!(decision.provider_id, "copilot", "{mode}: {decision:?}");
        assert!(
            !decision.why.contains(&"metered-fallback".to_owned()),
            "{mode}: {decision:?}"
        );
    }
}

/// A custom mode is a policy the user wrote; it is not the `free` mode, so a
/// metered model keeps its normal zero-price score there.
#[test]
fn a_custom_mode_treats_a_metered_model_normally() {
    let catalog = catalog(
        vec![
            endpoint("copilot", "metered-b", zero(), true),
            endpoint("local", "unmetered-a", zero(), false),
        ],
        vec![provider("copilot", true), provider("local", false)],
    );
    let router = router(
        vec![Mode::default_for("custom")],
        quality(&[("metered-b", 0.90), ("unmetered-a", 0.75)]),
    );

    let decision = choose(&router, &catalog, "custom").expect("custom mode choice");
    assert_eq!(decision.provider_id, "copilot", "{decision:?}");
    assert!(
        !decision.why.contains(&"metered-fallback".to_owned()),
        "{decision:?}"
    );
}

/// The original invariant does not move: `free` never selects a priced model.
/// A metered zero-price model is also excluded now, so free mode returns no
/// eligible candidate rather than draining a quota-limited pool.
#[test]
fn free_never_selects_a_priced_or_metered_model() {
    let catalog = catalog(
        vec![
            endpoint("acme", "priced-model", priced(0.10, 0.20), false),
            endpoint("copilot", "metered-b", zero(), true),
        ],
        vec![provider("acme", false), provider("copilot", true)],
    );
    let router = router(
        vec![Mode::free()],
        quality(&[("priced-model", 0.95), ("metered-b", 0.70)]),
    );

    match choose(&router, &catalog, "free") {
        Err(RouteError::NoEligible { mode, excluded, .. }) => {
            assert_eq!(mode, "free");
            assert!(
                excluded.iter().any(|e| e.provider == "acme"),
                "priced should be excluded: {excluded:?}"
            );
            assert!(
                excluded.iter().any(|e| e.provider == "copilot"),
                "metered should be excluded: {excluded:?}"
            );
        }
        other => panic!("expected NoEligible, got {other:?}"),
    }
}

/// `metered` defaults to false; the Copilot preset sets it and an explicit
/// provider block wins over the preset.
#[test]
fn metered_defaults_to_false_and_the_copilot_preset_sets_it() {
    let config = Config::parse(
        r#"
[router]
default_mode = "free"

[providers.copilot]
preset = "copilot"
auth = { type = "none" }

[providers.ollama]
preset = "ollama"

[providers.custom]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
free = { kind = "all" }

[providers.forced]
base_url = "http://127.0.0.1:9/v1"
auth = { type = "none" }
metered = true
"#,
    )
    .expect("config");

    let by_id = |id: &str| {
        config
            .providers
            .iter()
            .find(|provider| provider.id == id)
            .unwrap_or_else(|| panic!("missing provider {id}"))
    };
    assert!(by_id("copilot").metered);
    assert!(!by_id("ollama").metered);
    assert!(!by_id("custom").metered);
    assert!(by_id("forced").metered);
    assert!(lanemux::presets::get("copilot").expect("preset").metered);
    assert!(
        lanemux::presets::get("opencode-go")
            .expect("preset")
            .metered
    );
    // Zen (non-go) free models consume shared pool/quota in practice.
    assert!(lanemux::presets::get("opencode").expect("preset").metered);
    assert!(!lanemux::presets::get("openrouter").expect("preset").metered);
}

/// Opencode Zen (non-go) is metered/quota-limited for free mode by default, so
/// its zero-priced models are excluded from `free` unless explicitly allowlisted.
/// An allowlisted opencode-go model id is admitted in free mode while
/// non-allowlisted opencode-go remains excluded; low/best are unaffected.
#[test]
fn opencode_zen_excluded_from_free_by_default_allowlist_admits_opencode_go() {
    let mut zen = endpoint("opencode", "kimi-k2.5-free", zero(), true);
    zen.provider_index = 0;
    let mut go_allowed = endpoint("opencode-go", "glm-5", zero(), true);
    go_allowed.provider_index = 1;
    let mut go_other = endpoint("opencode-go", "other-model", zero(), true);
    go_other.provider_index = 1;
    let catalog = Catalog {
        endpoints: vec![zen.clone(), go_allowed.clone(), go_other.clone()],
        providers: vec![provider("opencode", true), {
            let mut p = provider("opencode-go", true);
            p.model_count = 2;
            p.free_count = 2;
            p
        }],
    };
    let req_body = json!({"messages":[{"role":"user","content":"hi"}]});

    // Default: no allowlist => opencode zen and opencode-go excluded from free.
    let router = Router::configured(
        vec![Mode::free(), Mode::low(), Mode::best()],
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    );
    let req = router.request("free", None, &req_body).expect("request");
    let err = router
        .choose_with(&req, &catalog, &lanemux::router::OpenState)
        .unwrap_err();
    let RouteError::NoEligible { excluded, .. } = err else {
        panic!("expected NoEligible, got {err:?}");
    };
    assert!(excluded.iter().any(|e| {
        e.provider == "opencode"
            && e.reason
                .contains("metered/quota-limited provider excluded from free mode")
            && e.reason.contains("not in router.free_metered_allow")
    }));
    assert!(excluded.iter().any(|e| {
        e.provider == "opencode-go"
            && e.reason
                .contains("metered/quota-limited provider excluded from free mode")
    }));

    // Allowlist a specific opencode-go model id: admitted in free, others not.
    let router = Router::configured(
        vec![Mode::free(), Mode::low(), Mode::best()],
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    )
    .with_policy(lanemux::router::RoutingPolicy {
        scarcity: true,
        scarcity_weight: 0.90,
        numeric_heuristic: true,
        free_metered_allow: vec!["opencode-go/glm-5".to_owned()],
    });
    let decision = router
        .choose_with(&req, &catalog, &lanemux::router::OpenState)
        .expect("allowlisted model should be admitted");
    assert_eq!(decision.provider_id, "opencode-go");
    assert_eq!(decision.model_id, "glm-5");
    assert!(
        decision.why.iter().any(|w| w == "metered-allowlisted"),
        "why should mark allowlisted: {:?}",
        decision.why
    );

    // Non-allowlisted opencode-go model remains excluded in free mode.
    let only_other = Catalog {
        endpoints: vec![go_other],
        providers: vec![{
            let mut p = provider("opencode-go", true);
            p.model_count = 1;
            p.free_count = 1;
            p
        }],
    };
    let err = router
        .choose_with(&req, &only_other, &lanemux::router::OpenState)
        .unwrap_err();
    let RouteError::NoEligible { excluded, .. } = err else {
        panic!("expected NoEligible");
    };
    assert!(
        excluded[0]
            .reason
            .contains("not in router.free_metered_allow")
    );

    // low/best unaffected: metered models remain selectable there.
    for mode in ["low", "best"] {
        let req = router.request(mode, None, &req_body).expect("request");
        let decision = router
            .choose_with(&req, &catalog, &lanemux::router::OpenState)
            .unwrap_or_else(|e| panic!("{mode} should select a metered model: {e:?}"));
        assert!(
            decision.provider_id == "opencode" || decision.provider_id == "opencode-go",
            "{mode} picked unexpected provider: {}",
            decision.provider_id
        );
        assert!(
            !decision.why.iter().any(|w| w == "metered-allowlisted"),
            "{mode} should not use free-mode allowlist marker: {:?}",
            decision.why
        );
    }
}

/// Default allowlist admits the owner-confirmed quota-free opencode-go
/// contributor models, while opencode Zen remains excluded by default.
#[test]
fn default_free_metered_allowlist_admits_owner_confirmed_contributor_models() {
    let mut beam = endpoint("opencode-go", "beam-contributor", zero(), true);
    beam.provider_index = 0;
    let mut iceman = endpoint("opencode-go", "iceman-contributor-free", zero(), true);
    iceman.provider_index = 0;
    let mut zen = endpoint("opencode", "kimi-k2.5-free", zero(), true);
    zen.provider_index = 1;
    let catalog = Catalog {
        endpoints: vec![beam, iceman, zen],
        providers: vec![
            {
                let mut p = provider("opencode-go", true);
                p.model_count = 2;
                p.free_count = 2;
                p
            },
            provider("opencode", true),
        ],
    };
    let req_body = json!({"messages":[{"role":"user","content":"hi"}]});

    // Omitted/default policy admits the two contributor models.
    let router = Router::configured(
        vec![Mode::free(), Mode::low(), Mode::best()],
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    );
    let req = router.request("free", None, &req_body).expect("request");
    let decision = router
        .choose_with(&req, &catalog, &lanemux::router::OpenState)
        .expect("default allowlist should admit contributor models");
    assert_eq!(decision.provider_id, "opencode-go");
    assert!(
        decision.model_id == "beam-contributor" || decision.model_id == "iceman-contributor-free",
        "unexpected model: {}",
        decision.model_id
    );
    assert!(decision.why.iter().any(|w| w == "metered-allowlisted"));

    // Zen remains excluded even with default allowlist.
    let zen_only = Catalog {
        endpoints: vec![{
            let mut z = endpoint("opencode", "kimi-k2.5-free", zero(), true);
            z.provider_index = 0;
            z
        }],
        providers: vec![provider("opencode", true)],
    };
    let err = router
        .choose_with(&req, &zen_only, &lanemux::router::OpenState)
        .unwrap_err();
    let RouteError::NoEligible { excluded, .. } = err else {
        panic!("expected NoEligible, got {err:?}");
    };
    assert!(
        excluded[0]
            .reason
            .contains("metered/quota-limited provider excluded from free mode")
    );

    // Explicit empty allowlist disables defaults.
    let router_empty = Router::configured(
        vec![Mode::free(), Mode::low(), Mode::best()],
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    )
    .with_policy(lanemux::router::RoutingPolicy {
        scarcity: true,
        scarcity_weight: 0.90,
        numeric_heuristic: true,
        free_metered_allow: Vec::new(),
    });
    let err = router_empty
        .choose_with(&req, &catalog, &lanemux::router::OpenState)
        .unwrap_err();
    let RouteError::NoEligible { .. } = err else {
        panic!("expected NoEligible with empty allowlist");
    };
}
