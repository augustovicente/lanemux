//! Manual model catalog entries: config-declared models must be present in the
//! local catalog even when provider /models sync does not return them, routable
//! through the gateway, and attributed in spend-by-model.

use std::sync::Arc;

use lanemux::catalog::{self, AdmissionStatus};
use lanemux::clock::ManualClock;
use lanemux::config::Config;
use lanemux::mode::Mode;
use lanemux::model::UpstreamModel;
use lanemux::pricing::PriceBook;
use lanemux::provider::{ChatRequest, ChatResponse, Provider, ProviderFuture, UpstreamError};
use lanemux::quality::QualityTable;
use lanemux::router::Router;
use lanemux::spec::ProviderSpec;
use lanemux::store::{Database, RequestRecord, WriteOp, Writer};
use serde_json::json;

const NOW: i64 = 1_767_225_600_000;

struct EmptyProvider(ProviderSpec);

impl Provider for EmptyProvider {
    fn id(&self) -> &str {
        &self.0.id
    }
    fn spec(&self) -> &ProviderSpec {
        &self.0
    }
    fn list_models(&self) -> ProviderFuture<'_, Result<Vec<UpstreamModel>, UpstreamError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn chat(
        &self,
        _request: ChatRequest,
    ) -> ProviderFuture<'_, Result<ChatResponse, UpstreamError>> {
        Box::pin(async { Err(UpstreamError::Unimplemented("stub".to_owned())) })
    }
}

fn router() -> Router {
    Router::configured(
        vec![Mode::free(), Mode::low(), Mode::best()],
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    )
}

#[test]
fn config_parses_manual_models_and_aliases() {
    let config = Config::parse(
        r#"
[providers.opencode-go]
base_url = "https://opencode.ai/zen/v1"
auth = { type = "none" }
free = { kind = "pricing_zero" }
metered = true
manual_models = [
  { id = "iceman-contributor-free" },
  { id = "beam-contributor", aliases = ["beam"], context_length = 128000, max_output_tokens = 8192, tools = true }
]
"#,
    )
    .expect("config parses");

    let provider = config
        .providers
        .iter()
        .find(|p| p.id == "opencode-go")
        .expect("provider");
    assert_eq!(provider.manual_models.len(), 2);
    assert_eq!(
        provider.manual_models[0].model.id,
        "iceman-contributor-free"
    );
    assert_eq!(provider.manual_models[1].model.id, "beam-contributor");
    assert_eq!(provider.manual_models[1].aliases, vec!["beam".to_owned()]);
    assert_eq!(provider.manual_models[1].model.context_length, Some(128000));
    assert!(provider.manual_models[1].model.capabilities.tools);
}

#[tokio::test]
async fn manual_models_are_present_routable_and_attributed_in_spend_by_model() {
    let config = Config::parse(
        r#"
[providers.opencode-go]
base_url = "https://opencode.ai/zen/v1"
auth = { type = "none" }
free = { kind = "pricing_zero" }
metered = true
manual_models = [
  { id = "iceman-contributor-free", context_length = 128000, pricing = { input = 0, output = 0 } },
  { id = "beam-contributor", context_length = 128000, pricing = { input = 0, output = 0 } }
]
"#,
    )
    .expect("config parses");

    let spec = config
        .providers
        .iter()
        .find(|p| p.id == "opencode-go")
        .expect("provider")
        .clone();

    // Discover against an upstream that returns NO models: manual entries must
    // still be present in the local catalog.
    let providers: Vec<Arc<dyn Provider>> = vec![Arc::new(EmptyProvider(spec.clone()))];
    let mut catalog = catalog::discover(
        &providers,
        std::time::Duration::from_secs(1),
        &PriceBook::default(),
    )
    .await;

    let ids = catalog
        .endpoints
        .iter()
        .map(|e| (e.provider_id.as_str(), e.model.id.as_str()))
        .collect::<Vec<_>>();
    assert!(
        ids.contains(&("opencode-go", "iceman-contributor-free")),
        "manual iceman missing: {ids:?}"
    );
    assert!(
        ids.contains(&("opencode-go", "beam-contributor")),
        "manual beam missing: {ids:?}"
    );

    // A sync that still sees no upstream models must not drop manual entries.
    catalog = catalog::sync(
        &providers,
        &catalog,
        &PriceBook::default(),
        None,
        std::time::Duration::from_secs(1),
    )
    .await;
    let ids_after_sync = catalog
        .endpoints
        .iter()
        .map(|e| e.model.id.as_str())
        .collect::<Vec<_>>();
    assert!(ids_after_sync.contains(&"iceman-contributor-free"));
    assert!(ids_after_sync.contains(&"beam-contributor"));

    // Mark endpoints as passed admission so routing is allowed.
    for endpoint in &mut catalog.endpoints {
        endpoint.admission = AdmissionStatus::Passed;
    }

    // Routing selection: the default allowlist admits these owner-confirmed
    // quota-free contributor models in free mode.
    let router = router();
    let req = router
        .request(
            "free",
            None,
            &json!({"messages":[{"role":"user","content":"hi"}]}),
        )
        .expect("request");
    let decision = router
        .choose_with(&req, &catalog, &lanemux::router::OpenState)
        .expect("manual model should be routable");
    assert_eq!(decision.provider_id, "opencode-go");
    assert!(
        decision.model_id == "iceman-contributor-free" || decision.model_id == "beam-contributor",
        "unexpected model: {}",
        decision.model_id
    );

    // Spend/by-model attribution: a recorded request is reported by model.
    let dir = std::env::temp_dir().join(format!("lanemux-manual-catalog-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("tempdir");
    let path = dir.join("lanemux.db");
    let db = Database::open(&path).expect("open db");
    let writer = Writer::spawn(db);
    writer.send(WriteOp::Request(RequestRecord {
        at: NOW,
        provider: "opencode-go".to_owned(),
        model: decision.model_id.clone(),
        mode: Some("free".to_owned()),
        prompt_tokens: Some(10),
        completion_tokens: Some(5),
        cost_usd: Some(0.0),
        estimated: false,
        latency_ms: Some(42),
        outcome: "ok".to_owned(),
        compression: None,
    }));
    drop(writer); // flush

    let rows = lanemux::store::spend_by_model_report(&path, "2026-01").expect("report");
    assert_eq!(rows.len(), 1, "rows: {rows:?}");
    assert_eq!(rows[0].provider, "opencode-go");
    assert_eq!(rows[0].model, decision.model_id);
    assert_eq!(rows[0].mode, "free");
    assert_eq!(rows[0].requests, 1);
    let _ = std::fs::remove_dir_all(&dir);
}
