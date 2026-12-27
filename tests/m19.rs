//! M19: `lanemux models` and the side-effect-free `/_system/route` behind it.
//!
//! The ranking tests are router-level and deterministic; the endpoint and CLI
//! tests run against a loopback-only gateway with a fake upstream, so no
//! external network or credential is touched.

mod common;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::response::Response;
use axum::routing::post;
use serde_json::{Value, json};
use tokio::task::JoinHandle;

use lanemux::catalog::{AdmissionStatus, Catalog, Endpoint, ProviderStatus};
use lanemux::clock::{ManualClock, SystemClock};
use lanemux::config::Config;
use lanemux::mode::{Class, Mode, Objective, OnBudgetEnd, PriceCeiling, UnknownQuality};
use lanemux::model::{Capabilities, Pricing, UpstreamModel};
use lanemux::pricing::{PriceSource, ResolvedPrice};
use lanemux::quality::QualityTable;
use lanemux::router::{OpenState, RoutePreview, Router};
use lanemux::server::{AdmissionMode, AppState, BootstrapOptions};
use lanemux::spec::FreeRule;
use lanemux::state::{FailureKind, QuotaKind, RuntimeState};

use common::{KEY, models_router, spawn, start_proxy_with, unique_store_path};

const NOW: i64 = 1_767_225_600_000;
const MTOK: f64 = 1_000_000.0;

fn price(input_per_mtok: f64, output_per_mtok: f64) -> Pricing {
    Pricing {
        prompt: input_per_mtok / MTOK,
        completion: output_per_mtok / MTOK,
    }
}

fn upstream_model(
    id: &str,
    context: u64,
    pricing: Option<Pricing>,
    tools: bool,
    text_output: bool,
) -> UpstreamModel {
    UpstreamModel {
        id: id.to_owned(),
        family: None,
        context_length: Some(context),
        max_output_tokens: Some(8_192),
        text_output,
        pricing,
        supported_parameters: if tools {
            vec!["tools".to_owned(), "response_format".to_owned()]
        } else {
            Vec::new()
        },
        capabilities: Capabilities {
            tools,
            vision: false,
            json_schema: tools,
        },
    }
}

fn endpoint(provider: &str, model: UpstreamModel) -> Endpoint {
    let pricing = model.pricing;
    Endpoint {
        provider_index: 0,
        provider_id: provider.to_owned(),
        free: pricing.is_some_and(|pricing| pricing.is_zero()),
        metered: false,
        price: pricing.map(|pricing| ResolvedPrice {
            pricing,
            source: PriceSource::Provider,
        }),
        model,
        admission: AdmissionStatus::Passed,
        observed: None,
    }
}

fn provider(id: &str, reachable: bool, models: usize) -> ProviderStatus {
    ProviderStatus {
        id: id.to_owned(),
        base_url: format!("http://{id}.invalid/v1"),
        reachable,
        model_count: models,
        free_count: 0,
        error: (!reachable).then(|| "connection refused".to_owned()),
        free_rule: FreeRule::None,
        metered: false,
    }
}

/// Every exclusion reason has a target here, plus the two models that stay
/// eligible under the default mode.
fn catalog() -> Catalog {
    let free = Some(price(0.0, 0.0));
    let mut endpoints = vec![
        endpoint("acme", upstream_model("gpt-4.1", 128_000, free, true, true)),
        endpoint(
            "acme",
            upstream_model("gemma-7b", 128_000, free, true, true),
        ),
        endpoint(
            "acme",
            upstream_model("costly", 128_000, Some(price(0.06, 0.24)), true, true),
        ),
        endpoint(
            "acme",
            upstream_model("unpriced", 128_000, None, true, true),
        ),
        endpoint(
            "acme",
            upstream_model("no-tools", 128_000, free, false, true),
        ),
        endpoint("acme", upstream_model("tiny", 8_000, free, true, true)),
        endpoint(
            "acme",
            upstream_model("audio-only", 128_000, free, false, false),
        ),
        endpoint(
            "apple",
            upstream_model("on-device", 4_096, free, false, true),
        ),
    ];
    for endpoint in &mut endpoints {
        endpoint.provider_index = match endpoint.provider_id.as_str() {
            "acme" => 0,
            "apple" => 1,
            _ => 2,
        };
    }
    Catalog {
        endpoints,
        providers: vec![
            provider("acme", true, 7),
            provider("apple", true, 1),
            provider("dead", false, 0),
            provider("empty", true, 0),
        ],
    }
}

/// The exact shape of the real catalog that produced the rank-8 report: a
/// proven Copilot search model with a low score, and a higher-scoring unproven
/// OpenCode model. Selection puts proven first; the preview must still be
/// globally descending by score.
fn reported_catalog() -> Catalog {
    let free = Some(price(0.0, 0.0));
    let mut endpoints = vec![
        endpoint(
            "copilot",
            upstream_model("gpt-4.1", 128_000, free, true, true),
        ),
        endpoint(
            "copilot",
            upstream_model("copilot-search-a", 128_000, free, true, true),
        ),
        endpoint(
            "opencode",
            upstream_model("deepseek-v4.1-flash-free", 128_000, free, true, true),
        ),
    ];
    endpoints[0].provider_index = 0;
    endpoints[1].provider_index = 0;
    endpoints[2].provider_index = 1;
    endpoints[2].admission = AdmissionStatus::Unproven("not probed yet".to_owned());
    Catalog {
        endpoints,
        providers: vec![provider("copilot", true, 2), provider("opencode", true, 1)],
    }
}

fn modes() -> Vec<Mode> {
    let cheap = Mode {
        id: "cheap".to_owned(),
        label: "Cheap".to_owned(),
        max_price: PriceCeiling {
            input: 0.05,
            output: 0.10,
        },
        max_request_cost: Some(1.0),
        monthly_budget: 0.0,
        min_quality: 0.0,
        unknown_quality: UnknownQuality::Allow,
        objective: Objective::Cost,
        on_budget_end: OnBudgetEnd::Fail,
    };
    let picky = Mode {
        id: "picky".to_owned(),
        label: "Picky".to_owned(),
        max_price: PriceCeiling {
            input: 1_000.0,
            output: 1_000.0,
        },
        max_request_cost: None,
        monthly_budget: 0.0,
        min_quality: 0.90,
        unknown_quality: UnknownQuality::Allow,
        objective: Objective::Quality,
        on_budget_end: OnBudgetEnd::Fail,
    };
    vec![Mode::free(), cheap, picky, Mode::low(), Mode::best()]
}

fn router() -> Router {
    Router::configured(
        modes(),
        "free".to_owned(),
        900,
        30,
        QualityTable::default(),
        Arc::new(ManualClock::new(NOW)),
    )
}

fn reason_for(preview: &RoutePreview, provider: &str, model: &str) -> String {
    preview
        .excluded
        .iter()
        .find(|entry| entry.provider == provider && entry.model.as_deref() == Some(model))
        .unwrap_or_else(|| panic!("no exclusion for {provider}/{model}"))
        .reason
        .clone()
}

fn candidate_ids(preview: &RoutePreview) -> Vec<(String, String)> {
    preview
        .candidates
        .iter()
        .map(|candidate| (candidate.provider.clone(), candidate.model.clone()))
        .collect()
}

/// 1. The top of the dry run is the router's actual choice, score included.
#[test]
fn the_ranked_first_candidate_is_the_router_choice() {
    let catalog = catalog();
    let router = router();
    let live = OpenState;

    for mode in ["free", "cheap", "picky"] {
        let preview = router
            .route_preview(mode, &catalog, &live)
            .expect("route preview");
        let request = router
            .request(mode, None, &json!({}))
            .expect("route request");
        let decision = router
            .choose_with(&request, &catalog, &live)
            .expect("routing decision");

        let top = preview.candidates.first().expect("candidate");
        assert_eq!(top.rank, 1, "{mode}");
        assert_eq!(
            (&top.provider, &top.model),
            (&decision.provider_id, &decision.model_id),
            "{mode}"
        );
        assert!(
            (top.score - decision.score).abs() < 1e-12,
            "{mode}: preview {} vs decision {}",
            top.score,
            decision.score
        );
        assert!(
            (top.effective_score - decision.score).abs() < 1e-12,
            "{mode}: printed {} vs decision {}",
            top.effective_score,
            decision.score
        );
        // The terms describe the same score the router used, not a re-round.
        assert!(top.why.iter().any(|phrase| phrase.starts_with("quality ")));
        assert!(top.why.iter().any(|phrase| phrase.starts_with("health ")));
    }
}

/// 1b. Rank is the true position in a globally descending score order, over
/// the real catalog shape that produced the rank-8 report. Provenance still
/// drives selection; it no longer reorders the reported list.
#[test]
fn the_reported_rank_8_case_is_now_globally_descending() {
    let catalog = reported_catalog();
    let router = router();
    let preview = router
        .route_preview("auto", &catalog, &OpenState)
        .expect("preview");

    let scores = preview
        .candidates
        .iter()
        .map(|candidate| candidate.score)
        .collect::<Vec<_>>();
    let mut descending = scores.clone();
    descending.sort_by(|left, right| right.total_cmp(left));
    assert_eq!(scores, descending, "scores are not globally descending");

    for (index, candidate) in preview.candidates.iter().enumerate() {
        assert_eq!(candidate.rank, index + 1, "rank gap at {index}");
    }

    // The exact inversion from the report: the proven search model (0.583)
    // must sit below the unproven model (0.690), not above it.
    let position = |model: &str| {
        preview
            .candidates
            .iter()
            .position(|candidate| candidate.model == model)
            .unwrap_or_else(|| panic!("{model} missing"))
    };
    let search = position("copilot-search-a");
    let deepseek = position("deepseek-v4.1-flash-free");
    assert!(deepseek < search, "{:?}", preview.candidates);
    assert!(
        preview.candidates[deepseek].score > preview.candidates[search].score,
        "lower score still ranked above a higher one"
    );
    assert!(preview.candidates[search].score < 0.60);
    assert!(preview.candidates[deepseek].score > 0.65);

    // The top is still the endpoint the router actually chooses.
    let request = router
        .request("auto", None, &json!({}))
        .expect("route request");
    let decision = router
        .choose_with(&request, &catalog, &OpenState)
        .expect("decision");
    assert_eq!(preview.candidates[0].provider, decision.provider_id);
    assert_eq!(preview.candidates[0].model, decision.model_id);
}

/// 2. One target per documented exclusion reason, with the router's wording.
#[test]
fn every_exclusion_reason_is_listed_in_the_routers_own_words() {
    let catalog = catalog();
    let router = router();
    let live = OpenState;

    let cheap = router
        .route_preview("cheap", &catalog, &live)
        .expect("cheap");
    let reason = reason_for(&cheap, "acme", "costly");
    assert!(reason.contains("exceeds mode `cheap` ceiling"), "{reason}");

    let picky = router
        .route_preview("picky", &catalog, &live)
        .expect("picky");
    let reason = reason_for(&picky, "acme", "gemma-7b");
    assert!(reason.contains("below mode `picky` floor 0.90"), "{reason}");

    let free = router.route_preview("free", &catalog, &live).expect("free");
    let reason = reason_for(&free, "acme", "unpriced");
    assert!(reason.contains("price unknown"), "{reason}");

    let reason = reason_for(&free, "acme", "no-tools");
    assert!(
        reason.contains("missing required capability: tool calling"),
        "{reason}"
    );

    let reason = reason_for(&free, "acme", "tiny");
    assert!(reason.contains("class minimum 65536"), "{reason}");

    let reason = reason_for(&free, "acme", "audio-only");
    assert!(reason.contains("output modality is not text"), "{reason}");

    let reason = reason_for(&free, "apple", "on-device");
    assert!(reason.contains("on-device is the last resort"), "{reason}");
}

fn runtime(tag: &str) -> (RuntimeState, PathBuf) {
    let path = unique_store_path(tag);
    let config = Config::parse("").expect("default config");
    let state =
        RuntimeState::open(&path, &config, Arc::new(ManualClock::new(NOW))).expect("runtime state");
    (state, path)
}

/// 2 (continued). Breaker and quota wording comes from the live state, not a
/// test double, so the command cannot paraphrase the router.
#[test]
fn breaker_and_quota_exclusions_are_the_live_wording() {
    let catalog = catalog();
    let router = router();

    let (breaker_state, _path) = runtime("m19-breaker");
    breaker_state.observe_failure(
        "acme",
        "gpt-4.1",
        FailureKind::RateLimit,
        Some(429),
        None,
        Some(Duration::from_secs(41)),
    );
    let preview = router
        .route_preview("free", &catalog, &breaker_state)
        .expect("breaker preview");
    let reason = reason_for(&preview, "acme", "gpt-4.1");
    assert!(reason.contains("breaker open"), "{reason}");
    assert!(reason.contains("41"), "{reason}");

    let (quota_state, _path) = runtime("m19-quota");
    quota_state.exhaust_quota_kind("acme", QuotaKind::Monthly, NOW + 3_600_000);
    let preview = router
        .route_preview("free", &catalog, &quota_state)
        .expect("quota preview");
    let reason = reason_for(&preview, "acme", "gemma-7b");
    assert!(reason.contains("monthly quota exhausted"), "{reason}");
}

/// 3. `/_system/route` writes nothing: store rows, live quota, spend, breakers,
/// decisions and stickiness are all byte-identical before and after.
#[tokio::test]
async fn the_route_endpoint_mutates_no_state() {
    let gateway = Gateway::start("m19-no-writes").await;

    // Give every kind of state a non-trivial value first, so "unchanged" is
    // not just "still empty": a quota window, a spend row, a breaker outcome
    // and a sticky pin all exist before the dry run.
    gateway.state.runtime.seed_monthly_quota(
        "acme",
        200,
        10,
        gateway.state.runtime.now_ms() + 30 * 86_400_000,
    );
    gateway
        .state
        .runtime
        .charge_spend("free", "acme", 0.001, 0.0);
    gateway
        .state
        .runtime
        .observe_success("acme", "gpt-4.1", 200, Some(12));
    gateway
        .state
        .router
        .confirm_success(Some("m19-session"), "acme", "gpt-4.1");

    let before = gateway.snapshot();

    for _ in 0..3 {
        let response = gateway
            .client
            .get(format!("{}/_system/route?model=auto", gateway.root))
            .bearer_auth(KEY)
            .send()
            .await
            .expect("route response");
        assert_eq!(response.status(), 200);
        let body: Value = response.json().await.expect("route json");
        assert!(body["candidates"].is_array());
    }

    let after = gateway.snapshot();
    assert_eq!(before, after, "the dry run changed live or persisted state");
}

/// 4. A `-raw` id keeps the candidate set and order; only compression differs.
#[test]
fn raw_ids_return_the_same_candidates_as_their_base() {
    let catalog = catalog();
    let router = router();
    let live = OpenState;

    for mode in ["free", "cheap", "picky"] {
        let plain = router.route_preview(mode, &catalog, &live).expect(mode);
        let raw = router
            .route_preview(&format!("{mode}-raw"), &catalog, &live)
            .expect("raw preview");
        assert_eq!(plain.mode, raw.mode, "{mode}");
        assert_eq!(candidate_ids(&plain), candidate_ids(&raw), "{mode}");
        assert!(
            plain
                .candidates
                .iter()
                .zip(raw.candidates.iter())
                .all(|(left, right)| (left.score - right.score).abs() < 1e-12),
            "{mode}"
        );
        assert!(!plain.raw && raw.raw, "{mode}");
    }

    let auto = router.route_preview("auto", &catalog, &live).expect("auto");
    let auto_raw = router
        .route_preview("auto-raw", &catalog, &live)
        .expect("auto-raw");
    assert_eq!(candidate_ids(&auto), candidate_ids(&auto_raw));
    assert!(auto_raw.raw);
}

/// 5. A gateway that is not answering prints the `doctor` sentence and exits
/// non-zero; it must not paint a stale table.
#[tokio::test]
async fn an_unreachable_gateway_prints_not_serving_and_exits_nonzero() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("pick a dead port");
    let port = listener.local_addr().expect("dead address").port();
    drop(listener);
    let config = write_config(
        &format!("[server]\nbind = \"127.0.0.1\"\nport = {port}\nauth = \"none\"\n"),
        "m19-dead",
    );

    let output = run_cli(&config, &[], |command| {
        command.env_remove("LANEMUX_KEY");
    })
    .await;
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(!output.status.success(), "exit was zero\n{stdout}");
    assert!(stdout.contains("not serving ("), "{stdout}");
    assert!(!stdout.contains("MODEL"), "{stdout}");
    assert!(!stdout.contains("EXCLUDED"), "{stdout}");
}

/// 6. `--json` is the endpoint shape: both arrays, with terms behind each
/// score.
#[tokio::test]
async fn json_output_parses_and_contains_both_arrays() {
    let gateway = Gateway::start("m19-json").await;
    let output = run_cli(&gateway.config, &["--json"], |_| {}).await;
    assert!(
        output.status.success(),
        "exit {}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let body: Value = serde_json::from_slice(&output.stdout).expect("valid JSON");
    assert_eq!(body["model"], "auto");
    assert_eq!(body["mode"], "free");
    let candidates = body["candidates"].as_array().expect("candidates array");
    let excluded = body["excluded"].as_array().expect("excluded array");
    assert!(!candidates.is_empty(), "{body}");
    assert!(!excluded.is_empty(), "{body}");

    let first = &candidates[0];
    for field in [
        "rank",
        "provider",
        "model",
        "score",
        "effective_score",
        "terms",
        "why",
    ] {
        assert!(!first[field].is_null(), "missing {field}: {first}");
    }
    assert_eq!(first["rank"], 1);
    assert!(first["score"].is_number() && first["effective_score"].is_number());
    assert!(first["terms"]["objective"].is_string());
    for field in ["primary", "quality", "cost", "health", "scarcity"] {
        assert!(first["terms"][field].is_number(), "missing terms.{field}");
    }
    assert!(first["why"].as_array().is_some_and(|why| !why.is_empty()));

    let exclusion = &excluded[0];
    assert!(exclusion["provider"].is_string());
    assert!(exclusion["reason"].is_string());
}

/// 7. Every known model appears exactly once, as a candidate or an exclusion,
/// and the CLI's footer counts agree with the two sections.
#[tokio::test]
async fn every_known_model_appears_once_and_the_counts_agree() {
    let gateway = Gateway::start("m19-complete").await;
    let body = gateway.route("auto").await;
    let candidates = body["candidates"].as_array().expect("candidates");
    let excluded = body["excluded"].as_array().expect("excluded");

    let mut seen = BTreeSet::new();
    for candidate in candidates {
        let id = format!(
            "{}/{}",
            candidate["provider"].as_str().expect("provider"),
            candidate["model"].as_str().expect("model")
        );
        assert!(seen.insert(id.clone()), "duplicate {id}");
    }
    let mut excluded_models = 0;
    for entry in excluded {
        // The route view is model-level by construction: every exclusion names
        // one model, so candidates + exclusions is exactly the catalog.
        assert!(entry["model"].is_string(), "model-less exclusion: {entry}");
        let model = entry["model"].as_str().expect("model");
        let id = format!("{}/{model}", entry["provider"].as_str().expect("provider"));
        assert!(seen.insert(id.clone()), "duplicate {id}");
        excluded_models += 1;
    }

    let known = gateway
        .state
        .catalog()
        .endpoints
        .iter()
        .map(|endpoint| format!("{}/{}", endpoint.provider_id, endpoint.model.id))
        .collect::<BTreeSet<_>>();
    assert_eq!(seen, known, "the sections are not the complete catalog");
    assert_eq!(candidates.len() + excluded_models, known.len());
    assert_eq!(excluded_models, excluded.len());

    let output = run_cli(&gateway.config, &[], |_| {}).await;
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.contains(&format!(
            "{}  ·  {} excluded",
            count(candidates.len(), "candidate"),
            excluded.len()
        )),
        "{text}"
    );
    assert!(text.contains("SCORE is the ordered score"), "{text}");
    assert!(
        text.contains("complete set the router considered"),
        "{text}"
    );
}

/// The display filters do not invent entries: `--provider` keeps only that
/// provider, and `--limit` admits what it hid.
#[tokio::test]
async fn provider_and_limit_filters_only_remove_rows() {
    let gateway = Gateway::start("m19-filters").await;
    let output = run_cli(&gateway.config, &["--provider", "acme"], |_| {}).await;
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("acme/gpt-4.1"), "{text}");
    assert!(!text.contains("dead"), "{text}");

    let output = run_cli(&gateway.config, &["--limit", "1"], |_| {}).await;
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.contains("3 more candidates not shown (--limit 1)"),
        "{text}"
    );
    assert!(text.contains("EXCLUDED"), "{text}");
}

/// The grouping is presentation-only, but its arithmetic has to be exact:
/// the header total, the group counts and the printed rows are one number.
#[tokio::test]
async fn grouped_exclusions_add_up_and_are_ordered() {
    let gateway = Gateway::start("m19-grouped").await;
    let body = gateway.route("auto").await;
    let excluded = body["excluded"].as_array().expect("excluded").len();

    let output = run_cli(&gateway.config, &[], |_| {}).await;
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains(&format!("EXCLUDED ({excluded})")), "{text}");

    let groups = group_headers(&text);
    assert!(!groups.is_empty(), "{text}");
    assert_eq!(
        groups.iter().map(|(_, count)| count).sum::<usize>(),
        excluded,
        "group counts do not sum to the header total\n{text}"
    );
    assert!(
        groups.windows(2).all(|pair| pair[0].1 >= pair[1].1),
        "groups are not in descending count: {groups:?}\n{text}"
    );

    let rows = text.lines().filter(|line| line.starts_with("    ")).count();
    assert_eq!(
        rows, excluded,
        "row count disagrees with the header\n{text}"
    );

    for (label, count) in &groups {
        let ids = rows_after_group(&text, label);
        assert_eq!(ids.len(), *count, "{label}\n{text}");
        let mut sorted = ids.clone();
        sorted.sort();
        assert_eq!(ids, sorted, "{label} rows are not alphabetical\n{text}");
    }
}

fn group_headers(text: &str) -> Vec<(String, usize)> {
    text.lines()
        .filter_map(|line| {
            let line = line.strip_prefix("  ")?;
            if line.starts_with(' ') {
                return None;
            }
            let (label, count) = line.rsplit_once(" — ")?;
            Some((label.to_owned(), count.parse().ok()?))
        })
        .collect()
}

fn rows_after_group<'a>(text: &'a str, label: &str) -> Vec<&'a str> {
    let marker = format!("  {label} — ");
    let mut lines = text.lines().skip_while(|line| !line.starts_with(&marker));
    let _ = lines.next();
    lines
        .take_while(|line| line.starts_with("    "))
        .map(|line| line.split_whitespace().next().unwrap_or(""))
        .collect()
}

fn count(count: usize, noun: &str) -> String {
    if count == 1 {
        format!("{count} {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

/// A loopback gateway with a fake upstream and a few models that exercise
/// candidates and exclusions at the same time.
struct Gateway {
    root: String,
    config: PathBuf,
    state: AppState,
    store: PathBuf,
    client: reqwest::Client,
    handle: JoinHandle<()>,
}

impl Gateway {
    async fn start(tag: &str) -> Self {
        let upstream = models_router(vec![
            fake_model("gpt-4.1", 128_000, Some((0.0, 0.0)), true, true),
            fake_model("gemma-7b", 128_000, Some((0.0, 0.0)), true, true),
            fake_model("costly", 128_000, Some((0.06, 0.24)), true, true),
            fake_model("unpriced", 128_000, None, true, true),
            fake_model("no-tools", 128_000, Some((0.0, 0.0)), false, true),
            fake_model("tiny", 8_000, Some((0.0, 0.0)), true, true),
            fake_model("audio-only", 128_000, Some((0.0, 0.0)), false, false),
        ]);
        let (upstream_base, _upstream) = spawn(upstream).await;
        let dead = common::dead_base_url().await;

        let config = format!(
            r#"
[router]
default_mode = "free"

[providers.acme]
base_url = "{upstream_base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}

[providers.dead]
base_url = "{dead}"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
        );
        let store = unique_store_path(tag);
        let options = BootstrapOptions {
            clock: Arc::new(SystemClock),
            store_path: Some(store.clone()),
            models_dev: None,
            fetch_models_dev: false,
            admission: AdmissionMode::Off,
            notifier: None,
        };
        let (base, handle, state) = start_proxy_with(&config, options).await;
        let root = base.trim_end_matches("/v1").to_owned();
        let port: u16 = root
            .rsplit(':')
            .next()
            .expect("port")
            .parse()
            .expect("numeric port");
        let cli_config = write_config(
            &format!("[server]\nbind = \"127.0.0.1\"\nport = {port}\nauth = \"bearer\"\n"),
            tag,
        );
        Self {
            root,
            config: cli_config,
            state,
            store,
            client: reqwest::Client::new(),
            handle,
        }
    }

    async fn route(&self, model: &str) -> Value {
        self.client
            .get(format!("{}/_system/route?model={model}", self.root))
            .bearer_auth(KEY)
            .send()
            .await
            .expect("route response")
            .error_for_status()
            .expect("route status")
            .json()
            .await
            .expect("route json")
    }

    /// Everything a dry run must leave alone: persisted quota, spend, breaker
    /// outcomes and request rows; live quota, spend and breakers; the decision
    /// log and the sticky cache.
    fn snapshot(&self) -> String {
        self.state.runtime.flush();
        let database =
            lanemux::store::Database::open_readonly(&self.store).expect("read the store");
        let stats = database.stats().expect("store stats");
        let quota = database.load_quota().expect("quota rows");
        let spend = database.load_spend().expect("spend rows");
        let outcomes = database
            .load_outcomes(self.state.runtime.now_ms())
            .expect("outcome rows");
        let requests = database.recent_requests(1_000).expect("request rows");
        format!(
            "{stats:?}|{quota:?}|{spend:?}|{outcomes:?}|{requests:?}|{:?}|{:?}|{:?}|{}|{}",
            self.state.runtime.quota_snapshot(),
            self.state.runtime.spend_snapshot(),
            self.state.runtime.breaker_views(),
            self.state.router.decisions(256).len(),
            self.state.router.sticky_count(),
        )
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn fake_model(
    id: &str,
    context: u64,
    pricing: Option<(f64, f64)>,
    tools: bool,
    text_output: bool,
) -> Value {
    let mut model = json!({
        "id": id,
        "context_length": context,
        "supported_parameters": if tools {
            json!(["tools", "response_format"])
        } else {
            json!([])
        }
    });
    if let Some((input, output)) = pricing {
        model["pricing"] = json!({
            "prompt": (input / MTOK).to_string(),
            "completion": (output / MTOK).to_string(),
        });
    }
    if !text_output {
        model["architecture"] = json!({"output_modalities": ["audio"]});
    }
    model
}

fn write_config(contents: &str, tag: &str) -> PathBuf {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("test-tmp");
    std::fs::create_dir_all(&directory).expect("create test tmp dir");
    let path = directory.join(format!("m19-{tag}-{}.toml", std::process::id()));
    std::fs::write(&path, contents).expect("write test config");
    path
}

async fn run_cli(
    config: &Path,
    args: &[&str],
    adjust: impl FnOnce(&mut Command) + Send + 'static,
) -> Output {
    let config = config.to_path_buf();
    let args = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
    tokio::task::spawn_blocking(move || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_lanemux"));
        command.arg("models");
        command.args(&args);
        command.arg("--config").arg(&config);
        command
            .env("LANEMUX_KEY", KEY)
            .env("LANEMUX_MODELS_DEV", "off")
            .env("LANEMUX_ADMISSION", "off");
        adjust(&mut command);
        command.output().expect("run lanemux models")
    })
    .await
    .expect("join lanemux models")
}

/// Class suffixes are honoured by the same resolution a request uses.
#[test]
fn class_ids_are_honoured() {
    let catalog = catalog();
    let router = router();
    let live = OpenState;

    let plain = router.route_preview("free", &catalog, &live).expect("free");
    let smart = router
        .route_preview("free-smart", &catalog, &live)
        .expect("free-smart");
    assert_eq!(plain.mode, smart.mode);
    assert_eq!(smart.class, Class::Smart);
    assert_eq!(smart.model, "free-smart");
}

/// A high-scoring metered model plus a lower-scoring unmetered one: the exact
/// shape that used to make the preview say Copilot while `free` chose
/// OpenRouter.
fn metered_catalog(include_unmetered: bool) -> Catalog {
    let free = Some(price(0.0, 0.0));
    let mut metered = endpoint(
        "copilot",
        upstream_model("gpt-4.1", 128_000, free, true, true),
    );
    metered.metered = true;
    let mut endpoints = vec![metered];
    if include_unmetered {
        let mut unmetered = endpoint(
            "openrouter",
            upstream_model("gemma-7b", 128_000, free, true, true),
        );
        unmetered.provider_index = 1;
        endpoints.push(unmetered);
    }
    Catalog {
        endpoints,
        providers: vec![
            provider("copilot", true, 1),
            provider("openrouter", true, usize::from(include_unmetered)),
        ],
    }
}

fn live_decision(router: &Router, mode: &str, catalog: &Catalog) -> (String, String, f64) {
    let request = router
        .request(mode, None, &json!({}))
        .expect("route request");
    let decision = router
        .choose_with(&request, catalog, &OpenState)
        .expect("routing decision");
    (decision.provider_id, decision.model_id, decision.score)
}

/// Free mode excludes metered/quota-limited candidates entirely. With an
/// unmetered option available, the preview and the live choice agree on it and
/// the metered decoy is not a candidate.
#[test]
fn free_preview_excludes_metered_decoy_and_matches_live_choice() {
    let catalog = metered_catalog(true);
    let router = router();
    let preview = router
        .route_preview("free", &catalog, &OpenState)
        .expect("free preview");

    let top = &preview.candidates[0];
    let (provider, model, decision_score) = live_decision(&router, "free", &catalog);
    assert_eq!(
        (top.provider.as_str(), top.model.as_str()),
        (provider.as_str(), model.as_str())
    );
    assert_eq!(top.provider, "openrouter");
    assert_eq!(top.model, "gemma-7b");
    assert!((top.effective_score - decision_score).abs() < 1e-12);
    assert!(
        !preview
            .candidates
            .iter()
            .any(|candidate| candidate.provider == "copilot"),
        "metered/quota-limited provider must be excluded from free candidates: {:?}",
        preview
            .candidates
            .iter()
            .map(|c| (&c.provider, &c.model))
            .collect::<Vec<_>>()
    );
    assert!(
        preview
            .excluded
            .iter()
            .any(|e| e.provider == "copilot" && e.reason.contains("metered/quota-limited")),
        "metered provider should be reported as excluded: {:?}",
        preview.excluded
    );
}

/// With no unmetered candidate eligible, free mode has no candidates (metered
/// is excluded, not used as fallback).
#[test]
fn free_preview_excludes_metered_when_nothing_else_serves() {
    let catalog = metered_catalog(false);
    let router = router();
    let preview = router
        .route_preview("free", &catalog, &OpenState)
        .expect("free preview");

    assert!(
        preview.candidates.is_empty(),
        "metered must not be a free candidate: {:?}",
        preview.candidates
    );
    assert!(
        preview
            .excluded
            .iter()
            .any(|e| e.provider == "copilot" && e.reason.contains("metered/quota-limited")),
        "metered provider should be reported as excluded: {:?}",
        preview.excluded
    );
    let request = router
        .request("free", None, &json!({}))
        .expect("route request");
    match router.choose_with(&request, &catalog, &OpenState) {
        Err(lanemux::router::RouteError::NoEligible { mode, .. }) => assert_eq!(mode, "free"),
        other => panic!("expected NoEligible, got {other:?}"),
    }
}

/// M19c: `low` and `best` never demote a metered model, so the high-scoring
/// metered endpoint is rank 1 and the live choice, and the raw score order is
/// globally descending.
#[test]
fn low_and_best_do_not_demote_metered_models() {
    let catalog = metered_catalog(true);
    let router = router();

    for mode in ["low", "best"] {
        let preview = router
            .route_preview(mode, &catalog, &OpenState)
            .expect("preview");
        let top = &preview.candidates[0];
        let (provider, model, decision_score) = live_decision(&router, mode, &catalog);
        assert_eq!(
            (top.provider.as_str(), top.model.as_str()),
            (provider.as_str(), model.as_str())
        );
        assert_eq!(top.provider, "copilot", "{mode}");
        assert!((top.effective_score - top.score).abs() < 1e-12, "{mode}");
        assert!(
            (top.effective_score - decision_score).abs() < 1e-12,
            "{mode}"
        );
        assert!(top.why.contains(&"metered".to_owned()), "{mode}: {top:?}");
        assert!(
            !top.why.contains(&"deprioritised".to_owned()),
            "{mode}: {top:?}"
        );
        assert!(
            !top.why.contains(&"metered-fallback".to_owned()),
            "{mode}: {top:?}"
        );

        let scores = preview
            .candidates
            .iter()
            .map(|candidate| candidate.score)
            .collect::<Vec<_>>();
        let mut descending = scores.clone();
        descending.sort_by(|left, right| right.total_cmp(left));
        assert_eq!(scores, descending, "{mode}: not score-descending");
        for candidate in &preview.candidates {
            assert!(
                (candidate.effective_score - candidate.score).abs() < 1e-12,
                "{mode}: nothing is demoted, so SCORE must equal the raw score"
            );
        }
    }
}

/// M19c end to end: the HTTP endpoint's rank 1 and the live `x-lanemux-decision`
/// header name the same endpoint for the same state.
#[tokio::test]
async fn route_endpoint_rank_one_matches_the_live_free_choice() {
    const OK_BODY: &[u8] = br#"{"id":"chatcmpl-m19c","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1}}"#;
    async fn ok_chat() -> Response {
        common::json_response(Bytes::from_static(OK_BODY))
    }

    let metered_upstream = models_router(vec![fake_model(
        "gpt-4.1",
        128_000,
        Some((0.0, 0.0)),
        true,
        true,
    )])
    .route("/v1/chat/completions", post(ok_chat));
    let (metered_base, _metered) = spawn(metered_upstream).await;
    let open_upstream = models_router(vec![fake_model(
        "gemma-7b",
        128_000,
        Some((0.0, 0.0)),
        true,
        true,
    )])
    .route("/v1/chat/completions", post(ok_chat));
    let (open_base, _open) = spawn(open_upstream).await;

    let config = format!(
        r#"
[router]
default_mode = "free"

[providers.copilot]
base_url = "{metered_base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
metered = true

[providers.openrouter]
base_url = "{open_base}/v1"
auth = {{ type = "none" }}
free = {{ kind = "all" }}
"#
    );
    let options = BootstrapOptions {
        clock: Arc::new(SystemClock),
        store_path: Some(unique_store_path("m19c-route-live")),
        models_dev: None,
        fetch_models_dev: false,
        admission: AdmissionMode::Off,
        notifier: None,
    };
    let (base, handle, _state) = start_proxy_with(&config, options).await;
    let root = base.trim_end_matches("/v1");
    let client = reqwest::Client::new();

    let route: Value = client
        .get(format!("{root}/_system/route?model=free"))
        .bearer_auth(KEY)
        .send()
        .await
        .expect("route response")
        .json()
        .await
        .expect("route json");
    let top = &route["candidates"][0];
    assert_eq!(top["provider"], "openrouter");
    assert_eq!(top["model"], "gemma-7b");
    assert!(
        !route["candidates"]
            .as_array()
            .expect("candidates")
            .iter()
            .any(|candidate| candidate["provider"] == "copilot"),
        "metered/quota-limited provider must be excluded from free candidates: {route}"
    );
    assert!(
        route["excluded"]
            .as_array()
            .expect("excluded")
            .iter()
            .any(|e| e["provider"] == "copilot"
                && e["reason"]
                    .as_str()
                    .unwrap_or("")
                    .contains("metered/quota-limited")),
        "metered provider should appear in excluded: {route}"
    );

    let response = client
        .post(format!("{base}/chat/completions"))
        .bearer_auth(KEY)
        .json(&json!({
            "model": "free",
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 4,
            "stream": false
        }))
        .send()
        .await
        .expect("chat response");
    let decision = response
        .headers()
        .get("x-lanemux-decision")
        .expect("decision header")
        .to_str()
        .expect("decision text");
    assert!(decision.starts_with("openrouter/gemma-7b "), "{decision}");

    handle.abort();
}

/// M19c/M19d: in `free` the effective order is (unmetered before metered,
/// then descending score), and the printed `effective_score` is globally
/// non-increasing with that order.
#[test]
fn free_rank_order_is_descending_under_the_effective_order() {
    let catalog = metered_catalog(true);
    let preview = router()
        .route_preview("free", &catalog, &OpenState)
        .expect("free preview");

    for pair in preview.candidates.windows(2) {
        let left_demoted = pair[0].terms.demoted;
        let right_demoted = pair[1].terms.demoted;
        assert!(
            !left_demoted || right_demoted,
            "an unmetered row must not follow a metered one"
        );
        assert!(
            pair[0].effective_score >= pair[1].effective_score,
            "printed SCORE ascends: {:?} then {:?}",
            pair[0].effective_score,
            pair[1].effective_score
        );
        if left_demoted == right_demoted {
            assert!(
                pair[0].score >= pair[1].score,
                "raw score must descend within a metered partition"
            );
        }
        if !left_demoted {
            assert!((pair[0].effective_score - pair[0].score).abs() < 1e-12);
        }
    }
    let last = preview.candidates.last().expect("candidate");
    assert!(
        (last.effective_score - last.score).abs() < 1e-12 || last.terms.demoted,
        "only a metered row may print a different score"
    );
}
