# Providers

A provider is configuration. Presets are that configuration, pre-filled. Nothing above this layer knows a vendor's name, which is what makes "works with your setup" true instead of a slogan.

## The three declarative axes

### Transport

OpenAI-compatible HTTP only: `POST {base_url}/chat/completions` and `GET {base_url}/models`. That single protocol is spoken by every hosted and local option worth having, so the router stays vendor-neutral by construction.

### Auth

```toml
auth = { type = "none" }
auth = { type = "bearer", key = "keychain:lanemux/openrouter" }
auth = { type = "bearer", key = "env:GROQ_API_KEY" }
auth = { type = "header", headers = { "X-Api-Key" = "keychain:lanemux/acme" } }
auth = { type = "github_copilot", token = "gh:cli" }
```

`key` must be a reference — `keychain:`, `env:`, or `gh:` (read `gh auth token` at startup). A literal secret in the config is rejected with an error that tells the user to run `lanemux providers add`, because a config file ends up in dotfiles repos.

`github_copilot` is the only strategy with real logic: exchange the GitHub token for a short-lived Copilot token, refresh it in the background, attach the required identity headers.

### Free rule

Every provider defines "free" differently, so it is data:

| `kind` | Meaning |
| --- | --- |
| `pricing_zero` | `/models` reports `pricing.prompt == 0 && pricing.completion == 0` (OpenRouter, and anything that adopts its shape) |
| `id_suffix` | free models carry a suffix, e.g. `value = ":free"` |
| `allow` | explicit list of model IDs |
| `all` | everything is free (local runtimes) |
| `none` | never free — the provider is excluded unless `--allow-paid` |

`pricing_zero` is the most robust because it survives renaming, and it is why the catalog is re-synced rather than cached forever: a model that moves from `$0` to `$0.20/M` is evicted on the next sync with no human involved.

### Metered allowance

A provider may cost nothing per token and still be finite. Copilot has a
monthly allowance; OpenCode Zen/Go pools are also quota-limited in practice.
Spending those pools under a mode named `free` would be a lie, so the shape is
declared as data:

```toml
[providers.copilot]
preset = "copilot"
metered = true        # zero price per token, but a finite allowance/quota
```

`metered` defaults to the preset value. The `copilot`, `opencode` (Zen, non-go)
and `opencode-go` presets set it. In the built-in `free` mode, metered
providers are excluded by default (the exclusion reason names the provider/model
and points at `router.free_metered_allow`). `low`, `best` and custom modes are
unaffected: there, a zero-price model with a finite allowance is scored
normally.

Specific models can be opted into `free` mode when confirmed quota-free:

```toml
[router]
# Omitted = built-in defaults. Explicit [] = allow none.
free_metered_allow = ["opencode-go/beam-contributor", "opencode-go/iceman-contributor-free"]
```

The allowlist matches `provider/model` ids or glob patterns with a trailing
`*`. When omitted, the default is the owner-confirmed quota-free opencode-go
contributor models (`beam-contributor`, `iceman-contributor-free`; `monthly_usage: null`
in the Go catalog). They are contributor/training models (terms/region/training
caveats apply). OpenCode Zen (`opencode`) stays metered-by-default with no
default allowlist entry. Set `free_metered_allow = []` to disable defaults. An
allowlisted selection is marked `metered-allowlisted` in decision terms/warnings.

Preset fields added after a block was written are reconciled, not ignored. A
block that states fields (as generated blocks do, even though they carry no
`preset` line) gains the fields it does not state; the provider id identifies
the preset. Explicit values always win: `metered = false` stays false. The
running process inherits the addition immediately and logs it:

```
provider copilot: added metered = true (preset)
```

`init` prints the same line and writes the assignment into the existing block
in place, preserving comments and order and saving `lanemux.toml.bak` first.
A block that only says `preset = "..."` delegates every field, so it already
inherits anything the preset gains and needs no patch.

## Presets

| Preset | Base URL | Auth | Free rule | Notes |
| --- | --- | --- | --- | --- |
| `openrouter` | `https://openrouter.ai/api/v1` | bearer | `pricing_zero` | widest free pool; `/models` is public so sync costs nothing |
| `opencode` | `https://opencode.ai/zen/v1` | `x-api-key` header | `pricing_zero` | Zen rejects bearer auth; `/models` cost is nested per-Mtok; promotions rotate out without notice; metered/quota-limited for `free` mode by default (allowlist to opt in) |
| `opencode-go` | `https://opencode.ai/zen/v1` | `x-api-key` header | `pricing_zero` | same endpoint/header as `opencode`; plan quota is finite (metered for `free` mode by default; allowlist to opt in confirmed quota-free models) |
| `copilot` | account host from `/copilot_internal/user` (this account: `https://api.individual.githubcopilot.com`) | `github_copilot` | `all` | monthly allowance (metered), not a rate limit; token refresh 5 min before expiry; direct fallback opt-in |
| `apple` | `http://127.0.0.1:8790/v1` | none | `all` | on-device, 3800-token context, no tools/vision, last resort |
| `groq` | `https://api.groq.com/openai/v1` | bearer | `pricing_zero` | very fast; free tier is per-model |
| `cerebras` | `https://api.cerebras.ai/v1` | bearer | `pricing_zero` | fast |
| `together` | `https://api.together.xyz/v1` | bearer | `allow` | free list is explicit |
| `mistral` | `https://api.mistral.ai/v1` | bearer | `allow` | |
| `deepseek` | `https://api.deepseek.com/v1` | bearer | `allow` | |
| `gemini` | generativelanguage OpenAI-compatible path | bearer | `pricing_zero` | |
| `ollama` | `http://127.0.0.1:11434/v1` | none | `all` | auto-detected |
| `lmstudio` | `http://127.0.0.1:1234/v1` | none | `all` | auto-detected |
| `vllm` | `http://127.0.0.1:8000/v1` | none | `all` | auto-detected |
| `llamacpp` | `http://127.0.0.1:8080/v1` | none | `all` | auto-detected |

Exact URLs, header sets and subtle quirks are verified in milestone M0 and recorded in the preset file next to the value. Anything not listed is still supported:

```toml
[providers.myllm]
base_url = "http://localhost:8081/v1"
auth = { type = "none" }
free = { kind = "all" }
```

## Per-provider notes

### OpenRouter

Free detection should trust `pricing`, not the `:free` name — they normally agree, and when they do not, price wins. `supported_parameters` is a useful hint (`tools`, `structured_outputs`) but admission still verifies. Two limits apply at once (per-minute and per-day), so the ledger needs both windows. Highest churn of any provider: this is the one that most justifies frequent sync.

### Field notes from a live catalog (2026-12-07)

Pulled from OpenRouter's public `/models`, which needs no key — this is the shape `list_models()` has to handle:

| Measure | Value |
| --- | --- |
| models listed | 464 |
| `pricing.prompt == 0 && pricing.completion == 0` | 15 |
| …that output only text | 13 |
| …with `tools` in `supported_parameters` | 13 |
| …with ≥ 64k context | 15 |

Three things this settled:

- **The free pool is thin.** 15 of 464 models, on the provider with the widest free selection. One provider is not a pool; cross-provider failover is the product, not a nicety.
- **Price is not enough.** Two of the 15 are text-to-audio generators. Eligibility must check `output_modalities`.
- **`pricing_zero` beats name matching.** One free ID is `~recursive/flint-latest:free`, a variant alias that an `id_suffix` rule would have to special-case. Price is the honest signal, which is why it is the default.

Also worth knowing: `openrouter/free` is itself a router over OpenRouter's free models. It is a legitimate last remote candidate — but it hides which model answered, so it scores low on affinity and never qualifies for `auto-long` or `auto-vision`.

### OpenCode / OpenCode Go

Free models are promotional, not a tier. A `402` means "this model is no longer free", which is an eviction signal — mark it paid, refresh the catalog, never retry. No published quota, so conservative seeds and `429` learning.

### GitHub Copilot

The awkward one, and the most valuable, because free-tier Copilot includes strong models.

- The credential reference is always `gh:cli` (`gh auth token`). The token is never copied to disk.
- The normal path exchanges the GitHub token at
  `https://api.github.com/copilot_internal/v2/token` for a short-lived
  Copilot token, cached in memory only. The client refreshes five minutes
  before `expires_at`, on a background task, and once reactively on a `401`
  before any response bytes reach the client.
- The exchange endpoint is not available to every GitHub OAuth app. On
  individual plans it answers `404` for the GitHub CLI client while
  `/copilot_internal/user` stays healthy. The direct-credential path is
  **off by default**; see the next subsection.
- `/models` is entitlement-scoped. The catalog keeps only models whose
  `policy.state` is not `disabled`, whose capability type is `chat`, and which
  support `/chat/completions`. Disabled premium entries never reach the router.
- Free tier is a monthly *allowance*, not a rate limit. `/user` reports
  `quota_snapshots.chat` (`quota_remaining`, `entitlement`,
  `quota_reset_date`); the monthly window and breaker stay open until that
  reset, so the router stops trying instead of rediscovering exhaustion every
  request.
- `401` after a successful refresh and `403` are credential/entitlement
  problems: ten-minute cooldown, no retry storm. `429` still honours
  `Retry-After`.
- **Licensing:** Copilot Free is for individual interactive use in a supported client. Serving other apps from it is the user's judgement call; the project keeps one account, surfaces the allowance, and never retries into a `403`.

#### Verified wire format (2026-12-07)

The live `/models` call answered at both `https://api.githubcopilot.com/models`
and `https://api.individual.githubcopilot.com/models`. For this account
(`free_limited_copilot`, `copilot_plan = individual`) the account host is
`https://api.individual.githubcopilot.com`.

Identity headers, measured by varying one header at a time against `/models`
with `Authorization: Bearer <gh auth token>`:

| Header | Value | Effect |
| --- | --- | --- |
| `Authorization` | `Bearer <github oauth token>` | required; 39 models with nothing else |
| `Copilot-Integration-Id` | `vscode-chat` | widens the catalog to 49 models |
| `X-GitHub-Api-Version` | `2025-04-01` | adds the newest entry |
| `Editor-Version` | `vscode/1.104.1` | accepted; no catalog change |
| `Editor-Plugin-Version` | `copilot-chat/0.48.1` | accepted; no catalog change |
| `User-Agent` | `GitHubCopilotChat/0.48.1` | accepted; no catalog change |

The full set is sent so the API attributes the client correctly. With every
header present the response listed 50 models; the entitlement/chat filter
kept 22. The exchange itself returned `404` for the GitHub CLI OAuth client
on this account, which is why the direct-credential fallback exists.

The token response carries `token`, `expires_at`, `refresh_in`, `sku`,
`chat_enabled` and `endpoints.api`; `expires_at` is Unix seconds. `/user`
supplies `chat_enabled`, `access_type_sku`, `copilot_plan`, the account API
host and the chat quota.

#### Direct-credential fallback is opt-in

```toml
[providers.copilot]
preset = "copilot"
direct_token_fallback = false   # default
```

By default, an account whose exchange returns `404` gets a clean unavailable
provider. `init` and `doctor` report:

```
the Copilot token exchange is not available for this GitHub client; see docs/PROVIDERS.md#github-copilot
```

No request reaches the Copilot API host, so no identity is assumed.

Setting `direct_token_fallback = true` allows the GitHub OAuth token itself to
be sent as the Copilot API bearer. That is **not** "use my own account": the
request carries the VS Code Copilot client identity measured above
(`Copilot-Integration-Id: vscode-chat`, `Editor-Version: vscode/1.104.1`,
`Editor-Plugin-Version: copilot-chat/0.48.1`,
`User-Agent: GitHubCopilotChat/0.48.1`). It is a terms-of-service judgement
the user makes knowingly, so it is never selected implicitly and cannot be
enabled from an environment variable. When enabled, startup logs a one-time
warning naming that header set, and `doctor` labels the provider
`direct credential (client identity assumed: vscode-chat)`.

Do not enable it for a shared or production gateway unless you have made that
call for the account.

#### Enabling it, and what a rejection looks like

`lanemux init --copilot-direct` writes the line once and prints the identity
header set it assumes. The flag is the only way to enable it; re-running
`init` without it never turns a `false` into `true`, and `lanemux doctor`
prints `direct_token_fallback = true|false` so a forgotten flag is visible.

A final `401`, `402` or `403` from the Copilot path is a credential event, not
just an endpoint failure. It produces:

- one WARN with the stable text `provider credential rejected`;
- one macOS notification: `GitHub Copilot rejected the credential (HTTP 401). Run lanemux doctor for details.`;
- a persisted `last rejection` line in `doctor` with the time, the
  status and the provider's own message text;
- `last_rejection` in `GET /_system/health` with the same `provider`, `at`,
  `status` and `message`.

The signal is emitted once per rejection episode, not per retry. A successful
request re-arms it, so a later rejection notifies again. The message is the
provider's body text, redacted and truncated; the GitHub token is never part of
the WARN, the notification, `doctor` or health output.

Turn off only the desktop notification with:

```toml
[notify]
provider_rejected = false
```

The WARN, the persisted rejection and the `doctor`/health lines remain.

### Apple Intelligence

The provider layer is HTTP-only, so on-device inference is a separate Swift
executable (`apple/`, target `lanemux-apple`) that wraps `FoundationModels` and
speaks OpenAI over loopback:

```
lanemux-apple  →  http://127.0.0.1:8790/v1   (no auth, loopback only)
```

`lanemux` never spawns or supervises the bridge. `init` installs it as its own
LaunchAgent (`dev.lanemux.apple`) with `KeepAlive`; if it is not running the
provider is simply unavailable and the ladder skips to `503`. Linux archives
do not contain the helper, so Apple stays unavailable there. `lanemux
providers add apple` writes the credential-free provider block; it never asks
for or stores a key.

| Constraint | Value | Consequence |
| --- | --- | --- |
| context | 3,800 advertised; guard at 3,500 estimated input tokens | only short tasks |
| vision | none | `unsupported_vision` before generation |
| tools | none | `unsupported_tools`; never `auto`, never mid-loop |
| structured output | none | `unsupported_response_format` |
| concurrency | one `LanguageModelSession` at a time | queued request over ~10 s gets `503` + `Retry-After` |
| availability | Apple Intelligence off, downloading, or unsupported device | `/v1/models` is empty, `/health` names the state |

`SystemLanguageModel.availability` drives `/health`. The bridge reports
`available`, or `unavailable` with `deviceNotEligible`,
`appleIntelligenceNotEnabled`, or `modelNotReady`. `/v1/chat/completions`
returns an OpenAI-shaped `503` while unavailable; it never pretends.

The bridge answers non-streaming JSON and a one-chunk SSE response. It is the
floor of the degradation ladder, and it is a real floor: a short daily-task
prompt still works on the 28th of the month when every account is exhausted.

### Local runtimes

Free by definition, zero latency overhead, no quota. Their value is that they make the product usable offline and make the "agnostic" claim honest. They are auto-detected on the standard ports during `init`; if none is running, nothing is lost.

## M0 verification checklist

Run these against real APIs before writing the preset file. Every answer goes into a comment next to the preset value.

- [ ] **OpenRouter** — `/models` unauthenticated; free rule holds on 3 known-free models; capture a real `429` and its headers; confirm `tools` + `response_format` on a free model; measure TTFT over 10 requests to calibrate `hedge_after_ms`.
- [ ] **OpenCode / Go** — list models, identify the current free set, confirm the error code when a promo model becomes paid, confirm whether Go shares Zen's base URL and headers, identify window reset semantics.
- [x] **Copilot** — token exchange and the direct-credential fallback verified 2026-12-07; headers and the 50 → 22 entitlement filter are recorded above. The live exchange returned `404` for the `gh` OAuth client; `/user` and `/models` answered `200`, and the monthly quota is 200 chat requests resetting 2027-01-01.
- [ ] **Apple** — a 30-line Swift harness: availability, one completion, one stream, behaviour at 3.5k/4k/4.5k input tokens, and whether a tool-calling API exists in this SDK.
- [ ] **Groq / Cerebras / Together** — confirm the free rule and capture their `429` shape.
- [ ] **All** — record the exact error body for 401/402/404/429/5xx so `map_error()` has one table instead of fifteen.

## Provider trait

```rust
trait Provider: Send + Sync {
    fn id(&self) -> &str;
    async fn list_models(&self) -> Result<Vec<UpstreamModel>>;
    async fn chat(&self, req: ChatRequest) -> Result<ChatStream>;
    fn map_error(&self, status: StatusCode, body: &str) -> UpstreamError;
}

enum UpstreamError { RateLimit { retry_after: Option<Duration> }, Auth, Quota, NotFound, Server, Network }
```

Cancellation is drop-based: the response stream owns the `reqwest` response, so dropping it closes the upstream request. No separate cancellation token is needed (`reqwest` cancels on drop).

Six failure kinds, fifteen providers. That asymmetry is the whole point of the boundary.
