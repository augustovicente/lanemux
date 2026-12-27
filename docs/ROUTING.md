# Routing

## The question being answered

Not "which model is best" — that is unanswerable in general. The real question is:

> Given this request, this mode, and the state of every provider right now, what should serve it?

Four facts shape the design:

1. **"Best" is relative to a mode.** `free` wants the best that is free. `low` wants the cheapest that is still good enough. `best` wants the best, full stop. Same request, three different correct answers.
2. **Capability and health are different things.** Quality is a property of the *model family* (stable, curated, in git). Reliability, latency, quota and spend are properties of the *endpoint* (volatile, learned).
3. **Agent loops are stateful.** Switching models between steps of a tool loop breaks more than it fixes. Stickiness beats per-request optimality.
4. **Cost is a dimension, not a filter bolted on.** It enters eligibility (ceiling, budget) *and* the objective (ranking). Conflating the two produces either silent overspend or needless cheapness.

## 1. Mode resolution

```
model "low"            → mode=low,  class=auto
model "free-smart"     → mode=free, class=smart
model "free-raw"       → mode=free, class=auto, compression off
model "low-smart-raw"  → mode=low,  class=smart, compression off
model "auto"           → mode=<default>, class=auto
model "groq/llama-3.3" → pin: no mode, no routing, no compression
header X-Lanemux-Mode  → overrides the mode, keeps the class
header X-Lanemux-Compression → overrides the global compression policy
```

A mode is a policy:

```toml
[modes.low]
label            = "Low cost"
max_price        = { input = 0.50, output = 1.50 }   # USD per Mtok
max_request_cost = 0.02                              # worst case, USD
monthly_budget   = 10.0
min_quality      = 0.55
unknown_quality  = "allow"                           # allow | strict
objective        = "cost"                            # quality | cost | value
on_budget_end    = "degrade"                          # degrade | fail
```

`min_quality` is what separates "cheap" from "false economy". A $0.10/Mtok model that cannot emit a valid tool call costs more than a $0.30 one that can. It only applies to models with quality **evidence**. `unknown_quality = "allow"` (the default) admits a model with no evidence under a confidence penalty; `"strict"` restores the old behaviour and excludes it. A model is not unknown just because its family is unfamiliar: a reported parameter count is evidence, and a context window is a weak seed (still `unproven`, still excluded by `strict`).

### Metered providers

Zero price per token does not always mean unbounded. A provider can have a
finite allowance or a shared pool/quota that is exhausted by traffic even when
the per-token price is zero. A provider may declare that shape:

```toml
[providers.copilot]
preset = "copilot"
metered = true        # zero price per token, but a finite allowance/quota
```

`metered` defaults to the preset value. The `copilot`, `opencode` (Zen, non-go)
and `opencode-go` presets set it because their zero-price pools are
quota-limited in practice.

For the built-in `free` mode, metered providers are excluded by default so free
mode cannot consume monthly/weekly pool quota. The exclusion reason is explicit
(`metered/quota-limited provider excluded from free mode ... not in
router.free_metered_allow`). `low`, `best` and custom modes are unchanged and
treat metered models normally.

To admit specific models that are confirmed quota-free, use an allowlist:

```toml
[router]
# Provider/model ids or glob patterns.
# Omitted = built-in owner-confirmed defaults. Explicit [] = allow none.
free_metered_allow = ["opencode-go/beam-contributor", "opencode-go/iceman-contributor-free"]
```

Default (when omitted) is the owner-confirmed quota-free opencode-go contributor
models: `opencode-go/beam-contributor` and `opencode-go/iceman-contributor-free`
(`monthly_usage: null` in the Go catalog). These are contributor/training models
(terms/region/training caveats apply; check the Go catalog before relying on
them). OpenCode Zen (`opencode`) remains metered-by-default with no default
allowlist entry.

Patterns match `provider/model`: an exact id matches one model, and a trailing
`*` is a prefix glob (for example `opencode-go/*` allows every model from that
provider). An allowlisted model is admitted in `free` mode and the decision
marks it as `metered-allowlisted`. Set `free_metered_allow = []` to disable the
defaults.

`doctor` prints the allowance for metered providers:

```
copilot: metered (51/200 this month)
```

### Compression

Compression is one global setting that applies to every mode — `free`, `low`, `best` and any custom mode. No mode opts in or out, and `caveman` is no longer a mode:

```toml
[compression]
enabled = true            # default true
mode = "caveman"          # none | caveman | terse | caveman+terse
min_saving = 0.15
compress_system = false
```

`mode = "caveman"` rewrites prose in the request. `terse` appends a brevity directive to the system prompt instead. `caveman+terse` does both. `none` sends every prompt unchanged while leaving the master switch on.

`[compression] enabled = false` is the master kill switch. It is checked before the policy, and when it is off every mode stops compressing and a request that would have compressed says `compression=off`. `lanemux serve --no-compression` is the same switch for one run. There is no environment variable, so an inherited shell cannot silently change it.

A stale `[modes.*] compression = "..."` field is ignored with one WARN that says it moved to `[compression]`; the config still loads. The removed `caveman` and `caveman-*` ids return a `400` naming the valid modes, and a stale `default_mode = "caveman"` loads with one WARN and serves as `free` rather than leaving a dead gateway.

The caveman rewrite is deterministic, in-process and free: no model call, no network, no tokens spent to save tokens. It applies to prose in `user` and `assistant` content only.

**Rules.** Drop articles, pleonastic "that", redundant politeness ("please", "could you", "I would like you to"), collapse whitespace and imperative-ise requests. Sentence boundaries are never merged or reordered.

**Never touched.** `system` / `developer` messages (`compress_system = false` by default; turning it on logs a warning), fenced code blocks, inline code, JSON-shaped content, tool definitions, `tool_calls` arguments, tool results, URLs, file paths, emails, identifiers (`snake_case`, `camelCase`, `kebab-case`), numbers, dates, versions, and quoted literals. A request that is mostly code therefore compresses to almost nothing and is sent unchanged — correct behaviour, not a bug.

**Meaning guards.** Negations and modality (`not`, `no`, `never`, `don't`, `can't`, `must`, `only`, `except`, `unless`, `before`, `after`, `at least`, `at most`) are preserved. A compressor that drops "not" inverts an instruction, the worst possible failure for an agent, so those words are not rewrite candidates.

**Guardrails.**

| Guardrail | Value |
| --- | --- |
| `min_saving` | 0.15 — a rewrite saving less is discarded and the original is sent |
| never longer | a caveman rewrite is never sent if it is longer than the input |
| order | after requirement detection, before the cost estimate |
| visibility | `X-Lanemux-Compression: caveman before=1240 after=780 saved=37%` |
| ledger | the same before/after/saved numbers in the request log |

Compression runs once, before the estimate, so admission, the ledger and the decision all see the compressed prompt.

`terse` does not rewrite anything: it appends exactly one directive to the effective system prompt (default wording in `[compression]`, overridable), leaves every other message alone and is idempotent. It is logged as `compression=terse`.

**Apple ladder synergy.** The on-device bridge is capped at ~3.8k tokens. The global pass runs before routing, so an over-cap request that still fits after the rewrite is served on-device with `degraded=on-device,compressed` and the same before/after numbers. The ladder reuses that compressed prompt; it never compresses a second time, and an already-compressed prompt that still does not fit returns the usual `503` rather than being rewritten again. With the master switch off there is no compression here either.

### Per-request compression choice

The global block is the default. A request may override it with the same header family as `X-Lanemux-Mode`:

```
X-Lanemux-Compression: inherit | off | caveman | terse | caveman+terse
```

`inherit` and an absent header use `[compression]`. `off` sends the raw prompt even when compression is globally on. An explicit policy replaces the global `mode` for that request only. Anything else, including a repeated header or a comma-joined pair of values, is a `400` that lists the valid values; there is no silent fallback.

Precedence is header, then model id, then global. The decision header always names the winner:

```
compression=caveman source=header before=1240 after=780 saved=37%
compression=off source=header before=1240 after=1240 saved=0%
compression=off source=model-id before=1240 after=1240 saved=0%
compression=caveman source=global before=1240 after=780 saved=37%
```

`X-Lanemux-Compression` is still emitted only when compression ran (or was explicitly switched off). The decision header is the place to look when the result is surprising.

**`-raw` model ids.** OpenCode V2.4.5 ignores provider-level `headers`, `settings.apiKey` and `auth.json` for a custom `openai-compatible` provider, so the header is not reachable from it. Every public mode id therefore has a `-raw` twin: `free-raw`, `low-raw`, `best-raw`, and the same for classes (`low-smart-raw`). The client block `init` writes lists the seven mode-level ids (`auto`, `free`, `free-raw`, `low`, `low-raw`, `best`, `best-raw`) so they appear in `/model`; class variants remain addressable by id without cluttering the picker. These are an override, not a mode: the same routing policy, no separate config, no separate spend line. The default ids stay compressed. `-raw` is only a public-id suffix; a configured mode literally named `client-raw` still wins.

**Prior art and the caveat.** The mechanic follows [`wilpel/caveman-compression`](https://github.com/wilpel/caveman-compression) — remove predictable grammar while preserving the unpredictable, factual content. The warning comes from [`danielle34/cavewoman`](https://github.com/danielle34/cavewoman) (EMNLP 2026), which measured 9 models, 5 benchmarks and 10 languages and concluded "compress the output, not the prompt": input compression saves tokens but can change reasoning and accuracy. This implementation therefore keeps both levers, keeps a quality floor and a never-longer guardrail, and says what it did in the header. The owner can choose with the evidence rather than on vibes.

### Class bias

A class suffix is a bias, not a filter. It adds capabilities and shifts the weights on top of them:

| Class | Bias |
| --- | --- |
| `fast` | penalise reasoning families (they spend the budget thinking); weight latency harder, quality softer |
| `smart` | weight quality harder; latency matters less |
| `long` | requires the context; drop the latency term, since a big-context request is not latency-sensitive |
| `vision` | requires image input; otherwise unchanged |
| `auto` | unchanged |

The same candidates stay eligible: a `fast` request with only a reasoning model available still gets an answer, it just prefers a faster family when one exists. The header makes the class visible, e.g. `why=quality,class-fast,headroom`.


## 2. Eligibility (hard filter)

```rust
eligible = endpoints.filter(|e|
    e.up
    && e.output_modalities.contains(Text)
    && req.input_modalities ⊆ e.input_modalities
    && e.caps ⊇ req.required                       // tools, vision, json_schema
    && e.context >= req.est_tokens + req.max_tokens
    && e.price_known                               // no price, no ceiling
    && e.price <= mode.max_price                   // per-direction
    && worst_case_cost(e, req) <= mode.max_request_cost
    && mode.budget_remaining >= worst_case_cost(e, req)
)
```

Admission evidence adds one more rule: a model that is **unproven** (never probed, or the probe was inconclusive with a 429/402/5xx/network error) is still eligible, but carries a confidence penalty and always ranks below a proven model. Only a definitive failure removes a capability or the model.

Three of those lines are the whole cost story:

- **`price_known`.** A model with no price from the provider, models.dev, or config is excluded from any capped mode. You cannot promise a ceiling on an unknown number. It stays eligible in `best`.
- **`worst_case_cost`.** `est_in × price_in + max_tokens × price_out`. Ranking on the *expected* cost is fine, but admission must use the worst case, or one long completion blows the monthly budget.
- **`budget_remaining`.** Checked before dispatch, not after. The ledger is optimistic, so concurrent requests cannot all take the last cent.

Note the modality line — it is not theoretical. Two of the fifteen zero-priced models on OpenRouter are text-to-audio generators. Price alone would route a chat completion into one.

## 3. Objectives

Eligibility leaves a set. The mode decides how to rank it:

```
health    = 0.40·reliability + 0.30·latency + 0.30·headroom          (0..1)
cost_score = 1 − min(1, expected_cost / mode.max_request_cost)      (0..1)

quality : score = 0.55·quality    + 0.35·health + 0.10·affinity
cost    : score = 0.55·(cost_score·(0.85 + 0.15·quality)) + 0.35·health + 0.10·affinity
value   : score = 0.55·√(quality·cost_score) + 0.35·health + 0.10·affinity

score *= confidence · reasoning_penalty · scarcity_factor · numeric_factor · role_factor
```

`cost_score` alone is ~1 for every free or cheap model, which made five different
`gpt*` models score identically. The small `(0.85 + 0.15·quality)` tiebreak keeps
price the primary signal while letting a same-priced stronger variant win.

Class suffixes shift those weights (see § Class bias) without changing the objective names.

- `free` mode has `max_request_cost = 0`, so every candidate scores `cost_score = 1` and the objective is a monotone function of `quality` — "best free model", expressed with the same cost path rather than a separate one.
- `cost` never trades below the floor: candidates under `min_quality` were already removed by eligibility. Among what remains, cheapest wins unless it is visibly unreliable or a same-priced variant is stronger.
- `value` is the interesting one: it prefers a $0.30 model at quality 0.85 over a $0.05 model at 0.56, which is usually what people mean by "low cost".

The three health terms are measured, never curated:

```
reliability = 1 − error rate over the breaker's last 20 outcomes
latency     = 1 / (1 + EWMA first-token ms / 1000)      // 1 s TTFT scores 0.5
headroom    = min remaining/limit across the provider's quota windows, or 1 when nothing is metered
scarcity    = remaining/limit of the tightest window × window weight
```

`scarcity` is separate from `headroom` because a 200/month pool and a 100/day
pool are not equally cheap to spend at the same remaining fraction. Window
weights are monthly `0.6`, daily `0.8`, minute `0.95`, unbounded `1.0`. Below
20% remaining the state term is quartered. The router then applies a quadratic
curve with a knee at `scarcity = 0.60` (the monthly full-pool term):

```
shortfall         = max(0, 0.60 − scarcity) / 0.60
scarcity_factor   = 1 − scarcity_weight · shortfall²
```

`scarcity_weight` defaults to `0.90`. The calibration that matters:

| Monthly pool remaining | state `scarcity` | factor | effect |
| --- | --- | --- | --- |
| 95% | 0.57 | 0.998 | quality still wins a close contest |
| 55% | 0.33 | 0.818 | loses to an unbounded pool of comparable quality |
| 30% | 0.18 | 0.559 | loses even to a model one quality band lower |
| exhausted | 0.00 | 0.100 | strongly discouraged, not forbidden |

A genuinely hard request (the numeric heuristic fired and a reasoning-capable
endpoint is eligible) keeps an escape hatch: its factor is floored at `0.98`,
and the decision says `why=scarcity-escape`. Set `[router] scarcity = "off"`
to ignore the term entirely.

Ties break on: cheaper, then more headroom, then fewer recent switches (last 5 minutes), then id. Scores within 1e-12 count as tied, so deterministic output is a debugging feature rather than a float accident.

### Quality table

Quality is a property of the model **family**, shipped with the code and overridable in `[quality]`:

| Family | Score | | Family | Score |
| --- | --- | --- | --- | --- |
| claude | 0.93 | | deepseek | 0.84 |
| gpt | 0.92 | | qwen | 0.80 |
| gemini | 0.91 | | llama | 0.78 |
| glm | 0.88 | | nemotron | 0.76 |
| kimi | 0.87 | | mistral | 0.75 |
| grok | 0.86 | | gemma | 0.72 |

An unknown family used to score `quality.default` (0.55) — exactly `low`'s floor — which made every uncatalogued OpenRouter and Zen free model ineligible. M12 keeps the number as a placeholder but changes what it means:

- **Unknown is not average.** `QualityScore::known` is false, the score is multiplied by `UNKNOWN_QUALITY_CONFIDENCE` (0.85), and the mode's `unknown_quality` policy decides eligibility. `allow` admits it; `strict` excludes it.
- **Metadata seeds a score.** When the id reports parameters (`550b`, `1.7b`, `8x7b`) the derived score is `0.40 + 0.15·log10(params)`, plus at most `0.05` for a large context. A 550B model and a 1.7B model no longer collapse onto 0.55. A context window alone is only a weak seed and stays `unproven`.
- **The curated table wins.** An explicit model or family entry is always used before a derived value.

Quality never moves with traffic; reliability, latency and headroom do. `mistral` also covers `mixtral`/`codestral`, and `gpt` covers the `o1`/`o3`/`o4` families.

Family alone cannot distinguish five `gpt*` variants, so three deterministic refinements apply on top:

- **Per-model overrides.** `[quality.models] "gpt-4o" = 0.92` ranks a variant explicitly. Exact ids win; a dated snapshot may inherit a prefix override.
- **Snapshot recency.** A `YYYY-MM-DD` or `YYYYMMDD` date in the id loses up to 15% of its base score with age (`0.04` per year against a fixed reference, so identical inputs never change overnight). An undated alias is newer than every dated snapshot.
- **Role tags.** `*-search*` is tagged `search`; reasoner ids are tagged `reasoning`. Search variants are discounted in general ranking and excluded for numeric requests when anything better is eligible.

## 3a. Numeric requests

`[router] numeric_heuristic = true` (default) fires on **arithmetic intent**,
not on digits being present. It triggers on cues such as `cheaper`, `cheapest`,
`ratio`, `versus`/`vs`, `divide`, `times more`, `how many times`, `cost per`,
`per 1,000`, `return on investment`/`ROI`, `percent`, or an explicit expression
(`12*100 = 1200`). A comparison of two quantities with units also triggers.
Bare quantities do not: `5.4 million records`, `8.9k tier 1` and `launched in
2019` are prose.

When it fires, the router prefers a model tagged `reasoning` or in the top
quality band (≥ 0.90), penalises the rest, and removes `*-search*` variants when
a non-search model remains. It is a preference, not a gate: a search-only pool
still answers. If no reasoning-capable endpoint is available inside the mode,
the decision carries `why=…,no-reasoning-capable` and the response carries:

```
X-Lanemux-Warning: arithmetic-request-served-by-non-reasoning-model
```

That header is the honest part: the router can choose the best available
endpoint, but it cannot make a weak model do arithmetic correctly. A high score
on a mathematically hard prompt means "best available", not "correct".

## 3c. What the score means

The decision score ranks **endpoint suitability for this request under this
mode** — price, health, quality evidence, scarcity, affinity. It is not an
estimate of expected answer quality, and it is not a confidence that the answer
will be right. A model can win because it is the only eligible endpoint, because
the good quota is exhausted, or because every other candidate is below a cost
ceiling. Read `why` and `degraded` before reading the number as a quality claim.

Every scored decision records the full breakdown in `/_system/decisions`:
`quality`, `quality_base`, `quality_recency`, `quality_evidence`,
`quality_known`, `quality_confidence`, `role`, `cost_score`, `reliability`,
`latency`, `headroom`, `scarcity`, `affinity`, the final score and the weights
applied.

`lanemux models` asks for the same breakdown before dispatch. It reads
`GET /_system/route?model=auto`, which runs the eligibility filter, the
degradation ladder and the scorer for a request with no body, then stops: no
upstream call, no quota or spend row, no breaker update, no sticky entry. The
reply lists every candidate in the router's effective order, with `score`
(raw), `effective_score` (the value `SCORE` prints), `terms` and `why`, and
every exclusion grouped by reason with a count in the text view — the complete
set, never a sample. `free`'s metered demotion is the first key of that order
(unmetered before metered, then descending score), so rank 1 is the endpoint a
live `free` request chooses and its printed score is the live decision score;
`low` and `best` do not demote. Selection also prefers an endpoint whose
admission probe passed; the `proven`/`unproven` token in `why` marks that when
it matters.

## 3b. Response normalisation

Some model families wrap the settled answer in pseudo-XML (`<final_answer>`,
`<answer>`, `<response>`). The caller never sees those tags. The normaliser:

- strips the tags from assistant content for both non-streamed JSON and SSE;
- keeps exactly one block — the last — when the model deliberated twice;
- preserves the inner text verbatim, including whitespace and code;
- never touches fenced code, inline code, or prose that merely mentions a tag;
- does not parse a non-streamed reply at all unless a configured tag is present;
- handles a tag split across SSE chunk boundaries.

The list lives in `[responses] wrapper_tags` and defaults to those three names.

## 4. Session stickiness

| Priority | Session key |
| --- | --- |
| 1 | `X-Session-Id` header, if the client sends one |
| 2 | `sha256(system prompt ‖ first user message)` |
| 3 | none → stateless routing |

A pin holds for `sticky_ttl_minutes` (default 30) and refreshes on success. It survives failure only if the failure happened before the first token; otherwise the loop keeps its model and the client decides. The in-memory cache is bounded at 4,096 sessions (LRU), and the derived key is `sha256(system prompt ‖ first user message)` so it is stable across processes without storing either string.

Stickiness also bounds cost: without it, every turn of a conversation could land on a different model at a different price, and no budget forecast survives that.

## 5. Hedging

Only the **pre-first-token** window is hedged, because that is the only window where a duplicate is invisible.

| Condition | Value |
| --- | --- |
| arms | max 2 |
| arm 2 starts | no first token after `hedge_after_ms` (900 ms) |
| closeness | both scores ≥ 0.8 × best |
| headroom gate | both > 50% of their quota window |
| **cost gate** | both free, **or** duplicate worst-case ≤ 20% of remaining mode budget |
| on settle | first byte wins, loser aborted via `AbortController` |

The cost gate is what keeps hedging from becoming a money leak. Racing two paid models on every slow request could triple a bill without a single visible symptom — so paid arms race only when the budget can absorb the duplicate, and `free` arms race freely because the duplicate costs nothing.

Hedging applies to streamed requests. A non-streaming upstream has no observable pre-first-token window — `provider.chat` settles only when the whole body is available — so racing there would duplicate work with nothing to win. Both dispatched arms take quota at dispatch; the loser is aborted and its request is logged as `hedge_lost`.

## 6. Degradation

When the ideal is unavailable, relax in order, and say so:

| Step | Relaxation | Header |
| --- | --- | --- |
| 1 | exact mode and class | — |
| 2 | drop `vision`, answer in text | `degraded=vision` |
| 3 | drop `tools` — **only if** the request did not ask for them and no `tool_calls`/`tool` messages are in history | `degraded=tools` |
| 4 | mode budget exhausted → next cheaper mode | `mode=low->free degraded=budget` |
| 5 | on-device, if text-only and it fits ~3.8k | `degraded=on-device` |
| 5a | on-device after the one global compression pass brought it inside the cap | `degraded=on-device,compressed` |
| 6 | `503` + `Retry-After` = soonest quota reset, body listing every excluded endpoint and why | — |

Step 3 is conditional on purpose. Dropping tools mid-loop produces a model that *talks about* calling a function instead of calling it — the worst failure mode, because it looks like success. The same rule applies to step 5: an on-device model is skipped when the history contains tool calls or tool results.

An already-exhausted mode budget is detected before scoring and jumps to step 4. Otherwise `low` would happily serve a zero-priced endpoint under the exhausted `low` policy and never emit `degraded=budget`, hiding the fact that the budget is gone. On-device is skipped entirely when no `apple` provider is configured or its bridge `/health` is unavailable; it is never faked. Step 5 now dispatches to the HTTP bridge at `http://127.0.0.1:8790/v1`, not a `503`.

Step 4 is the reason modes are worth having: a script on `low` in the last week of the month gets slower and cheaper instead of failing, and the header tells it why.

### Failover

A chosen endpoint can still fail before its first byte. On a retryable upstream
failure (`429`, usage-limit/quota, `5xx`, network) the request moves to the next
candidate in the **same mode's** ranked order, up to `[router] max_attempts`
(default 3). The failed endpoint's breaker and quota window are updated first,
so `Retry-After` is a cool-down marker: that upstream is skipped while it cools,
never slept on. Each attempt is its own decision row; a successful failover
names the exhausted upstreams in `X-Lanemux-Failover` and the winner in
`X-Lanemux-Decision`. When no candidate is left the request fails fast with
`upstreams_exhausted`, listing every upstream and its retry-after. A pinned
`<provider>/<model>` has no alternatives and keeps its single-upstream error.

## 7. Circuit breaker

Per endpoint, sliding window of the last 20 outcomes.

| Trigger | Cooldown |
| --- | --- |
| error rate > 50% with ≥ 5 samples | open 30 s |
| `429` | `Retry-After`, min 30 s |
| `402` | 15 min — out of credit, and retrying spends nothing but annoys everyone |
| `401 / 403` | 10 min — credential or entitlement, never transient |
| monthly allowance (`quota_snapshots.chat`) | until `quota_reset_date`, learned as a `monthly` window — Copilot Free is not a rate limit |
| repeated malformed tool arguments | open 5 min for `tools` requests only (M3b: detection needs the admission tool probes) |
| half-open trial succeeds | close, reset window |

`401/402/403` get long cooldowns because they never fix themselves in 30 seconds, and hammering a dead key is both useless and rude to the provider.

## Worked example — `low`

Request: agent turn, 3 tools, 42k estimated input, `max_tokens` 4096, budget has $6.40 left.

```
mode low: max_price {in 0.50, out 1.50}/Mtok, max_request_cost 0.02, floor 0.55

worst_case = 42k·p_in + 4096·p_out
  groq/llama-3.3-70b      p .59/1.79  worst .0103  q .78  → admitted
  cerebras/qwen-3-32b     p .40/0.80  worst .0069  q .80  → admitted
  openrouter/mistral-small p .20/0.60 worst .0045  q .75  → admitted
  openrouter/llama-4-scout p .08/0.30 worst .0033  q .49  → REJECTED, under floor

health: groq .93 · cerebras .88 · openrouter .71
cost_score vs 0.02: .485 · .655 · .775

score (objective=cost):
  cerebras  .55·.655 + .35·.88 + .10·0 = .668
  openrouter .55·.775 + .35·.71 + .10·0 = .675
  groq      .55·.485 + .35·.93 + .10·0 = .592

rank: openrouter .675 · cerebras .668 · groq .592
hedge? top two within .8×best and duplicate cost .0113 < 20% of 6.40 → yes
dispatch openrouter; first token in 700ms → settle
header: X-Lanemux-Decision: openrouter/mistral-small mode=low score=0.675 why=cost,headroom
```

Note what happened: the cheapest model was rejected for being below the quality floor, and the winner was *not* the cheapest survivor. That is the whole design in one example.

## What routing deliberately does not do

- **No learned quality ranking.** Reliability and latency are learned; taste is curated.
- **No cross-provider prompt caching.** It requires rewriting prompts per provider and breaks stickiness.
- **No mid-stream migration.** Never. See DESIGN § Failure semantics.
- **No silent mode escalation.** A request never moves from `free` to a paid mode because a free model was slow. Cost changes only downward, and only with a header saying so.
