# lanemux

**One endpoint. Every model you already have. Pick the mode — it picks the model, live.**

A local AI gateway in a single Rust binary. It speaks OpenAI, aggregates any number of providers you already pay for or don't, and routes each request in real time to the best model *available right now* for the mode you asked for.

```
lanemux/low    → the cheapest model that still clears a quality floor
lanemux/free   → the best model that costs nothing
lanemux/auto   → your default mode
```

Modes are the product. A mode is a policy — a cost ceiling, a budget, a quality floor, an objective — and the router continuously maps your request onto whatever is actually working across all your providers at that moment.

## Modes

| Mode | Cost rule | Objective | Typical use |
| --- | --- | --- | --- |
| `free` | price must be exactly 0 | best available | background jobs, scratch work, all day |
| `low` | ≤ $0.50/M in, ≤ $1.50/M out, ≤ $0.02 per request | cheapest above a quality floor | daily tasks where "free" is too flaky or too weak |
| `balanced` | any price, cost-weighted | best value | larger work with a budget |
| `best` | any price | highest quality | the hard ones |

`free`, `low` and `best` ship enabled. `best` has no ceiling and exists so a model with an unknown price is still usable. Modes are configuration, not code, so `balanced` or a `client-x` mode with its own $30 ceiling is a `[modes.*]` block.

### Compression

Compression is one global setting, not a mode. It applies to every mode — `free`, `low`, `best` and any custom mode:

```toml
[compression]
enabled = true            # default true
mode = "caveman"          # none | caveman | terse | caveman+terse
min_saving = 0.15
compress_system = false
```

The `caveman` rewrite is deterministic, in-process and free: it shortens prose in `user` and `assistant` content and leaves code, JSON, tool definitions, URLs, identifiers, numbers, negations and modality untouched. It never touches system messages unless `compress_system = true`. A rewrite that saves less than `min_saving` is discarded, and a prompt is never made longer. The response says what happened in `X-Lanemux-Compression: caveman before=1240 after=780 saved=37%`; `terse` adds one brevity directive to the system prompt instead.

```toml
[compression]
enabled = false
```

is the one-line master switch. `lanemux serve --no-compression` is the same switch for one run, and `lanemux doctor` prints the effective value. The evidence behind the trade-off, including the warning from the `cavewoman` paper, is in [`docs/ROUTING.md`](docs/ROUTING.md) § Compression.

Each mode also carries a **monthly budget** and a **quality floor**. Neither is optional, and both exist for the same reason: a "cheap" mode that routes to a model which cannot follow a tool schema is not cheap, it is expensive in retries.

## Modes degrade, not fail

When a mode runs out of room, it steps down instead of returning an error:

```
low (budget spent)  →  free  →  on-device  →  503 with Retry-After
```

A long-running script on `low` does not break on the 20th of the month; it gets slower and cheaper. The response says so:

```
X-Lanemux-Decision: openrouter/mistral-small:free mode=low->free degraded=budget
```

## How it works

```
  Orca / OpenCode        your scripts            anything OpenAI-shaped
        │                       │                          │
        └───────────────────────┼──────────────────────────┘
                                │  http://127.0.0.1:8787/v1
                    ┌───────────▼────────────┐
                    │        lanemux         │
                    │ ┌────────────────────┐ │
                    │ │     front door     │ │  /v1/chat/completions · /v1/models · /v1/completions
                    │ ├────────────────────┤ │
                    │ │  normalizer        │ │  required caps · token + cost estimate
                    │ ├────────────────────┤ │
                    │ │  mode policy       │ │  cost ceiling · budget · quality floor · objective
                    │ ├────────────────────┤ │
                    │ │  router            │ │  eligibility → score → stickiness → hedge
                    │ ├────────────────────┤ │
                    │ │  live state        │ │  availability · latency · quota · spend (SQLite)
                    │ └────────────────────┘ │
                    └───┬──────┬──────┬──────┘
          ┌─────────────┘      │      └──────────────┐
   ┌──────▼──────┐   ┌─────────▼───────┐   ┌────────▼────────┐
   │  OpenRouter │   │ OpenCode Zen/Go │   │ Copilot · Groq  │
   │  Anthropic  │   │ Cerebras · ...  │   │ Ollama · vLLM   │
   └─────────────┘   └─────────────────┘   └─────────────────┘

  continuous: availability probes · price refresh · spend reconciliation
```

## "Real time" means three things

Polling every provider every second is how you get rate-limited and banned. Availability is instead kept live by three layers that feed the same in-memory state:

| Layer | Mechanism | Latency |
| --- | --- | --- |
| **Passive** | every real request updates health, TTFT, quota and spend for that endpoint | immediate |
| **Event-driven** | a `429`, `402`, `404` or a timeout triggers an immediate re-check of *that* provider | ~1 s |
| **Active** | catalog and price sync, adaptive: 5 min at rest, 60 s after an error burst, backoff to 15 min when quiet | 5 min |

So a provider that dies is usually out of rotation after one request, not after one poll interval — and a model that becomes free (or stops being free, or gets repriced) is picked up without a restart.

## Provider-agnostic

There is no provider list compiled into the router. A provider is a block: a base URL, an auth strategy, a price source, limits.

```toml
[providers.groq]
preset = "groq"
key   = "env:GROQ_API_KEY"

[providers.myllm]                    # anything OpenAI-compatible
base_url = "http://localhost:8081/v1"
auth     = { type = "none" }
pricing  = { source = "all_free" }

# Manual catalog entries: present even when /models sync does not return them.
# Sync never drops them. Useful for quota-free or unlisted models.
[[providers.opencode-go.manual_models]]
id = "iceman-contributor-free"
context_length = 128000
pricing = { input = 0, output = 0 }   # USD per million tokens

[[providers.opencode-go.manual_models]]
id = "beam-contributor"
context_length = 128000
pricing = { input = 0, output = 0 }
```

Presets: OpenRouter, OpenCode Zen, OpenCode Go, GitHub Copilot, Apple Intelligence, Groq, Cerebras, Together, Mistral, DeepSeek, Gemini, Ollama, LM Studio, vLLM, llama.cpp. Anything else that speaks OpenAI is four lines of TOML — no preset required.

**Prices come from three places, in order:** the provider's own `/models` response when it publishes one, [models.dev](https://models.dev) (9,898 models, 327 providers) when it does not, and your config as override. A model with no known price is **ineligible in any cost-capped mode** — you cannot promise a ceiling on a number you do not know. It stays usable in `best`.

## Install

```bash
brew install augustovicente/tap/lanemux
# or
cargo install lanemux
# or
curl -fsSL https://raw.githubusercontent.com/augustovicente/lanemux/main/install.sh | sh
```

```bash
lanemux init        # detect what you already have, verify, write, install service
```

If this account's Copilot token exchange is unavailable, `lanemux init --copilot-direct` writes `direct_token_fallback = true` for the Copilot provider. That sends the `gh auth token` credential directly to the Copilot account host with the VS Code Copilot identity headers, which is a terms-of-service judgement you are making; it is off by default and never enabled from an environment variable.

macOS release archives and the Homebrew formula also install `lanemux-apple`, the on-device `FoundationModels` bridge on `127.0.0.1:8790`. Linux archives do not contain it, so Apple Intelligence is unavailable there.

`init` finds credentials you already installed — your OpenCode auth store, env vars, `gh auth token` for Copilot, local runtimes on their default ports — verifies them against the live APIs, prices the catalog, and writes the config. See [`docs/SETUP.md`](docs/SETUP.md).

## Model IDs

Stable, and they never change when the catalog does.

| ID | Meaning |
| --- | --- |
| `auto` | your default mode, `auto` class |
| `free`, `low`, `balanced`, `best` | that mode, `auto` class |
| `<mode>-fast` | short tasks, classification, extraction |
| `<mode>-smart` | hard reasoning, coding, long tool loops |
| `<mode>-long` | context ≥ 400k |
| `<mode>-vision` | image input |
| `<mode>-raw` | that mode with compression off for this request |
| `<mode>-<class>-raw` | e.g. `low-smart-raw`: class bias, raw prompt |
| `<provider>/<model>` | pin one upstream model, for debugging |

`X-Lanemux-Mode: low` overrides the mode without changing the model ID, for clients that set headers per provider.

`X-Lanemux-Compression: inherit | off | caveman | terse | caveman+terse` overrides the global `[compression]` policy for one request. `inherit` (and an absent header) uses the global setting; `off` sends the raw prompt even when compression is on; an unknown or repeated value is a `400`. `X-Lanemux-Decision` always names the source that won, for example `compression=caveman source=header before=1240 after=780 saved=37%` or `compression=off source=header before=1240 after=1240 saved=0%`.

OpenCode cannot send headers for a custom provider, so the `-raw` model ids are there for its `/model` picker. They are the same routing policy with compression forced off and report `compression=off source=model-id`. The default ids stay compressed.

## Using it from Orca

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "model": "lanemux/low",
  "providers": {
    "lanemux": {
      "name": "Lanemux",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": { "baseURL": "http://127.0.0.1:8787/v1" },
      "models": {
        "auto":     { "name": "Auto (compressed)" },
        "free":     { "name": "Free (compressed)" },
        "free-raw": { "name": "Free (raw prompt)" },
        "low":      { "name": "Low cost (compressed)" },
        "low-raw":  { "name": "Low cost (raw prompt)" },
        "best":     { "name": "Best (compressed)" },
        "best-raw": { "name": "Best (raw prompt)" }
      }
    }
  }
}
```

No `headers`: OpenCode V2.4.5 ignores provider-level headers for a custom `openai-compatible` package. With `[server] auth = "none"` on loopback the gateway also needs no credential, so there is no `env`; if the config uses `auth = "bearer"`, `init` keeps `"env": ["LANEMUX_KEY"]`. `lanemux init` writes all seven selectable ids into an existing `opencode.jsonc` and updates an old four-model block in place, with the same backup-and-diff behaviour. Because OpenCode cannot send a credential for a custom provider, `init` also writes `[server] auth = "none"`. That is loopback trust mode: it is refused unless the gateway binds a loopback address, requests with an `Origin` header get `403`, and any process running as your user can use the gateway without a key. A fresh install with no OpenCode stays on `bearer`.

## Routing, in one paragraph

Eligibility is a hard filter: the endpoint must be up, within the mode's cost ceiling, within budget, support the capabilities the request needs, and fit the context. Then a mode-specific objective ranks what is left — `quality` maximises quality, `cost` takes the cheapest above the floor, `value` maximises quality per dollar. Reliability, latency and remaining headroom break ties, and a session sticks to its model so tool loops do not hop mid-conversation. If the top two are close and both have room, they race to the first token. Full detail in [`docs/ROUTING.md`](docs/ROUTING.md).

## Non-goals

- Not a hosted service or multi-tenant proxy. It binds `127.0.0.1`.
- Not a benchmark leaderboard. Quality tiers are a curated table in git.
- Not a quota multiplier. One account per provider.
- Not a prompt-caching layer for other people's apps.

## Spending

`free` mode cannot spend. Modes with a ceiling can, and they are bounded three ways: per-model price, per-request worst case, and a monthly budget that is reconciled from real `usage`. Exceeding any of them degrades the mode rather than overspending. `lanemux spend` shows where the money went.

## Dashboard

While the gateway is serving, `lanemux dashboard` opens a local terminal view and stays there: provider state, quota, requests per minute, error rate and last error; per-mode requests, spend, compression share, saved tokens and average latency; and the last few routing decisions. It is a client of the gateway, not a second reader of the database, so it works while the gateway owns the live state.

The view refreshes every 500 ms (`--interval` or `[dashboard] interval_ms` overrides it). `space` pauses the feed while the aggregates keep ingesting, `f` and `m` filter the feed by provider or mode, and `?` shows the bindings. Below 90 columns the compression and latency columns are dropped instead of wrapped. When the gateway is not answering, the screen says `not serving (<reason>)` with the URL it tried and the last successful sample, and retries quietly every few seconds.

```toml
[dashboard]
interval_ms = 500
history = 50
```

Both keys are optional. The data comes from `GET /_system/stats` and `GET /_system/decisions`, authenticated with the same client key as every other local request.

`lanemux dashboard --once` (alias `--snapshot`) is the same renderer without a terminal loop: it fetches once, prints one frame and exits 0, so it fits in a log, a CI job or a cron health line. `--width` overrides the detected width when there is no tty (the default is 120), and a gateway that is down still prints the `not serving` frame.

## Candidate list

`lanemux models` answers the question a decision log plus a catalog dump only
answer by hand: when `auto` routes, what is in the running, in what order, with
what score, and what was excluded and why. It reads `GET
/_system/route?model=auto`, authenticated with the client key.

```
$ lanemux models
auto  →  mode free  ·  42 candidates  ·  644 excluded

   #  MODEL                                     PROVIDER    SCORE  WHY
   1  opencode/deepseek-v4.1-flash-free         opencode    0.690  quality 0.84 · health 1.00 · scarcity 0.80 · unproven 0.85
   2  opencode-go/deepseek-v4.1-flash-free      opencode-go  0.690  quality 0.84 · health 1.00 · scarcity 0.80 · unproven 0.85
   …
  35  copilot/gpt-4.1                           copilot     0.492  quality 0.94 · health 1.00 · scarcity 0.60 · proven · metered · deprioritised (raw 0.867, effective 0.492)
  36  copilot/gpt-4o                            copilot     0.485  quality 0.92 · health 1.00 · scarcity 0.60 · proven · metered · deprioritised (raw 0.856, effective 0.485)

EXCLUDED (644)

  over free ceiling — 508
    opencode-go/claude-opus-5                 $5.0000/$25.0000 per Mtok
    opencode-go/deepseek-v4.1-flash           $0.1200/$0.4800 per Mtok
    …

  missing tools — 66
    copilot/copilot-search-b
    opencode-go/gpt-transcribe
    …

  audio modality — 50
  context too small — 13
  admission failed — 7

SCORE is the ordered score the mode used, not a quality number: it weighs the mode's primary term, health and any scarcity or confidence penalty, and applies the metered demotion where `free` does.
Candidates plus exclusions are the complete set the router considered; nothing is capped or sampled.
```

Rank is the position in the router's effective order, and the dry run and the
live choice read that one order. Outside `free` it is descending score with
the deterministic tie-breaks (cheaper, more headroom, fewer switches, then id).
In `free`, a metered provider is a documented first key: every unmetered
candidate sorts before every metered one, then each side descends by score.
`SCORE` prints the ordered value, so the metered row is projected below the
last unmetered score and the column never ascends; the raw value stays in
`WHY` (`deprioritised (raw 0.867, effective 0.492)`) and in `--json`'s `score`,
next to `effective_score`. When no unmetered endpoint is eligible, the metered
model is rank 1 at its raw score and carries `metered-fallback`, matching the
live decision.

Every exclusion is kept. The text view groups them by reason, largest group
first, with counts in the header and alphabetical rows inside each group; each
row carries the detail behind its reason where there is one (price pair,
context gap, breaker or quota window). The group counts always sum to the
`EXCLUDED (N)` total, and nothing is truncated by default. `--limit N` is the
explicit opt-in for a shorter candidate list; exclusions are never limited. `--provider acme`
restricts both sections, and `--json` prints the endpoint shape unchanged: `{
model, mode, candidates: [{ rank, provider, model, score, effective_score,
terms, why }], excluded: [{ provider, model, reason }] }`. A `-raw` id (for
example `auto-raw`) notes that compression is off for the request while the
candidate set is identical.

The endpoint is a dry run. It reuses the router's eligibility filter,
degradation ladder and sort for a request with no body, then stops before
dispatch: no upstream request is made, no quota is taken, no spend row is
written, no breaker is updated and no session is pinned. A test snapshots the
store and the live state (quota, spend, breakers, decisions, stickiness) before
and after the call and asserts they are equal. When the gateway is not
answering, the command prints the same `not serving (<reason>)` line as
`doctor` and exits non-zero instead of rendering a stale table.

## Docs

- [`docs/DESIGN.md`](docs/DESIGN.md) — components, lifecycle, failure semantics, cost model
- [`docs/ROUTING.md`](docs/ROUTING.md) — modes, eligibility, objectives, stickiness, hedging
- [`docs/PROVIDERS.md`](docs/PROVIDERS.md) — the declarative provider model, presets, pricing sources
- [`docs/SETUP.md`](docs/SETUP.md) — what `init` does, exactly
- [`docs/ROADMAP.md`](docs/ROADMAP.md) — milestones
- [`docs/DECISIONS.md`](docs/DECISIONS.md) — why a gateway, why modes, why Rust

## License

MIT © Augusto Vicente
