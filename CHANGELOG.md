# Changelog

## 0.1.4

- `opencode` (Zen, non-go) is now treated as metered/quota-limited for `free`
  mode by default (same class as `opencode-go`), so Zen pool-quota models are
  not admitted to `free` mode.
- Added `[router] free_metered_allow` (`provider/model` ids or glob patterns)
  to explicitly opt specific metered models into `free` mode. When omitted, the
  default allowlist is the owner-confirmed quota-free opencode-go contributor
  models `opencode-go/beam-contributor` and `opencode-go/iceman-contributor-free`
  (`monthly_usage: null` in the Go catalog; contributor/training/region caveats
  apply). Set `free_metered_allow = []` to disable defaults. OpenCode Zen has no
  default allowlist entry.
- Admission decisions now make the reason explicit: non-allowlisted metered
  models report exclusion as metered/quota-limited (not in
  `router.free_metered_allow`), and allowlisted selections are marked
  `metered-allowlisted`. `low`, `best`, and custom modes are unchanged.

## 0.1.3

- `free` mode now excludes metered/quota-limited providers entirely instead of
  demoting them as a fallback, so it cannot consume monthly or weekly plan
  allowance. The `opencode-go` preset is marked metered (Go plan quota) alongside
  `copilot`, while non-metered zero-price upstreams stay eligible; metered
  endpoints are reported in the exclusion list for `models` and `routes`. `low`,
  `best`, and custom modes are unchanged.
- `lanemux spend --by-model` shows per-model attribution from request records
  in both table and `--json` output. Without the flag the JSON shape is
  unchanged; with it, a `by_model` array is added with mode, provider, model,
  spend, estimated spend, and request count.

## 0.1.2

- A rate-limited upstream no longer ends the request. On a retryable upstream
  failure (`429`, usage limit/quota, `5xx`, network) the gateway now fails over
  to the next candidate in the mode's ranked order, up to
  `[router] max_attempts` (default 3), instead of returning the upstream's
  `Retry-After` and letting the caller retry the same saturated endpoint. The
  failed upstream's breaker and quota window are updated first, so a retry-after
  is a cool-down marker: that candidate is skipped while it cools, never slept
  on. A successful failover names the exhausted upstreams in
  `X-Lanemux-Failover`; an exhausted pool fails fast with
  `upstreams_exhausted` and a body listing every upstream and its retry-after.
  `free` keeps its meaning: failover only ever moves inside the same mode's
  candidate set.

## 0.1.1

- The Apple Intelligence helper (`lanemux-apple`) now ships inside both darwin
  archives, next to `lanemux`. The release job stages the bridge before
  cargo-dist creates the tarball, so the archive and its checksum agree, and
  the Homebrew formula installs the helper unconditionally: a darwin package
  without it is a build failure instead of a silent omission. Linux archives
  are unchanged.
- `lanemux models` prints the ordered score in `SCORE`: outside `free` it is
  the raw objective score, and a `free`-demoted metered row is projected below
  the lowest unmetered score so the column never ascends. The raw value stays
  in `why` (`deprioritised (raw 0.867, effective 0.492)`) and in JSON as
  `score`, next to `effective_score`. `low` and `best` print exactly the old
  numbers.
- `lanemux models` and the live router now read one candidate order, so the
  dry run's rank 1 is the endpoint the running gateway actually chooses. In
  `free`, the metered demotion is the first key of that shared order instead of
  a selection-only pre-sort: unmetered candidates sort first, then descending
  score with the deterministic tie-breaks, and `low`/`best` do not demote.
  Metered rows say `metered · deprioritised` when an unmetered candidate is
  present and `metered-fallback` when they are rank 1 because nothing else is
  eligible. Live routing is unchanged.
- `lanemux models` reports a single deterministic candidate order instead of
  inheriting provider/provenance grouping: rank is the router's order
  position, with the deterministic tie-breaks (cheaper, more headroom, fewer
  switches, then id). The text view also groups exclusions by reason — largest
  group first, alphabetical rows, a count in the `EXCLUDED (N)` header and one
  in each group — instead of printing one flat wall. Counts always sum to the
  total and nothing is dropped; `--json` keeps the endpoint shape.
- Existing configs now converge on preset fields added in a later version.
  A provider block that pins fields — including a generated block with no
  `preset` reference, recognized by its provider id — gains only the fields
  it does not state; explicit values, including `metered = false`, always win.
  The load path logs each addition and makes it effective for the running
  process (`provider copilot: added metered = true (preset)`), and `init`
  prints the same line per provider and writes the assignment into the
  existing block, preserving comments and order and backing the file up to
  `.bak`. A block that only says `preset = "..."` already inherits new fields
  and is left untouched.
- `free` mode no longer drains a provider's finite allowance. A provider can
  now declare `metered = true`: zero price per token, but a bounded pool.
  Only the `copilot` preset sets it. `free` prefers any unmetered zero-price
  model regardless of a raw score gap, and falls back to a metered one only
  when nothing else can serve the request, reporting `metered-fallback` in
  `why` and `X-Lanemux-Warning`. `low`, `best` and custom modes are unchanged,
  and a priced model is still never chosen in `free`. `doctor` prints the
  allowance (`copilot: metered (51/200 this month)`), and `lanemux models`
  marks metered candidates in its state output.
- `init` now checks the shell the user actually types into, not the caller's
  `PATH`: it runs `$SHELL -lc` and `$SHELL -ic 'command -v lanemux'`, and when
  the CLI is invisible in an interactive shell it symlinks the installed
  binary into the first writable directory on that PATH (`/opt/homebrew/bin`,
  `/usr/local/bin`, `~/.local/bin`). No dotfile is ever edited. When no
  directory is writable it prints the one `export PATH=…` line and exits
  non-zero instead of claiming success. `doctor` reports
  `cli on PATH: /opt/homebrew/bin/lanemux` or `cli not on PATH (add …)` and
  names the login/interactive divergence when that is the cause.
- `lanemux models` shows the candidate set `auto` (or any mode / `<mode>-<class>`)
  would actually route over: every candidate ranked 1..N with the mode's
  objective score and the terms behind it, and every excluded model with the
  router's own single reason. It reads a new `GET /_system/route?model=…`, a dry
  run that reuses the router's eligibility filter, degradation ladder and sort
  without dispatching: no upstream request, no quota taken, no spend row, no
  breaker update, no sticky entry. A test snapshots the store and live state
  before and after and asserts equality. `--json` is the endpoint shape,
  `--provider` restricts both sections, `--limit` is opt-in (nothing is
  truncated by default), a `-raw` id notes that only compression changed, and a
  gateway that is down prints `not serving (<reason>)` and exits non-zero.
- `lanemux dashboard` now renders under a pty that reports a zero-size window
  (`script` and other automation harnesses do), and paints `not serving` on the
  first frame instead of waiting for a successful fetch. A zero window size
  uses a fixed 120x40 fallback viewport; a real terminal keeps the normal
  fullscreen viewport and resize behaviour. `lanemux dashboard --once`
  (alias `--snapshot`) fetches once, prints one frame to stdout and exits 0
  without raw mode, the alternate screen or key handling; `--width` picks the
  width when there is no tty (default 120) and the frame is sized to its
  content. It shares the interactive `App::render` path, so a snapshot cannot
  drift from the live view.
- `lanemux dashboard` is a realtime terminal view of the serving gateway:
  provider state, quota, rpm, error rate and last error; per-mode requests,
  spend, compression share, saved tokens and average latency; and the last
  decisions. It talks to the gateway over a new `GET /_system/stats` endpoint
  (plus the existing `/_system/decisions`) rather than opening SQLite, so it
  never fights the serving process for WAL. Counters are incremental and
  percentiles come from a fixed histogram, so a poll cannot scan the request
  table. The screen refreshes every 500 ms (`--interval` or `[dashboard]
  interval_ms`), `space` pauses the feed while aggregates keep ingesting, `f`
  and `m` filter the feed, `?` shows help, narrow terminals drop the
  compression and latency columns, and a gateway that is down renders one
  `not serving (<reason>)` screen with a quiet retry.
- `init` writes the `-raw` twins into the OpenCode client block, so
  `opencode models` and `/model` actually offer `free-raw`, `low-raw` and
  `best-raw` alongside the compressed ids. An existing four-model block is
  upgraded in place, the patch stays comment-preserving, and `env` is written
  only when `auth = "bearer"` (loopback trust mode needs no key).
- Compression can be chosen per request. `X-Lanemux-Compression: inherit | off |
  caveman | terse | caveman+terse` overrides the global `[compression]` policy
  for one request; `off` sends the raw prompt even when the default is on, and
  an unknown or repeated value is a `400` listing the valid values. Every mode
  id gains a `-raw` twin (`free-raw`, `low-smart-raw`, …) for OpenCode, whose
  provider-level headers are ignored: same routing, compression forced off,
  reported as `compression=off source=model-id`. The decision header always
  names the source that won (`source=global|header|model-id`) with before/after
  numbers, and `init --compression` sets the install-time default.
- Loopback trust mode (`[server] auth = "none"`) so OpenCode can use the
  gateway. OpenCode lists custom-provider models but never sends the bearer
  header, so `/model` offered four choices that all failed. When `init` finds
  an OpenCode config it now selects trust mode and explains the trade-off;
  fresh installs and an explicit `auth = "bearer"` stay on the default. Trust
  mode is a hard error beyond a loopback bind, refuses any request carrying an
  `Origin` header with `403`, and logs one startup WARN that any process
  running as this user no longer needs a key.
- Compression is one global `[compression]` setting for every mode, and the
  built-in `caveman` mode is gone. Requests for `caveman` or `caveman-*` return
  a `400` naming the valid modes; a stale `default_mode = "caveman"` loads with
  one WARN and serves as `free`; a per-mode `compression` field is ignored with
  one WARN. The guardrails, before/after reporting and the one-line
  `enabled = false` switch are unchanged, and the on-device ladder reuses the
  one compression pass instead of compressing twice.
- Reachable low mode: `low`'s quality floor now applies only to models with
  quality evidence. A reported parameter count derives a score (`550b` and
  `1.7b` no longer both score 0.55), a context window is a weak seed, and a
  model with neither is admitted under `unknown_quality = "allow"` with a
  confidence penalty. `unknown_quality = "strict"` restores the old exclusion.
  Scarcity is calibrated so a monthly pool at 57% remaining loses a close
  decision to an unbounded free pool, with a `scarcity-escape` for hard numeric
  requests. The numeric heuristic now fires on arithmetic intent rather than
  digits, and a numeric request served without a reasoning-capable model emits
  `X-Lanemux-Warning: arithmetic-request-served-by-non-reasoning-model`.
- Scoring truth: quality now has `[quality.models]` overrides, snapshot
  recency and `search`/`reasoning` role tags, so five variants of one family no
  longer collapse to one score. The cost objective carries a small quality
  tiebreak, `[router] scarcity` weights a monthly pool below a daily one and
  penalises anything under 20% remaining, and every decision records its full
  term breakdown. A conservative numeric heuristic keeps search-tuned models
  away from arithmetic when a reasoning-capable or top-band model is eligible.
- Response normalisation: `<final_answer>`, `<answer>` and `<response>` wrapper
  artefacts are stripped from non-streamed and SSE replies, keeping only the
  last block verbatim and never touching code fences.
- `init` boots the LaunchAgent out and back in after writing the plist, so a
  rotated `LANEMUX_KEY` is the key the service actually serves.
- Install truth: generated services carry a `PATH` that starts with the
  Homebrew prefix, and credential helpers (`gh`, `security`, `secret-tool`)
  are found without relying on launchd's minimal `PATH`. `init` now provisions
  the local client key once (Keychain plus a `0600` env file, and the service
  definition), `lanemux key` prints it, `doctor` proves the gateway with an
  authenticated `/_system/health` request instead of trusting launchd, and
  smoke tries three eligible endpoints before declaring setup unfinished.
- Apple Intelligence: an HTTP `FoundationModels` bridge (`lanemux-apple`) on
  loopback, dispatched as the on-device degradation floor, with its own
  LaunchAgent and macOS-only packaging.
- GitHub Copilot: token exchange with a five-minute proactive refresh, a
  `401` retry before the first byte, entitlement-filtered `/models`, and a
  monthly allowance window. The direct-credential fallback is opt-in via
  `direct_token_fallback = true` and off by default.
- Packaging: four-target release automation, Homebrew tap formula, root
  `install.sh`, crates.io publish, and `docs/RELEASING.md`.

## 0.1.0

- Initial working gateway: OpenAI-compatible `/v1` proxy, modes and routing,
  SQLite state/store, spend and quota ledgers, setup/admission/doctor, and
  adaptive provider sync.
- macOS and Linux binaries are published on the `v0.1.0` GitHub Release.
