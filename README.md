# resilient-agent-client

Status: LOCAL ONLY — library, MCP tool and dashboard evidence is local/loopback, not a production integration; next human action: validate the documented MCP/proxy flow in the intended operator environment before relying on it.

Acceptance evidence: [2026-11-22 audit](notes/acceptance-audit-2026-11-22.md).

Resilient network client / proxy middleware for coding agents under high
concurrency.

## The problem

Coding-agent clients combine continuous background traffic (telemetry,
health checks, polling) with interactive RPCs in a single process. Under
transient network faults — a flapping local proxy, an injected TCP RST —
naive clients retry immediately and in lockstep. Each retry opens a new
socket and file descriptor; failed sockets are not reclaimed fast enough;
the storm saturates the ephemeral port range and the process FD limit.
Unrelated subsystems then fail with `EMFILE` / `ECONNREFUSED`, and the
process can crash. The trigger is transient; the failure persists after
the network recovers.

This is a general coding-agent concurrency problem. The motivating case
study is Cursor (`api2.cursor.sh`, `api3.cursor.sh`, `cursorvm`), where
the failure was observed first-hand: socket explosion, FD exhaustion,
`EMFILE`, and an IDE core-thread crash under proxy flapping. See
`docs/SPEC.md` for the full defect analysis and remediation design.

## The four modules

1. **connection-pool** — bounded per-origin connection pool: hard
   `max_sockets` cap of 6–10 per origin plus a global cap; strict
   connect / read / total timeouts; timed-out or errored sockets are
   destroyed, never returned to the pool; idle FDs reclaimed.
2. **retry-budget** — decorrelated jitter exponential backoff
   (`sleep = min(cap, rand(base, sleep * 3))`, base 250 ms, cap 30 s)
   with a sliding-window retry budget (at most 10 retries per origin per
   rolling 60 s); fail fast when exhausted; idempotent-only retries;
   retries coalesced across in-flight requests.
3. **circuit-breaker** — per-origin Closed / Open / Half-Open state
   machine; trips to Open after 5 consecutive underlying network errors
   (RST / `ECONNREFUSED` / timeout); while Open, background work is
   rejected locally with zero socket consumption; 30–60 s jittered
   cooldown, then Half-Open with a single probe.
4. **telemetry-isolation** — telemetry and user-interactive RPC on two
   fully isolated channels / queues; background telemetry frozen while
   any breaker is Open; a global hard switch disables background
   polling entirely.

## Repository layout

```
resilient-agent-client/
├── crates/
│   ├── connection-pool/      # per-origin socket limits, strict timeouts, FD reclamation
│   ├── circuit-breaker/      # Closed / Open / Half-Open state machine
│   ├── retry-budget/         # jittered backoff + sliding-window retry budget
│   └── telemetry-isolation/  # priority queue isolating core interaction from telemetry
├── harness/
│   ├── proxy-flapper/        # toxiproxy-based local network/proxy flapping simulation
│   └── fd-monitor/           # lsof / proc monitoring script with charts
├── docs/
│   └── SPEC.md
└── README.md
```

## Harness

### 24-agent local replay

From the repository root with Rust/Cargo and Python 3.9+, leave the system
VPN as configured. With no `--vpn-proxy`, this tests a simulated CONNECT
proxy and loopback server, **not** whether a VPN carries external traffic.
The second run starts only if the first passes:

```sh
python3 scripts/repro_24_agents.py --soak-secs 60 --log target/replay/60.log --report target/replay/60.md &&
python3 scripts/repro_24_agents.py --soak-secs 600 --log target/replay/600.log --report target/replay/600.md
```

These commands keep the two results separate and leave tracked files alone.
On macOS, use `/opt/homebrew/bin/python3.12` in place of `python3` if installed.

For an explicit proxy, add `--vpn-proxy http://127.0.0.1:PORT` to both
commands, replacing `PORT` with the HTTP/mixed port from your VPN settings.
Do not assume port 7890. The proxy must support CONNECT to loopback.
A failed preflight stops before load, with no direct fallback.

Cargo checks the runner against the current sources on every invocation.
Exit `0` requires every resilient job to succeed, including all 72 recovery
jobs, plus the health, reuse, FD, duplicate and RSI checks. Exit `1` signals
failed acceptance; `2` indicates bad arguments or proxy preflight failure.
With default paths, each completed run replaces `tests/load-24-agents.log` and `FIX-REPORT.md`;
`tests/load-24-agents.log.tsv` appends one row per run, including failed
preflights. Use `--log` and `--report` for alternate paths; the history
follows the log path with `.tsv` appended.

### Other harnesses

- `harness/proxy-flapper` — timed kill of a loopback server manufactures
  proxy flapping (ECONNREFUSED / TCP RST); a breaker-gated client loop
  asserts the breaker trips, rejects with zero socket cost while Open,
  and closes again after recovery. Run it with
  `bash harness/run-trip-test.sh`.
- `harness/fault-server` — minimal loopback TCP server the flapper kills
  and restarts; holds accepted sockets without reading so a kill sends
  RSTs.
- `harness/fd-monitor` — `lsof` / `/proc` FD and TCP-state monitoring
  script; emits CSV rows for charting (see its README). It samples the
  flapper's FD count out of process and opens no sockets itself, so the
  measurement cannot leak FDs into the runner.

## Before / after proxy latency dashboard

From the repo root, run `python3 dashboard/serve.py` and open
<http://127.0.0.1:8765/> for the bundled **steady** and **flapping** local
loopback runs, or open [the standalone HTML snapshot](dashboard/proxy-latency-offline.html)
in a browser (download the file first if GitHub displays the source).
These are not production or BaoLianDeng traces. The baseline is
`b966dbb` and the [integrated candidate](https://github.com/lilaclilac09/resilient-agent-client/tree/devin/1795160000-candidate-4-5-6)
is `86d382a`; there is no demonstrated speedup.

Each page load rereads the exports. Use `--results /path/to/results.json`
to show a single custom export. Missing bundled inputs are **Pending
measurement**; a missing explicitly configured file is **Results file
missing**. The startup log prints input paths for the operator; the page
shows only safe input labels. The dashboard does not run a benchmark.
For an organization-only preview routed by a private proxy, set
`HOST=0.0.0.0 PORT=8765 python3 dashboard/serve.py`.
`RESULTS_PATH` sets the export location; `--host`, `--port` and
`--results` override their corresponding environment variables.
The dashboard itself does not provide authentication or TLS; do not
expose it directly to the public internet.

The measured export is a JSON object with these fields:

| Field | Meaning |
| --- | --- |
| `scenario` | String describing the shared workload, request timing boundaries, and proxy conditions. |
| `source.environment` | String describing where the run took place (e.g. loopback fixture vs. real proxy app). |
| `source.measured_at` | String containing the measurement timestamp, preferably ISO 8601. |
| `source.command` | String containing the command used to produce the data. Use a reproducible command without secrets. |
| `source.scope` | `both` (default), `before`, or `after`: which run or runs the source describes. |
| `before`, `after` | Objects with `label` (string identifying the baseline or candidate client revision) and the following fields. |
| `before.samples`, `after.samples` | Non-negative integer counts of successful requests used to compute the percentiles. |
| `before.failures`, `after.failures` | Non-negative integer counts of failed requests. Each revision must have at least one success or failure. |
| `p50_ms`, `p95_ms`, `p99_ms` in each revision | Required success-latency percentiles in milliseconds, as finite non-negative numbers in ascending order. Set all three to `null` when the run had no successes. |
| `errors` in each revision (optional) | Object mapping error categories to positive integer counts that sum to `failures`. Omit if the breakdown was not recorded. |
| `max_recovery_ms` (recorded flap export) | Non-negative integer maximum observed time in milliseconds from proxy restart to the start of a later successful request. |

Report the same metric and workload for both revisions; the labels
identify what actually changed rather than assuming the candidate is faster.
The failure rate is `failures / (samples + failures)`; its signed change
is in percentage points. If documented error breakdowns differ, the dashboard
compares the union of categories and leaves unreported counts blank.
Refreshing an unchanged measured export in the same browser tab shows
when it was last checked.

The attached [steady](dashboard/data/proxy-latency-steady.json) and
[flap](dashboard/data/proxy-latency-flap.json) exports are stored unchanged.
For these exports, an integer `errors` is used as `failures`; it is not
a category breakdown. The [benchmark source](dashboard/data/bench-main.rs)
counted all errors together, including client-side rejections, so separate
fail-fast counts are unavailable. Percentiles are medians of five per-trial
percentiles; successful and failed requests are summed across trials.
Each export lists the recorded invocation; see the benchmark source and
[recorded trial summaries](dashboard/data/raw-samples.jsonl). For Mac
configuration, see the [BaoLianDeng setup guide (PR #4)](https://github.com/lilaclilac09/resilient-agent-client/pull/4).

To regenerate the two exports from the recorded trials using the
[export helper](dashboard/data/make_export.py), supply an existing output
directory, for example:

```sh
python3 dashboard/data/make_export.py dashboard/data/raw-samples.jsonl dashboard/data b966dbb 86d382a --measured-at 2026-11-20T07:09:32+00:00
python3 dashboard/serve.py --snapshot dashboard/proxy-latency-offline.html
```

Run the dashboard HTTP smoke checks with `python3 -B -m unittest discover -s dashboard`.

## Status

### Fetch response framing check

Run `bash harness/check-fetch-framing.sh` (Rust/Cargo required). This uses only
local loopback servers, including a CONNECT proxy, and prints `PASS: <case>`
for each of nine cases: chunked bodies with extensions/trailers and connection
reuse, close-delimited bodies, Content-Length, chunked through the proxy,
body-size limits, empty bodies, malformed/truncated responses, HEAD/204/304,
and the real MCP binary fetching chunked HTTPS over CONNECT via stdio. The
MCP case generates a throwaway CA and localhost certificate, trusts that CA
using the existing `AGENT_FETCH_CA_FILE` option, and sets `AGENT_FETCH_PROXY`
to an explicit `http://` loopback proxy; TLS verification remains enabled.
Any failure prints `FAIL: <case>` and exits nonzero. The MCP `resilient_fetch`
tool uses this same client decoder for HTTP and HTTPS.

All four modules are implemented and composed in `crates/agent-client`
(one `Client` shared by every agent in a process, optionally through a
local HTTP proxy such as mihomo via `HTTPS_PROXY`). `cargo test
--workspace`: 66 tests, loopback fixtures only.

Measured 2026-11-19:

- `bash harness/run-trip-test.sh 30` (proxy flap every 5 s): 5 trips,
  130 requests rejected while Open, 96/122 attempts succeeded, FD
  10 → 11 max → 11 final, final state Closed.
- `cargo run --release -p multi-agent-proxy -- 24 20 2000` (24 agents,
  one shared client, loopback CONNECT proxy killed 6 times): peak 8
  sockets per origin (cap 8), 65 retry attempts (ceiling 150), 6,641 local
  rejections while Open, recovery 618 ms after the proxy returned,
  process FDs 8 → 8.

- `harness/mihomo/run-mihomo-e2e.sh` (real mihomo v1.19.34, loopback):
  8 agents made 1,960 certificate-validated HTTPS requests through
  `mixed-port` with 0 errors via the raw pool and 2,017 via the public
  `Client::get("https://…")` API (keep-alive TLS: 9 sockets); an
  independent client on the HTTP port stayed connected; `examples/fetch.rs`
  worked as a separate process; untrusted CA and wrong name rejected.

- `agent-fetch-mcp` (stdio MCP server for Cursor and other IDEs) through
  the same real mihomo: 80/80 concurrent verified HTTPS tool calls OK.

Docs: [SPEC](docs/SPEC.md) · [provenance and references](docs/PROVENANCE.md)
· [multi-agent behind mihomo](docs/MIHOMO.md)
· [RSI / reinforcement](docs/RSI-REINFORCEMENT.md)
· [Cursor / MCP integration](docs/CURSOR.md)
· [BaoLianDeng (macOS)](docs/BAOLIANDENG.md)

## Future research directions

- How to solve the multi-concurrency problem locally: on-device / local
  mitigation for coding agents under high concurrency, so the client
  degrades gracefully without depending on the server or the network path.
- The same resilience patterns (bounded pools, retry budgets, circuit
  breakers, traffic isolation) are candidates for self-custodial local
  tooling later.
