# Getting started

Oikos Historical MVP runs entirely offline on a frozen synthetic fixture. It
uses only the Python standard library. Use Python 3.12 or later.

The repository was exercised with `python3 -m oikos` and the commands below.
Use a new database path and run ID for a new run; no reset command is provided.

## Run a backtest

```bash
python3 -m oikos backtest \
  --data tests/fixtures/market.json \
  --policy tests/fixtures/policy.json \
  --db oikos-backtest.sqlite3 \
  --run-id fixture-backtest
```

The command writes a JSON report to stdout. Errors go to stderr. The fixture,
rules, fees, liquidity and slippage are synthetic scenarios, not bitbank market
rules or evidence of real-market profitability. For recorded public data and
Public Paper see [below](#recorded-public-data-and-public-paper).

## Run chronological replay

```bash
python3 -m oikos replay \
  --data tests/fixtures/market.json \
  --policy tests/fixtures/policy.json \
  --db oikos-replay.sqlite3 \
  --run-id fixture-replay
```

Backtest and replay use the same offline engine and execution model. Their
identity metadata differs by mode and run ID; their economic results match for
the same fixture and policy.

## Re-open a report or pause/resume a run

```bash
python3 -m oikos report --db oikos-backtest.sqlite3 --run-id fixture-backtest
python3 -m oikos pause --db oikos-backtest.sqlite3 --run-id fixture-backtest
python3 -m oikos resume --db oikos-backtest.sqlite3 --run-id fixture-backtest
```

Pause is durable. Whether open virtual orders are canceled and their unused
reservations released depends on the policy's `cancel_on_pause` setting. When
it is `false`, orders remain open and reservations are retained; when `true`,
`Ledger.set_state` cancels open orders and releases their reservations. Resume
only clears a manual pause; a halted or inconsistent run cannot be resumed
through this command. Re-running backtest/replay with the same run, policy and
frozen dataset safely reopens the existing SQLite ledger.

## Scope and limitations

- Each of CASH, HOLD, FIXED and AI_SELECT has its own initial virtual JPY 10,000.
- CASH, HOLD and FIXED_V1 are evaluated offline. AI_SELECT is `NOT_RUN` because
  no proposal was provided; it has no fabricated performance metrics.
- The Historical MVP uses no exchange adapter, public/private API, real order,
  external dependency or LLM inference.
- Fee, rounding, spread, slippage and liquidity are explicit synthetic
  assumptions. Actual exchange rules and real-market profitability are
  unverified.
- Actual subscription funding is always JPY 0 in this simulation.

See [SPEC.md](../SPEC.md) for the normative technical requirements.

## Recorded public data and Public Paper

Recorded evaluation replays observations that were already collected. It is not
a forward paper result. Public Paper trades virtually while an approved, finite
session collects. Neither places real orders or uses funds.

The bitbank BTC/JPY rules are listed by status in
[SPEC.md](../SPEC.md#recorded-public-evaluation-and-public-paper). A minimum
notional of JPY 1 and rounding to JPY 1 against the virtual portfolio are
Owner-approved assumptions, not confirmed exchange rules. The policy is
`policies/bitbank-btc_jpy-public.json`. The rule confirmation expires seven days
after 2027-01-01T18:30Z for live starts; re-verify the sources and update the
record and policy together.

Offline evaluation of a recorded session (no network). Output files must be new;
the source directory is never modified:

```bash
P=policies/bitbank-btc_jpy-public.json
S=observations/public-collection-1h
E=evaluation/public-collection-1h

# Verify only
python3 -m oikos recorded --session $S --policy $P

# Export, then evaluate offline
python3 -m oikos recorded --session $S --policy $P \
  --output $E/dataset.json --lineage $E/lineage.json
python3 -m oikos replay --data $E/dataset.json --policy $P \
  --db $E/eval.sqlite3 --run-id recorded-1h

# Regenerate the report
python3 -m oikos report --db $E/eval.sqlite3 --run-id recorded-1h \
  --lineage $E/lineage.json

# Reconcile the ledger
python3 -m oikos reconcile --db $E/eval.sqlite3 --run-id recorded-1h
```

Data collected before the rules were confirmed is labelled
`CONDITIONAL_SIMULATION`. The first depth of a session is excluded because no
earlier market state exists. CASH and HOLD are evaluated, FIXED_V1 is
`NOT_EVALUATED` (no verified candles) and AI_SELECT is `NOT_RUN`.

### Public Paper run (requires a separate Owner decision)

This command has **not** been run against a market. It shows the session limits,
rules and ledger, states that virtual orders will be simulated, and requires the
exact confirmation in the controlling terminal. Use new IDs and paths each time.

```bash
test -d observations || mkdir -m 700 observations
TMPDIR=/tmp /usr/bin/python3 -m oikos paper --public \
  --policy policies/bitbank-btc_jpy-public.json \
  --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001 \
  --session-id public-paper-001 \
  --output-dir observations/public-paper-001 \
  --max-duration-seconds 600 \
  --max-runs 5 \
  --max-requests 15
```

Without `--public`, `paper` still exits with `PAPER_BLOCKED`. To stop, press
Ctrl-C in the same terminal. The running process owns the ledger, so pause only
after it has exited; a paused or halted run cannot start:

```bash
python3 -m oikos pause --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001
python3 -m oikos reconcile --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001
python3 -m oikos report --db evaluation/public-paper-001/paper.sqlite3 \
  --run-id public-paper-001
```

A market-state hiccup or missed run can open a gap above 120 seconds, which halts
the run durably. Do not delete or reset the database; start a new run ID after
reviewing the halt reason.

## Activation boundary and local E2E

The activation runtime is deliberately not a public-market runner. The bounded
`oikos.public_broker` process independently validates typed operations and
uses a private Unix socket. Its current HTTPS transport has no egress guard, so
it returns `PAPER_BLOCKED` before opening a network socket. `paper` without
`--public` also remains blocked and does not create or open its database.

The full test suite includes host integration checks when Bubblewrap is
available: a local TCP/IPv6/UDP listener check plus the dedicated Unix socket,
a finite Mock Forward run inside Bubblewrap followed by Frozen Dataset export
and REPLAY, and a finite Mock Observation run through the real Bubblewrap
worker, Unix-socket Broker, adapter, storage, and Manifest. These use local
test transports only:

```bash
python3 -m unittest discover -s tests -p test_activation.py -v
```

The Bubblewrap child receives a read-only application tree, separate private
state and runtime directories, an isolated network namespace, and only the
dedicated broker socket. Runtime mounts must be explicit; do not bind `/`, the
user home, a full Linuxbrew tree, credentials, or host service sockets. If
Bubblewrap setup fails, the test fails; it does not run outside the sandbox.

`PaperLoop` checks the SQLite database and its WAL/SHM/Journal sidecars before
each poll, reserving space for a response. Defaults are 10 GiB minimum free
space and 1 GiB maximum measured ledger storage. This is a preflight guard, not
a hard quota for logs or exported datasets; dataset input/output retains its
existing 4 MiB limit. A guard failure attempts a durable data halt. If that
SQLite write fails, the process reports the failure and must not be restarted
automatically or resumed without reconciliation.

## Bounded Observation

The Observation CLI requires an explicit source: `--mock` for the offline Mock
path or `--public` for the guarded Public path. Public Observation additionally
requires exact terminal owner approval for the runtime and bounded request
profile; selecting `--public` alone does not authorize network access. This Mock
example does not make public HTTPS requests:

```bash
test -d observations || mkdir -m 700 observations
python3 -m oikos observe \
  --mock \
  --run-id mock-observation-example \
  --output-dir observations/mock-observation-example \
  --max-requests 3 \
  --max-duration-seconds 15
```

The output directory must not already exist, and its parent must already exist.
The command runs a fixed worker inside Bubblewrap, sends only allowlisted
operations through the local Unix-socket Broker, and writes raw payloads,
normalized data, provenance, and a digest-bearing Manifest. `--max-requests`
is capped at 10 and duration at 120 seconds. Without either `--mock` or
`--public`, the command fails closed before creating output. A Mock run is not
public-network approval or evidence of current exchange rules.

Each saved row binds the Broker's UTC receipt time and operation to the raw
payload digest, and records ingestion time separately. The Manifest is complete
only when the configured attempt budget, Broker and transport counts, operation
order, and payload receipts agree. Startup and worker shutdown are bounded; a
failed terminal Manifest write is reported rather than treated as completion.

Rule status is recorded in
[SPEC.md](../SPEC.md#recorded-public-evaluation-and-public-paper). The official candle timestamp
boundary is not established by the pinned schema, so candlestick normalization
returns `NO_TRADE`; it does not infer that a candle is confirmed. Public
Observation requires runtime-matched boundary evidence and exact terminal owner
authorization for the host/path/method and finite limits before any market
request. Public Observation does not require trading rules. Public Paper
additionally requires current verified rules (plus the two approved
assumptions), confirmed market state, fresh
data, and a healthy reconciled ledger.

## Public Observation status

The PUBLIC source path is exercised locally with the real Bubblewrap worker,
dedicated Unix socket, Runtime Guard, budget, adapter, storage and Manifest,
using a controlled transport double. This makes no external request and is not
evidence of DNS, TLS, or bitbank connectivity. The HTTPS transport runs each
fixed request in a tracked one-shot child process. The launcher terminates and
reaps that process at the absolute deadline, on runtime invalidation, or during
interrupt cleanup; if graceful termination does not work it sends a forced
kill. Deadline time and cleanup/manifest persistence time are separate.

One owner-approved smoke observation was completed on 2027-01-01 for bitbank
BTC/JPY: ticker, depth and circuit-break information; 3 attempts, 3 saved,
0 failed, COMPLETE. This is bounded evidence only, not a sustained-availability
or current trading-rules claim. Do not start another live run without a separate
Human Owner decision and exact terminal approval.

For a future, separately approved smoke, use a new run ID and output directory;
the original `observations/public-observation-smoke/` is existing evidence and
must not be reused or overwritten:

```bash
python3 -m oikos observe \
  --public \
  --run-id public-observation-followup \
  --output-dir observations/public-observation-followup \
  --max-requests 3 \
  --max-duration-seconds 120
```

Before any request, the trusted launcher displays the Runtime Identity, Run ID,
output path, target
`GET https://public.bitbank.cc:443`, the exact ticker/depth/circuit-break paths,
BTC/JPY pair, 3-request cap, 120-second deadline and 16 MiB storage cap before
accepting the matching terminal confirmation. The command never enables
orders, virtual orders, or LLM inference. Create the `observations` parent
directory first; an existing run directory is never overwritten. The limits
are at most 10 HTTP attempts, 120 seconds, and 16 MiB of run storage, with a
minimum 10 GiB free-space check. Ctrl-C or deadline expiry stops the active
HTTPS process before the worker and persists an `INCOMPLETE` manifest.

## Finite Collection Session

`collect` starts existing bounded Observation Runs sequentially in one finite
foreground session. It does not make any request unless `--public` is selected
and the Human Owner approves the exact session at the controlling terminal.
The supervisor keeps that session approval in memory only. Before each run, the
existing launcher binds a shorter approval to that run's actual Runtime
Identity. Restarting the supervisor never restores approval. `--mock` has no
fallback to Public, and controlled-transport tests never use external HTTPS.

An offline two-run example is:

```bash
test -d observations || mkdir -m 700 observations
TMPDIR=/tmp /usr/bin/python3 -m oikos collect \
  --mock \
  --session-id mock-collection-example \
  --output-dir observations/mock-collection-example \
  --interval-seconds 60 \
  --max-duration-seconds 180 \
  --max-runs 2 \
  --max-requests 6
```

Each run is limited to 3 HTTP attempts and 120 seconds. The session is limited
to 60-second spacing, 3,600 seconds, 60 runs, 180 attempts, 16 MiB of managed
storage, and 10 GiB minimum free space. The scheduler never overlaps runs or
starts catch-up bursts. A new run is not launched with less than 60 seconds
remaining in the session. Ctrl-C stops the foreground session; the active run
uses the existing network-process/worker cleanup and records terminal evidence.
An incomplete run or failed manifest stops the session.

A one-hour session was run with this command on 2027-01-02 JST (59 complete
runs; `observations/public-collection-1h/` is existing evidence and must not be
reused). Run another only after a separate Human Owner decision, with a new
session ID and output directory. Ensure the parent directory exists
and the destination does not already exist:

```bash
test -d observations || mkdir -m 700 observations
TMPDIR=/tmp /usr/bin/python3 -m oikos collect \
  --public \
  --session-id public-collection-1h \
  --output-dir observations/public-collection-1h \
  --interval-seconds 60 \
  --max-duration-seconds 3600 \
  --max-runs 60 \
  --max-requests 180
```

Before any network request, the trusted supervisor displays the session ID,
application/policy identities, destination, source, exact bitbank BTC/JPY GET
paths, interval, duration, run/attempt/storage limits, free-space requirement,
stop method, and absence of orders/inference. The Human Owner must type the
displayed session confirmation into that terminal. No terminal, refusal, typo,
or timeout means no request. During collection, press Ctrl-C in the same
foreground terminal to stop; do not start a second supervisor.

The output is `observations/public-collection-1h/session-manifest.json` plus
one existing-format run directory per started run under `runs/`. The session
manifest records profile and policy digests, run references/digests, actual
attempt and operation counts, gaps/failures, measured storage, terminal status
and reason. Only a session with all scheduled runs successful is complete; a
partial session is not a complete time series. `collect` never places virtual
orders.
