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
rules or evidence of real-market profitability.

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
- No exchange adapter, public/private API, real order, external dependency or
  LLM inference is used.
- Fee, rounding, spread, slippage and liquidity are explicit synthetic
  assumptions. Actual exchange rules and real-market profitability are
  unverified.
- Actual subscription funding is always JPY 0 in this simulation.

See [SPEC.md](../SPEC.md) for the normative technical requirements.

## Forward paper status

The `paper` CLI is present only as a fail-closed gate. It currently exits with
`PAPER_BLOCKED` before opening a database or making a request:

```bash
python3 -m oikos paper \
  --policy tests/fixtures/policy.json \
  --db oikos-paper.sqlite3 \
  --run-id paper-example \
  --max-polls 1
```

This is expected. The Python standard-library HTTPS transport and official
response-schema normalizer exist, but no independent egress boundary was proven.
The `PaperLoop` can be exercised with an offline Mock Transport in the test
suite; this is not a live market-data connection. Do not treat the CLI as a
verified public forward-paper run. No current exchange fees, minimums, or
precision are asserted.

The public policy maps only fixed BTC/JPY paths documented at the pinned
official API-spec commit. A mock response is not evidence of live connectivity
or network isolation. Historical BACKTEST and REPLAY remain available offline;
their synthetic rules are not current or historical bitbank rules.

## Activation boundary and local E2E

The activation runtime is deliberately not a public-market runner. The bounded
`oikos.public_broker` process independently validates typed operations and
uses a private Unix socket. Its current HTTPS transport has no egress guard, so
it returns `PAPER_BLOCKED` before opening a network socket. The `paper` command
also remains blocked and does not create or open its requested database.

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
mkdir -m 700 observations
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

Current exchange fees, quantity/price increments, minimum and maximum order
sizes, and effective dates remain UNKNOWN. The official candle timestamp
boundary is not established by the pinned schema, so candlestick normalization
returns `NO_TRADE`; it does not infer that a candle is confirmed. Public
Observation requires runtime-matched boundary evidence and exact terminal owner
authorization for the host/path/method and finite limits before any market
request. Public Observation does not require trading rules. Public Paper
remains blocked and additionally requires verified current rules, confirmed
market state, fresh data, and a healthy reconciled ledger.

## Public Observation status

The PUBLIC source path is exercised locally with the real Bubblewrap worker,
dedicated Unix socket, Runtime Guard, budget, adapter, storage and Manifest,
using a controlled transport double. This makes no external request and is not
evidence of DNS, TLS, or bitbank connectivity. The HTTPS transport runs each
fixed request in a tracked one-shot child process. The launcher terminates and
reaps that process at the absolute deadline, on runtime invalidation, or during
interrupt cleanup; if graceful termination does not work it sends a forced
kill. Deadline time and cleanup/manifest persistence time are separate.

No external DNS, TLS, or exchange response has been checked. Do not run a live
smoke test until the Human Owner has reviewed the local evidence and explicitly
chooses to issue the exact terminal approval. `paper` remains `PAPER_BLOCKED`.

The bounded Public Observation command for a later, explicitly approved smoke
test is:

```bash
python3 -m oikos observe \
  --public \
  --run-id public-observation-smoke \
  --output-dir observations/public-observation-smoke \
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
HTTPS process before the worker and persists an `INCOMPLETE` manifest. External
connectivity and response correctness remain unverified until an owner-approved
run.
