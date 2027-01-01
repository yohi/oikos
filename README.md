# Oikos

[日本語](README.ja.md)

A token-efficient, simulation-first research framework for comparing AI-assisted strategy selection with deterministic baselines.

Oikos runs fixed synthetic historical data through an offline virtual portfolio simulator. Phase P adds an offline Mock forward loop and a fail-closed public-data adapter based on the official bitbank API schema. The activation work adds a restricted Unix-socket broker, a Bubblewrap-isolated observation worker, runtime-bound owner approval wiring, and a storage guard. A controlled local transport E2E exercises the PUBLIC source path without external requests. HTTPS operations run in tracked one-shot child processes that the launcher can terminate and reap at the absolute deadline.

> [!IMPORTANT]
> Historical simulation and Mock forward tests are offline. One owner-approved bounded bitbank BTC/JPY smoke observation succeeded; one approved one-hour Collection Session has collected public data. `collect --public` requires a separate finite session approval and runtime-bound approval for every run. `paper --public` (virtual orders only) is implemented and verified with controlled transports, has not been run against a market, and requires its own owner approval; any other `paper` invocation stays blocked. Local integration tests use controlled transports only. No orders, funds, or LLM are used. Synthetic results do not establish real-market profitability. This is research software, not investment advice.

## Quick start

Requires Python 3.12+; no third-party packages are needed.

```bash
python3 -m oikos backtest \
  --data tests/fixtures/market.json \
  --policy tests/fixtures/policy.json \
  --db oikos-backtest.sqlite3 \
  --run-id fixture-backtest
```

See [Getting started](docs/getting-started.md) for replay, reporting, pause and resume.

## Features

- Offline BACKTEST and REPLAY over the same deterministic engine.
- Independent virtual portfolios starting at JPY 10,000 each.
- CASH, HOLD and FIXED_V1 comparisons; AI_SELECT is `NOT_RUN` without a proposal.
- SQLite-authoritative balances, reservations, order lifecycle and checkpoints.
- Deterministic JSON reporting with explicit synthetic cost assumptions.
- Mock forward processing through the same Engine, Broker, SQLite ledger and checkpoints.
- Frozen Dataset export and REPLAY with matching economic results.
- Fixed public-request mapping and official response-schema normalization; public HTTPS is owner-approval-gated with a killable request process.
- Offline evaluation of recorded public observations and owner-gated Public Paper behind verified bitbank rules, two Owner-approved simulation assumptions (minimum notional, rounding) and a market-state gate; FIXED_V1 is not evaluated for lack of verified candles.
- Restricted length-framed Unix-socket broker and finite Bubblewrap Mock E2E; `observe --public` is a fail-closed command, not a live-network authorization.
- Bounded Mock Observation and a controlled PUBLIC-mode local E2E through the isolated worker, with raw-payload provenance and a digested run manifest; DNS/HTTPS process termination is tested locally, without external connectivity claims.
- Finite foreground Collection Sessions composed from existing bounded runs, with aggregate approval, attempt/deadline/storage limits, and a digested session manifest.

## How it works

Frozen, labelled synthetic observations feed Oikos's causal clock and deterministic simulator. SQLite owns virtual state. Each comparison group is isolated. Mock forward tests use injected offline fixtures. A Python standard-library HTTPS transport uses verified TLS, fixed requests, no proxies or redirects, and a tracked child process so DNS, connection, handshake and body-read work can be stopped by the launcher. One bounded public smoke observation and one one-hour collection succeeded; sustained availability and the exchange's actual minimum notional and rounding remain unverified (Public Paper uses approved assumptions for them).

## Documentation

| I want to... | Start here |
| --- | --- |
| Run the Historical MVP | [Getting started](docs/getting-started.md) |
| Evaluate recorded public data or plan a Public Paper run | [Public Paper](docs/getting-started.md#recorded-public-data-and-public-paper) |
| Understand the technical requirements | [Specification](SPEC.md) |
| Understand the OSS selection and design rationale | [Design record](docs/superpowers/specs/2026-12-06-oikos-design.md) |
| Understand the implementation sequence | [Implementation plan](docs/superpowers/plans/2026-12-07-oikos-implementation.md) |
| Work on the repository with an AI agent | [Agent instructions](AGENTS.md) |

## Development status

Phase H Historical MVP, Phase P's Mock Forward E2E, Bubblewrap-isolated local Mock Observation, and finite Collection Session support are implemented for offline/control-transport validation. `observe --mock` and `collect --mock` remain offline. One bounded `observe --public` smoke succeeded with exact terminal owner approval; One one-hour `collect --public` session ran under separate approval (59 complete runs; session INCOMPLETE because the remaining time was too short for another run). Public Paper and recorded public evaluation are implemented; no real-market paper run has been made. AI Strategist and real-market evaluation are not implemented.

## License

See [LICENSE](LICENSE).
