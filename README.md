# Oikos

[日本語](README.ja.md)

A token-efficient, simulation-first research framework for comparing AI-assisted strategy selection with deterministic baselines.

Oikos runs fixed synthetic historical data through an offline virtual portfolio simulator. Phase P adds an offline Mock forward loop and a fail-closed public-data adapter based on the official bitbank API schema. The activation work adds a restricted Unix-socket broker, a Bubblewrap-isolated local Mock E2E, and a storage guard. Real public requests remain disabled pending a complete runtime-boundary proof, current instrument rules, and explicit owner approval.

> [!IMPORTANT]
> Historical simulation and Mock forward tests are offline. The standard-library HTTPS transport refuses to open a socket without independent egress proof; `paper` remains blocked. The Bubblewrap integration uses only a local Mock broker. No real market requests, orders, funds, or LLM are used. Synthetic results do not establish real-market profitability. This is research software, not investment advice.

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
- Fixed public-request mapping and official response-schema normalization; public transport remains fail-closed without independent egress proof and complete trading rules.
- Restricted length-framed Unix-socket broker and finite Bubblewrap Mock E2E; no live activation command is provided.
- Bounded Mock Observation through the isolated worker, with raw-payload provenance and a digested run manifest; public observation remains blocked.

## How it works

Frozen, labelled synthetic observations feed Oikos's causal clock and deterministic simulator. SQLite owns virtual state. Each comparison group is isolated. Mock forward tests use injected offline fixtures. A Python standard-library HTTPS transport is present, but cannot open a socket unless both its policy and an independent egress guard are verified; those proofs and current trading rules are not available in this build.

## Documentation

| I want to... | Start here |
| --- | --- |
| Run the Historical MVP | [Getting started](docs/getting-started.md) |
| Understand the technical requirements | [Specification](SPEC.md) |
| Understand the OSS selection and design rationale | [Design record](docs/superpowers/specs/2026-12-06-oikos-design.md) |
| Understand the implementation sequence | [Implementation plan](docs/superpowers/plans/2026-12-07-oikos-implementation.md) |
| Work on the repository with an AI agent | [Agent instructions](AGENTS.md) |

## Development status

Phase H Historical MVP, Phase P's Mock Forward E2E, and Bubblewrap-isolated local Mock Forward and Mock Observation E2Es are implemented for offline data. The `observe` command requires `--mock`; public network activation remains blocked pending full boundary verification and explicit Human Owner approval. Public Paper additionally requires complete current instrument rules. AI Strategist and real-market evaluation are not implemented.

## License

See [LICENSE](LICENSE).
