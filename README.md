# Oikos

[日本語](README.ja.md)

A token-efficient, simulation-first autonomous trading research framework for investigating whether AI-assisted strategies can offset AI agent operating costs.

Oikos compares AI-assisted strategy selection against deterministic baselines under the same market conditions, without risking real funds.

> [!IMPORTANT]
> Design stage only. No runnable trading engine, CI, or release is available yet. The initial product is simulation-only; paper profits are not income. This is research software, not investment advice.

## Planned capabilities

- Historical backtesting, chronological market replay, and forward paper trading.
- Independent virtual portfolios starting at JPY 10,000 each.
- Low-frequency, budgeted LLM strategy selection with deterministic execution and risk controls.
- Comparable performance, transaction costs, inference usage, and operational costs.

## How it works

Public market data feeds a deterministic strategy engine and simulator. An optional LLM proposes a strategy from a fixed catalog; the engine validates the proposal and applies simulation rules. No exchange credentials or private trading API are required.

## Documentation

| I want to... | Start here |
| --- | --- |
| Understand the technical requirements | [Specification](SPEC.md) |
| Understand the OSS selection and design rationale | [Design record](docs/superpowers/specs/2026-12-06-oikos-design.md) |
| Work on the repository with an AI agent | [Agent instructions](AGENTS.md) |

## Development status

The initial design is under owner review. There is no installation or execution procedure yet. Implementation and dependency selection require a separate authorization.

## License

See [LICENSE](LICENSE).
