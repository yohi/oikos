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

A public-data adapter (bitbank-lab-cli is the first candidate) feeds Oikos's deterministic simulator. SQLite owns all virtual state. An optional LLM proposes a strategy from a fixed catalog; the engine validates the proposal and applies simulation rules. No exchange credentials or private trading API are required.

## Documentation

| I want to... | Start here |
| --- | --- |
| Understand the technical requirements | [Specification](SPEC.md) |
| Understand the OSS selection and design rationale | [Design record](docs/superpowers/specs/2026-12-06-oikos-design.md) |
| Understand the implementation sequence | [Implementation plan](docs/superpowers/plans/2026-12-07-oikos-implementation.md) |
| Work on the repository with an AI agent | [Agent instructions](AGENTS.md) |

## Development status

The initial design and Hybrid architecture have been accepted. The implementation plan is documented for review. There is no installation or execution procedure yet. Product implementation and external execution require separate authorization.

## License

See [LICENSE](LICENSE).
