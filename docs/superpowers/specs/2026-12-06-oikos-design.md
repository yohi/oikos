# Oikos — initial design decision record

Initial date: 2026-12-06 (JST) | Decision update: 2026-12-07 (JST) | R0.1.2

This record consolidates the initial Japanese brainstorming draft and subsequent owner decisions into an English historical rationale. [SPEC.md](../../../SPEC.md) is the technical source of truth; this record does not duplicate its contracts. The original draft was a static OSS investigation, not an execution test. No upstream packages have been installed or audited end to end.

## Intent

The experiment asks whether AI-assisted strategies could help offset AI provider subscription costs. The owner chose a small JPY 10,000 experimental budget and explicitly selected simulation first. The initial deliverable is the simulator, not a trading account or a profit-generating system. Use existing compute and permitted inference capacity; measure their incremental and opportunity costs. Earning JPY 6,000 monthly from JPY 10,000 would require 60% monthly simple return, not a reasonable expectation or requirement. A no-edge finding is a valid outcome.

## Prior art and evidence (static research)

| Candidate | Relevant evidence | Disposition |
| --- | --- | --- |
| bitbank-lab-cli [S1–S4] | MIT, Node 22+, public data, private/trade and local paper features, machine-readable output, dry-run and no automatic order POST retry | Selected as first feasibility candidate; beta, simple fills and persistence need verification. Private commands are excluded. |
| bitbank-lab-mcp [S5] | Analysis tools and separation of preview/confirmation | Optional public analysis only; no direct model order path. |
| CCXT [S6–S7] | MIT, bitbank adapter, OHLCV/order/trade capabilities; inspected order parser did not expose clientOrderId | Conditional thin adapter; unified API does not guarantee exchange-specific behavior. |
| python-bitbankcc [S8] | Official Python public/private client | Alternative to CCXT for necessary exchange-specific features, not a duplicate adapter. |
| Freqtrade [S9–S12] | GPL-3.0, backtest, dry-run, strategy/optimization/UI, lookahead and recursive analysis | Methodological reference; official spot list did not include bitbank or GMO Coin. License implications must be considered before code reuse. |
| FreqAI [S13] | Adaptive ML extension | Deferred to avoid training and overfitting cost. |
| TradingAgents [S14–S16] | Structured outputs, model configuration and multi-agent debates | Reference for proposal logging only; repeated LLM debate conflicts with the budget. |
| Hummingbot [S17] | Exchange connectors, V2 strategies, order-book trading | Too much infrastructure for initial low-frequency single-pair study; domestic connector not verified. |
| NautilusTrader [S18–S19] | Event-driven execution, reconciliation and recovery | Design reference if complexity grows; domestic adapter not verified. |
| Jesse [S20] | OSS core; separately distributed live/paper components | Not the preferred fully reusable solution; verify plugin terms before adoption. |
| FinRL [S21] | Reinforcement learning research framework | Deferred; compare simple baselines first. |

Domestic exchange assessment: bitbank has unauthenticated market endpoints and published SDKs [S22], making it the first paper candidate. GMO Coin provides public/private APIs [S23] and remains an alternative, not an initial integration. General individual cash-equity order API suitability and SBI VC Trade's public spot order API were not established in the earlier research [S24]. Existing financial accounts are not in scope. Actual current minimum sizes, fees, data retention, execution fidelity, installed versions and compatibility are still unverified.

## Approaches considered

### A. CLI-first — original selection

Use the existing bitbank CLI where its contracts match the evaluation modes. Add a small deterministic coordinator, strategy selector, guard, journal and comparative reporting. This reduces time to the first paper result. The key drawback is the simplified upstream fill model and potential inability to inject historical observations. Use conservative accounting and a reproducible simulator where the CLI cannot support it. Never label approximate fills as live execution.

### B. Thin engine with CCXT or official SDK — originally conditional fallback

Control simulated clock, fills, independent portfolios and persistence directly. More engineering and verification burden, but useful for historical replay or when CLI paper semantics cannot meet the specification. Reuse only the minimum exchange adapter; do not implement two equivalent SDK layers.

### C. Extend Freqtrade — deferred

Mature execution and backtest engine, but domestic exchange compatibility and license implications must first be established. A proof of compatibility would be needed before choosing this path. Current evidence does not justify that effort for the first simulation.

The owner accepted A and the simulation-first direction on 2026-12-06. A does not mean blindly reusing CLI paper fills for every evaluation mode: the historical modes need an independent simulated clock and may require the B-style narrow simulator. The subsequent feasibility disposition supersedes this provisional backend selection.

## Design decisions and unresolved items

- Deterministic engine handles frequent market work; bounded model output only selects from predeclared strategies. Multi-agent debates, autonomous source rewrites, memory-framework integration and elaborate dashboards are deferred.
- Compare against CASH, HOLD and FIXED rather than treating any positive paper return as proof of AI value. Evaluate cost-adjusted differences and time-causal results.
- Choose a single public JPY spot market only after verifying instrument rules and dataset suitability. Strategy definitions, thresholds, dependency versions, data retention and the inference route are not yet selected or runtime-tested.
- Separate backtest, chronological replay and forward paper. A provider or model may not support unattended inference under its terms; deterministic evaluation remains usable without that provider.
- Real-money operation is explicitly excluded from this initial product. Any later proposal needs separately approved account separation, spot-only permissions, loss-bound analysis, external order attribution/reconciliation, unknown-order handling, cancellation and recovery. No existing account is to be accessed.

## Evidence and limits

The source references below are the prior brainstorming investigation's public references (2026-12-06). They point to mutable documents/branches and are not dependency locks. A source reference establishes neither runtime compatibility nor the profitability of a strategy.

- S1 [bitbank-lab-cli](https://github.com/bitbankinc/bitbank-lab-cli)
- S2 [Botter runbook](https://github.com/bitbankinc/bitbank-lab-cli/blob/main/docs/botter-runbook.md)
- S3 [Command conventions](https://github.com/bitbankinc/bitbank-lab-cli/blob/main/.claude/rules/commands.md)
- S4 [Machine output/state conventions](https://github.com/bitbankinc/bitbank-lab-cli/blob/main/skills/_shared/references/cli-conventions.md)
- S5 [bitbank MCP confirmation contract](https://github.com/bitbankinc/bitbank-lab-mcp/blob/main/docs/private-api.md)
- S6 [CCXT exchange list](https://docs.ccxt.com/docs/exchange-markets)
- S7 [CCXT bitbank source](https://github.com/ccxt/ccxt/blob/master/python/ccxt/bitbank.py)
- S8 [python-bitbankcc](https://github.com/bitbankinc/python-bitbankcc)
- S9 [Freqtrade](https://www.freqtrade.io/en/stable/)
- S10 [Backtesting](https://www.freqtrade.io/en/stable/backtesting/)
- S11 [Lookahead analysis](https://www.freqtrade.io/en/latest/lookahead-analysis/)
- S12 [Recursive analysis](https://www.freqtrade.io/en/stable/recursive-analysis/)
- S13 [FreqAI](https://www.freqtrade.io/en/stable/freqai/)
- S14 [TradingAgents](https://github.com/TauricResearch/TradingAgents)
- S15 [TradingAgents graph](https://github.com/TauricResearch/TradingAgents/blob/main/tradingagents/graph/setup.py)
- S16 [TradingAgents configuration](https://github.com/TauricResearch/TradingAgents/blob/main/tradingagents/default_config.py)
- S17 [Hummingbot connectors](https://hummingbot.org/connectors/clob/)
- S18 [NautilusTrader integrations](https://nautilustrader.io/docs/latest/integrations/)
- S19 [NautilusTrader reconciliation](https://nautilustrader.io/docs/latest/concepts/execution/reconciliation/)
- S20 [Jesse exchange FAQ](https://jesse.trade/help/faq/my-exchange-isnt-supported-can-i-code-it-myself)
- S21 [FinRL](https://finrl.ai/)
- S22 [bitbank official API](https://github.com/bitbankinc/bitbank-api-docs)
- S23 [GMO Coin API](https://api.coin.z.com/docs/)
- S24 [SBI VC Trade FAQ](https://www.sbivc.co.jp/faqs/content/5c0nv5540jm3)

## Feasibility disposition and accepted Hybrid decision

PR #1 was merged at [8687683e54a1](https://github.com/yohi/oikos/commit/8687683e54a1b5d0af0689e66fa8bcc7545d021b). The review identified F-001 (paper backend and state ownership) as an implementation blocker, not a document defect. The owner authorized limited feasibility, then accepted Hybrid and authorized this documentation-only update and plan.

The assessed release was [v0.7.0](https://github.com/bitbankinc/bitbank-lab-cli/releases/tag/v0.7.0), source [ea8eea5a0036d594b7b075486390327d92296641](https://github.com/bitbankinc/bitbank-lab-cli/commit/ea8eea5a0036d594b7b075486390327d92296641). The following is the preceding feasibility report, not a new execution by this documentation task.

| ID | Evidence and limitation | Disposition |
| --- | --- | --- |
| FV-01 | Release tag and source match; package not retrieved | Source pinned; artifact/runtime identity open |
| FV-02 | Public HTTP paths inspected; DNS blocked execution | Public adapter qualification outstanding |
| FV-03 | State path override and file locks; runtime not run | Upstream portfolio state excluded |
| FV-04 | Internal injection hooks, no equivalent CLI inputs; wall time and random IDs | Upstream paper unsuitable for deterministic replay |
| FV-05 | Last-price full market fills, candle-cross full limit fills, Number and EPS; reported 2/2 helper blobs and 11/11 isolated assertions | Independent Decimal simulator; not a full CLI test |
| FV-06 | Lock, temporary file, sync and rename inspected; crash/restart not run | One SQLite authority; test Oikos recovery |
| FV-07 | Shared public/private API host; network namespace creation denied | Method/path enforcement proof gates public data |

Fixed-source evidence: [paper handlers](https://github.com/bitbankinc/bitbank-lab-cli/blob/ea8eea5a0036d594b7b075486390327d92296641/cli/commands/paper-handlers.ts), [spot execution](https://github.com/bitbankinc/bitbank-lab-cli/blob/ea8eea5a0036d594b7b075486390327d92296641/cli/commands/paper/create-order.ts#L174-L253), [limit fills](https://github.com/bitbankinc/bitbank-lab-cli/blob/ea8eea5a0036d594b7b075486390327d92296641/cli/paper-fill.ts#L236-L294), [precision](https://github.com/bitbankinc/bitbank-lab-cli/blob/ea8eea5a0036d594b7b075486390327d92296641/cli/paper-precision.ts), [state](https://github.com/bitbankinc/bitbank-lab-cli/blob/ea8eea5a0036d594b7b075486390327d92296641/cli/paper-state.ts), [locking](https://github.com/bitbankinc/bitbank-lab-cli/blob/ea8eea5a0036d594b7b075486390327d92296641/cli/paper-state-mutate.ts), [HTTP](https://github.com/bitbankinc/bitbank-lab-cli/blob/ea8eea5a0036d594b7b075486390327d92296641/cli/http.ts).

Hybrid retains a narrow public-data adapter boundary; Oikos owns virtual execution and clock and SQLite owns virtual state. F-001's architecture decision is resolved by owner acceptance; runtime verification remains incomplete. No additional CLI paper qualification is necessary. Unexecuted checks are neither passed nor failed. The helper tests reported previously are not independently reproduced here.

### Public adapter selection update (2026-12-29)

The Task 4 implementation uses Python standard-library HTTPS rather than installing or invoking `bitbank-lab-cli`. The request allowlist and supported response schemas are pinned to the official `bitbankinc/bitbank-api-docs` commit [`a57bd5e7e0460b73baefa22082b892bfb33b4afd`](https://github.com/bitbankinc/bitbank-api-docs/commit/a57bd5e7e0460b73baefa22082b892bfb33b4afd), inspected read-only on 2026-12-29. This documents the chosen adapter surface only; it does not verify deployment artifacts, a network boundary, live connectivity, or current trading rules. Mock Transport is offline-only. The real HTTPS transport remains disabled unless independent egress proof is supplied, and incomplete fee/precision/minimum rules must produce no trade.

## Checkpoint

The [implementation plan](../plans/2026-12-07-oikos-implementation.md) separates historical MVP, gated public adapter, optional AI and evaluation. Public connectivity and isolation, actual exchange rules, product recovery and accounting remain unverified. No implementation, install, external experiment, account, inference, CI change, merge or automatic next task is authorized.
