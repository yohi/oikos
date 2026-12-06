# Oikos technical specification

Revision: R0.1.1-PROPOSED | Date: 2026-12-06 (JST)

Status: design for Human Owner review. The CLI-first approach and simulation-first objective have been accepted in conversation; detailed thresholds and implementation remain unapproved. Requirements below define the proposed initial product, not observed implementation. This is the single normative technical specification once approved.

## 1. Purpose and scope

Oikos evaluates whether bounded AI-assisted strategy selection produces incremental economic value over deterministic baselines. The initial product MUST support historical backtesting, chronological market replay, and live-market paper trading with independent virtual JPY 10,000 portfolios. Real trading is not required for completion. Paper profits MUST NOT be represented as income or available subscription funding. A negative result, insufficient evidence, or failure to outperform a baseline is a valid research result. No return or capital preservation is promised.

The initial product MUST NOT contain a callable live broker, private exchange credentials, account access, deposits, withdrawals, transfers, borrowing, leverage, shorting, derivatives, or a paid inference fallback. No account creation or real funds are required. A potential future live product is outside this specification and needs new design, risk and owner authorization; a runtime flag MUST NOT enable it.

## 2. Architecture and dependency boundary

```mermaid
flowchart TD
    A[Historical or public market data] --> B[Normalized time-aware snapshots]
    B --> C[Deterministic features and event filter]
    C --> D[Strategy engine]
    C --> E[Bounded context builder]
    J[SQLite journal and metrics] --> E
    E --> F[Optional LLM strategist]
    F --> G[Strict proposal validator]
    G --> H[Shadow evaluation and approved policy]
    H --> D
    D --> I[Deterministic risk gate]
    I --> K[Paper broker only]
    K --> J
    J --> L[Read-only reports]
```

Use the CLI-first approach: pin bitbank-lab-cli for public market data and compatible paper operations. A wrapper MUST expose only explicit public/read and paper operations with fixed argument mappings, no shell interpolation, arbitrary endpoint, private command, or runtime reset. Treat upstream outputs as untrusted. A dependency that includes private commands is not an authorization to use them. The runtime must contain no exchange secrets or shared authenticated CLI profiles. Deny private API destinations/paths at a separate egress boundary; validate that separation rather than relying on CLI confirmation text. Offline modes disable network access. LLM runtime has no order tool, shell or write capability.

The CLI's market-price paper fills are a convenience, not a sufficient guarantee of realistic execution. If historical time injection, isolation, precision, replayability or conservative fill accounting cannot be achieved, retain the CLI for public data and use a thin deterministic simulator (CCXT or an official SDK only if necessary). Do not build a generic multi-exchange framework. Report the actual backend and model used for each run. All comparable groups use identical execution assumptions.

Proposed stack: Python 3.12+, pinned Node CLI where required, SQLite, a single scheduler, non-privileged local execution (container isolation proposed). No Docker socket or shared credentials. Prefer CLI or static report before an elaborate dashboard. Exact dependency versions, provider route, market pair, strategy parameters, retention and schedule remain builder proposals requiring approval where they affect evaluation or permissions.

## 3. Simulation modes and causality

| Mode | Input | Execution |
| --- | --- | --- |
| BACKTEST | Frozen historical dataset | Deterministic strategy and chronological simulated fills; no LLM required |
| REPLAY | Frozen historical event stream | Step through simulated clock; optional previously captured or bounded strategist proposals |
| PAPER | Unauthenticated current public data | Forward-only live observations and virtual fills |

Each run records mode, dataset or stream identity, instrument rules, data provenance, configuration digest, strategy version, simulator version and seed if applicable. Use UTC internally, JST only for presentation. Distinguish event time, availability time and ingestion time. Closed candles only for candle-based signals; at decision time t, no input with availability later than t. Orders cannot fill retrospectively on their triggering candle or earlier quote; use subsequent eligible data. Missing, stale, malformed, out-of-order or inconsistent data must halt new simulated orders until verified recovery. Do not silently interpolate unknown fills.

Historical LLM evaluation may leak memorized market outcomes even if prompts contain no future data. Label this limitation; do not claim a historical LLM result proves forward alpha. Record exact model and proposal inputs/outputs for reproducibility, and replay recorded proposals without requiring inference. Freeze calibration and evaluation splits and candidate catalog before measurement; use walk-forward or held-out evaluation, record rejected trials, avoid retrospective parameter changes. Compare across market regimes, and report sample limitations.

## 4. Portfolios, strategy and proposals

Each run has independent, nonnegative virtual cash and spot inventory per group, initialized exactly once with JPY 10,000. No top-ups, reset-to-hide-losses or cross-group transfers. All groups share the same available observations, instrument, fee schedule, execution model and evaluation window.

| Group | Behavior |
| --- | --- |
| CASH | Hold JPY |
| HOLD | Simulate a feasible initial spot purchase and hold; mark infeasible if minimum order prevents it |
| FIXED | Predeclared deterministic strategy |
| AI_SELECT | Same deterministic catalog, using validated AI selection proposals |

Use one JPY spot pair initially; BTC/JPY is an example, not a recommendation. Check minimum quantity, notional, increments, supported order types, market state and fees from sourced rules before evaluating feasibility. Missing rules produce NO_TRADE, not invented defaults. Define precise strategy parameters before evaluation. Prefer a small catalog of CASH, HOLD and a simple fixed strategy; additional momentum or mean-reversion rules require justified incremental value.

The model returns a strict, bounded object:

```json
{
  "schema_version": 1,
  "snapshot_id": "snapshot-001",
  "candidate_id": "CASH",
  "reason_codes": ["INSUFFICIENT_EVIDENCE"],
  "summary": "No new strategy proposed"
}
```

Reject unknown fields, types, candidate IDs, reason codes, oversized output, stale or mismatched snapshot, duplicate proposal and invalid encoding. summary is display-only. Allowlist candidate and reason enums and expiry in fixed configuration. No amount, price, executable source, URL, shell, risk limits or API path is accepted. Valid proposals enter shadow evaluation; activation follows an explicit owner-approved policy and catalog, not unilateral model code changes. No valid proposal means retain the last permitted strategy or safe HOLD/no new entry according to predeclared policy. Distinguish holding an existing position from allocating new funds.

## 5. Inference budget

Deterministic code performs continuous data collection, feature calculation, event detection, signal processing, risk checks, execution and daily reporting. No LLM for per-tick decisions. Proposed initial budget: one scheduled call per week plus up to two event-triggered calls per week, at most 13 calls per calendar month, approximate per-call visible input 2,000 and output 500 tokens, monthly visible target 32,500. These are proposal defaults, not proven usage or final owner-approved values. Apply separate weekly/monthly hard call and token counters once configured; reject calls that would exceed the reserved budget. Include retries, reasoning tokens and provider usage when observable; if actual usage cannot be bounded or measured, report UNKNOWN and suspend further calls when budget compliance cannot be established. No automatic model fallback or paid API consumption.

Use one explicitly permitted local or existing subscription inference route, subject to provider automation terms and quota. Missing route or exhausted budget does not prevent deterministic comparisons. Send only bounded numerical summaries, prior decision IDs and changes, never full histories or credentials. News collection is out of initial scope. Measure incremental CPU/electricity and opportunity cost; existing subscription usage is not economically free. Keep provider-specific data out of public logs.

## 6. Execution, accounting and persistence

Validate every order intent against allowlisted spot pair, fresh observations, price/quantity precision, minimum order, available cash or inventory, reserved amounts, fees, price/slippage bound, owner-approved per-order/exposure limits and persistent stop state. No negative cash or inventory, no borrowing. Reject infeasible small residuals; no fabricated fills. Use Decimal or scaled integers, explicit rounding and fee currency. Conservative execution must model bid/ask, fee schedule, slippage, limited liquidity, unfilled and partial orders as applicable. If only candles or ticker data exist, record explicit approximations and do not claim order-book fidelity. A crossed candle alone is not evidence of a full limit fill.

Each run/group has isolated state and a single writer. Initializer is separate from the running process; normal execution cannot reset portfolios. Persist intent before applying virtual orders. Internal intent IDs and fill IDs are unique within the run/group. Journal lifecycle: INTENT_RECORDED -> OPEN/REJECTED/UNKNOWN; OPEN -> PARTIAL/FILLED/CANCELED/UNKNOWN; PARTIAL -> FILLED/CANCELED/UNKNOWN. UNKNOWN blocks new orders until reconciliation; never infer a timeout was rejected or replay an uncertain side effect. Terminal states cannot regress. Cancellation does not reverse executed fills.

For the CLI-backed paper adapter, persisted CLI portfolio state is the operational balance source, and SQLite is the immutable intent/fill/evaluation journal; reconcile against recorded observations before progressing. For an independent simulator, SQLite fill ledger is the balance source. Do not independently advance two sources of truth. Persist fees, reservations, fills and identity; on restart reconcile any unfinished intents and stop on mismatch rather than overwrite history. Mode-specific state files cannot be shared between groups or runs.

Minimum data model: market_snapshot, instrument_rule, strategy_version, strategy_proposal, decision, order_intent, fill, equity_snapshot, llm_usage, health_event. Record run_id, applicable group_id, timestamps and schema_version. Journal is append-oriented with reconstructable snapshots. Store source/config identities, not API keys, personal account data or authorization headers. Retention proposal: 90 days for raw market data, evaluation summaries/journal through experiment completion; retain frozen evaluation input sufficiently to reproduce results. No silent pruning that invalidates comparisons.

## 7. Runtime state and recovery

| State | Allowed behavior |
| --- | --- |
| PAPER_ACTIVE | Public or frozen data, deterministic evaluation, virtual orders and reporting |
| PAPER_PAUSED | Data collection and read-only evaluation; no new orders |
| HALTED_DATA | Verify data recovery; no new orders |
| HALTED_RECONCILIATION | Read-only reconciliation; no new orders |

Maintain durable stop state across process restarts; manual owner pause/resume is explicit. Uncertain state, missing permissions, invalid configuration and integrity violations fail closed. Recovery must establish data integrity and reconciliation before resuming. Stop does not imply instant sale, zero loss or execution of all pending orders; cancellation policy must be explicitly configured and tested in simulation. There is no LIVE_ENABLED state in the initial product.

## 8. Evaluation and economic reporting

Compute virtual net asset value from free and reserved JPY plus spot inventory conservatively valued using available exit prices/cost assumptions; avoid double-counting reserved inventory. Net trading PnL = NAV minus initial virtual capital (no top-ups). Distinguish realized and unrealized PnL. Deduct incremental inference and electricity costs not already included in trading PnL to report economic PnL. Track subscription quota usage and opportunity cost separately if monetary value is uncertain. Report tax treatment as not applicable to paper income; hypothetical future tax estimates are distinct and UNKNOWN if unsupported. Actual subscription funding is always JPY 0 in simulation.

Report all groups, AI minus FIXED/CASH/HOLD differences, maximum drawdown, turnover, trade count, fees/spread/slippage assumptions, cost estimates, inference calls/tokens, unknown values, failure and stop reasons, data gaps and sample limitations. A baseline that cannot trade is marked infeasible. No winner is selected purely on in-sample performance. First forward evaluation window proposal is 30 days; no claim of statistical significance from a short or sparse sample. Report metrics deterministically without a second LLM call. The goal is to identify whether further research has value, not to force profits or maximize trade count.

## 9. Milestones and acceptance

These are acceptance boundaries, not authorization to execute or a task-by-task implementation plan.

| Stage | Acceptance and stop |
| --- | --- |
| Feasibility | Pin the CLI; validate public data, independent JPY 10,000 states, precision, minimum-order handling, output and recovery using no account or credentials. If unsuitable, explain the narrow simulator fallback. |
| Historical MVP | Reproduce backtest and replay from a frozen dataset; demonstrate all comparison groups, causal timing and cost-aware accounting. |
| Forward paper MVP | Run on public live observations without private APIs; demonstrate restart recovery, risk checks, budget enforcement and reproducible reports. |
| Evaluation | Report the predeclared window and all comparisons, expenses and limitations. Owner decides whether to stop, improve or retain the simulator. Real trading is not a milestone. |

Required verification before claiming initial product completion:

- No private API access, exchange credentials, live broker, real orders or paid inference fallback in any runtime mode; attempt forbidden routes in isolated tests.
- Same frozen data and configuration produce identical deterministic outcomes; recorded LLM proposals replay without inference.
- Reject future data, unclosed candles, stale data, missing rules, malformed input, unsafe model outputs and budget overrun; no negative balances.
- Verify minimum-order/rounding/fees, partial and unfilled cases, slippage assumptions, independent groups and correct realized/unrealized accounting.
- Verify duplicate event/intent/fill handling, crash after intent and after fill, mismatch quarantine, durable pause, and safe restart.
- Demonstrate all three modes and report measured performance and usage, including failures and uncertainty.

Completion means a functioning, evaluable simulator; zero or negative profit is not a technical failure. No live migration, additional implementation task, or review cycle starts automatically.
