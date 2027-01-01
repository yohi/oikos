# Oikos technical specification

Revision: R0.1.5 | Date: 2027-01-02 (JST)

Status: initial design accepted through PR #1; Hybrid architecture accepted by the Human Owner. Public Observation and finite Collection Session implementation are authorized for local implementation and offline verification only; real-market collection requires a separate Human Owner checkpoint. Public Paper implementation and offline verification are authorized; a real-market Public Paper run requires its own Human Owner approval. This document is the single normative technical source, not evidence of runtime success.

## 1. Purpose and scope

Oikos evaluates whether bounded AI-assisted strategy selection produces incremental economic value over deterministic baselines. The initial product MUST support historical backtesting, chronological market replay, and live-market paper trading with independent virtual JPY 10,000 portfolios. Real trading is not required for completion. Paper profits MUST NOT be represented as income or available subscription funding. A negative result, insufficient evidence, or failure to outperform a baseline is a valid research result. No return or capital preservation is promised.

The initial product MUST NOT contain a callable live broker, private exchange credentials, account access, deposits, withdrawals, transfers, borrowing, leverage, shorting, derivatives, or a paid inference fallback. No account creation or real funds are required. A potential future live product is outside this specification and needs new design, risk and owner authorization; a runtime flag MUST NOT enable it.

## 2. Architecture and dependency boundary

```mermaid
flowchart TD
    A[Public data adapter or frozen historical data] --> B[Normalized time-aware snapshots]
    M[Oikos simulation clock] --> B
    M --> K
    B --> C[Deterministic features and event filter]
    C --> D[Strategy engine]
    C --> E[Bounded context builder]
    J[SQLite authoritative virtual ledger and journal] --> E
    E --> F[Optional LLM strategist]
    F --> G[Strict proposal validator]
    G --> H[Shadow evaluation and approved policy]
    H --> D
    D --> I[Deterministic risk gate]
    I --> K[Oikos Thin Simulator]
    K --> J
    J --> L[Read-only reports]
```

Use the accepted Hybrid approach: Oikos owns a narrow Python standard-library public-data adapter; the bitbank CLI and its paper backend are not runtime dependencies. Its fixed request map is based on the official API documentation at `bitbankinc/bitbank-api-docs` commit `a57bd5e7e0460b73baefa22082b892bfb33b4afd`. The adapter supports only documented public GET paths and validates response schemas; undocumented fee, precision, and minimum-order rules remain unavailable and MUST NOT be invented. Public HTTPS requires a runtime-bound egress guard, finite cancellable network execution and exact human approval. Each network operation MUST run in a launcher-tracked direct child process so DNS, connection, TLS and response-body work can be terminated and reaped at the absolute deadline; failure to stop MUST fail the run and MUST NOT be reported as complete. Public Paper additionally requires current instrument rules that are VERIFIED, apart from the two Owner-approved ASSUMED values (see Recorded public evaluation and Public Paper). Enforce the boundary before transmission for exact HTTPS host, path and GET method; host-only allowlisting is insufficient because `api.bitbank.cc` serves public and private endpoints. Deny redirects and unapproved requests. No exchange secrets or shared authenticated profiles. Offline modes disable network access. LLM runtime has no order tool, shell or write capability.

The Host Broker serves typed requests from its managed thread while the HTTPS transport runs one fixed operation per tracked child process. A Bubblewrap worker with an independent network namespace can reach the Host Broker only through a private, owner-only Unix socket using a length-framed strict request schema; the Broker independently resolves each typed operation through the Public Policy and cannot accept arbitrary URLs, methods, headers or proxy settings. Broker/socket failure MUST fail closed with no direct-HTTPS fallback. Runtime and state mounts are explicit; host roots, home directories, credentials, service sockets and inherited descriptors MUST NOT be exposed. The trusted launcher owns the absolute deadline and stops the network child before the Worker; normal termination is followed by forced termination if needed, and process exit/reaping is checked. Runtime invalidation and KeyboardInterrupt use the same cleanup path. Local Mock or controlled-transport E2E evidence is not public-network authorization, external DNS/TLS evidence or proof of current exchange rules. Public Observation may collect data only after runtime-bound guard and exact human approval; Public Paper remains blocked absent current VERIFIED rules (plus only those two ASSUMED values), market-state and ledger checks.

Offline Mock Observation MAY exercise the fixed Bubblewrap worker, Unix-socket Broker, adapter, storage and Manifest path without public HTTPS. A controlled local transport MAY exercise the PUBLIC source path for runtime-wiring verification, but MUST NOT be represented as external connectivity evidence or provide external network capability. Both paths MUST use finite startup, request, duration and shutdown limits, preserve raw response payloads with provenance and content digests, and mark interrupted or failed runs incomplete. Each row MUST bind the Broker's UTC receipt time and operation to the raw-payload digest, and record durable-ingestion time separately; Mock availability time is the Broker receipt time. COMPLETE MUST require the exact configured attempt budget, matching Broker and transport counts, expected operation order, and matching receipt and payload digests. Failure to persist a terminal Manifest MUST be reported and MUST NOT be represented as safely completed. Mock and controlled transport execution MUST NOT grant public-network authority or enable Public Paper. A CLI's explicit `--public` flag MUST NOT itself authorize or bypass a runtime-bound guard.

The initial Storage Guard checks free space and the existing SQLite database/WAL/SHM/Journal size before each poll, with a response reserve. Its thresholds are configuration, not an exact filesystem quota; logs and frozen exports retain their separate limits. Failure halts new polls and attempts to persist a data halt. A failed halt write is an unresolved recovery state and MUST NOT be reported as safely persisted.

### Finite Public Observation Collection Sessions

`collect` MAY compose the existing single Observation Run into a finite foreground collection session. It MUST NOT raise the per-run limits: each run is capped at 10 HTTP attempts, 120 seconds and 16 MiB; the initial collection profile is further capped at 3 attempts per run, 60-second intervals, 3,600 seconds, 60 runs, 180 total attempts, 16 MiB of session-managed storage and 10 GiB minimum free disk space. Only bitbank BTC/JPY ticker, depth and circuit-break information over exact HTTPS GET paths are in scope. Candlesticks, other hosts/pairs, retries, catch-up bursts, parallel runs, daemonization, automatic restart and automatic retention are excluded.

The trusted foreground supervisor owns a short-lived, in-memory session approval. Before the first run it displays the complete fixed profile, identities, destination, budgets and stop method and requires exact controlling-terminal confirmation. It does not persist approval material or restore it after restart. The approval only authorizes the named session. Before each public run, the existing launcher captures the actual Broker/Worker/network-namespace/socket Runtime Identity and mints a short-lived approval whose paths, attempts, storage and expiry are no broader than the session. The session approval and its signing key never enter the Worker. Existing direct `observe` behavior and runtime-bound guards remain in force. Mock approval or transport cannot authorize external HTTPS.

The scheduler uses a monotonic absolute session deadline and permits only one active run. When a run finishes before its next interval, the next start follows the 60-second start cadence; when a run overruns that interval, the scheduler waits a full interval after completion rather than catching up. A run must finish and be reaped before another starts, and a run is not started without at least 60 seconds of remaining session time. Aggregate attempt reservations are persisted before launch; an ambiguous run consumes its reservation rather than refunding it. Any incomplete run, approval/runtime failure, transport failure, rate limit, manifest mismatch, storage guard, or cleanup failure stops the session. No new attempt starts at or after the session deadline.

Each session has a new, non-overwritable directory containing the existing run directories and a durable `session-manifest.json`. The session manifest records the fixed profile and identity digests, configured and actual budgets, run-manifest references and digests, operation counts, gaps/failures, measured storage, terminal status and reason. A session is not a complete time series merely because individual runs completed. Session storage checks include run files and the session manifest and reserve room for terminal evidence; this is a preflight/managed-output guard, not an OS quota on unrelated filesystem writers. Existing data is never deleted or replaced.

The `collect` command observes public data only; it does not activate virtual or real orders, or LLM inference. Real-market `collect --public` remains a separate Human Owner checkpoint and MUST NOT be run by offline development or local E2E verification.

### Recorded public evaluation and Public Paper

Two inputs MUST stay distinguishable. **Recorded public data evaluation** replays already-collected observations; it is historical REPLAY, not a forward paper result. **Live public paper** (`paper --public`) trades virtually on observations as a finite, owner-approved Collection Session delivers them. There is no fallback between Mock, recorded and live inputs.

**Rules.** One rule record (`oikos/public_rules.py`) holds the bitbank BTC/JPY spot values, sources and confirmation time; its digest, including the classification below, is part of the rules `source_id`. Each rule value has one status:

- `VERIFIED`: confirmed from official sources.
- `ASSUMED`: a simulation assumption explicitly approved by the Human Owner, not an exchange rule. Only two exist: a minimum notional of JPY 1, and rounding to JPY 1 against the virtual portfolio. Any further assumption requires a new Owner approval.
- `UNKNOWN`: not established. It never supplies a traded value.
- `EXPIRED`: the confirmation window has passed; re-verify before a live start.

A traded value that is neither VERIFIED nor one of the two ASSUMED values MUST block trading. Reports MUST list ASSUMED values separately from VERIFIED ones. The approval does not confirm the exchange's actual execution conditions. VERIFIED: maker 0%, taker 0.10% (announced effective about 2026-02-02 12:00 JST), price tick JPY 1, minimum quantity and step 0.0001 BTC, market-order maximum 10 BTC. ASSUMED: a minimum notional of JPY 1 (unpublished; the floor does not bind) and rounding (buy notional and positive fees round up, sell proceeds round down, to JPY 1). UNKNOWN: the effective date of pair units, applicability before the confirmation time, candle timestamp boundaries and circuit-break update cadence. Only market orders are simulated. Recorded observations older than the confirmation time MUST be labelled `CONDITIONAL_SIMULATION`. A live start MUST be refused for any other rules, before the fee effective time, or more than seven days after confirmation.

**Market state gate.** A depth observation is admitted only when a market state received before it has mode `NONE` and fee type `NORMAL`, was received at most 90 seconds earlier, was at most 300 seconds old at receipt, and the depth was at most 10 seconds old. A later state, including one from the same run, MUST NOT be applied to that depth. The 300- and 10-second bounds come from the recorded sample, not from a documented guarantee. Missing, stale or abnormal state produces no new order or fill. Integrity failures (digest or value mismatch, time or sequence regression) halt data and stop processing. A gap above the policy maximum ends the usable series; nothing is interpolated.

**Candles.** No source establishes the candle timestamp boundary and confirmation rule officially, so no candle close is derived from ticker or depth, and FIXED_V1 is reported as `NOT_EVALUATED` with null results.

**Live activation.** `paper --public` requires explicit finite session limits, reviewed rules, an ACTIVE reconciled ledger (or a new one), the storage guard, and exact terminal approval that states that virtual orders will be simulated. It reuses the Collection Session, runtime-bound guard, PaperLoop, Engine and SQLite ledger. Only verified COMPLETE runs are processed; any paper halt stops the session.

**Recorded evaluation.** `recorded` verifies session, run, observation and raw-payload digests without modifying the source; unverifiable runs are excluded with a reason. An INCOMPLETE session stays INCOMPLETE and its verified COMPLETE runs remain usable. It writes a new Frozen Dataset (within the existing 4 MiB limit) and a lineage file bound to it by digest. Reports state unknown values as null and make no profitability claim.

Oikos MUST own the simulation clock, deterministic order/fill identities, virtual execution and accounting in all three modes via a single Thin Simulator. Upstream paper commands, portfolio files, fills and reset are excluded. The selection rests on fixed-source incompatibilities, not completed CLI runtime testing; see the [design record](docs/superpowers/specs/2026-12-06-oikos-design.md). Reuse only the minimum public adapter; CCXT or an official SDK is conditional. Do not build a generic multi-exchange framework. Report actual adapter, simulator and model identities. All comparable groups use identical execution assumptions.

Stack: Python 3.12+, Python Decimal, SQLite as sole authoritative virtual ledger, Python standard-library HTTPS for the conditionally gated public adapter, a single scheduler, non-privileged local execution (container isolation proposed). No Node CLI dependency, Docker socket or shared credentials. Prefer CLI or static report before an elaborate dashboard. Exact dependency versions, provider route, market pair, strategy parameters, retention and schedule remain builder proposals requiring approval where they affect evaluation or permissions.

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

Validate every order intent against allowlisted spot pair, fresh observations, price/quantity precision, minimum order, available cash or inventory, reserved amounts, fees, price/slippage bound, owner-approved per-order/exposure limits and persistent stop state. No negative cash or inventory, no borrowing. Reject infeasible small residuals; no fabricated fills. Use Python Decimal for calculations and canonical exact decimal strings or scaled integers in SQLite, never binary floating point for monetary or quantity state. Specify explicit rounding and fee currency. Conservative execution must model bid/ask, fee schedule, slippage, limited liquidity, unfilled and partial orders as applicable. If only candles or ticker data exist, record explicit approximations and do not claim order-book fidelity. A crossed candle alone is not evidence of a full limit fill.

Each run/group has isolated state and a single writer. Initializer is separate from the running process; normal execution cannot reset portfolios. Persist intent before applying virtual orders. Internal intent IDs and fill IDs are unique within the run/group. Journal lifecycle: INTENT_RECORDED -> OPEN/REJECTED/UNKNOWN; OPEN -> PARTIAL/FILLED/CANCELED/UNKNOWN; PARTIAL -> FILLED/CANCELED/UNKNOWN. UNKNOWN blocks new orders until reconciliation; never infer a timeout was rejected or replay an uncertain side effect. Terminal states cannot regress. Cancellation does not reverse executed fills.

SQLite is the sole authoritative source of initial virtual allocations, reservations, intents, fills, balance projections and evaluation journal in every mode. Balances are reconstructable from initial allocation and committed fills; cached projections are derived and verified. Persist intent first; apply each fill, reservation update, order transition, balance projection and event-consumption checkpoint atomically. Stable run/group-scoped intent and fill IDs derive from immutable inputs and sequence, not wall time or randomness. Reopen MUST NOT reinitialize capital. Reconcile unfinished intents and checkpoints on restart; halt on mismatch or uncertainty rather than overwrite history. Enforce run/group keys and single-writer ownership; no upstream paper-state file participates.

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
| Feasibility | Architecture decision complete: Hybrid accepted based on fixed-source evidence. CLI paper runtime testing remains incomplete and is not required for backend selection. Public adapter artifact, connectivity, rule completeness and egress verification remain outstanding and gate public-data activation only. |
| Historical MVP | Reproduce backtest and replay from frozen data offline without LLM calls. Demonstrate CASH, HOLD and FIXED, causal timing and cost-aware accounting. AI_SELECT uses clearly labelled recorded/synthetic proposals or is NOT_RUN until available; never fabricate AI performance. |
| Forward paper MVP | Demonstrate the forward loop with offline Mock Transport. Public activation additionally requires independent egress proof, complete current instrument rules and separate owner authorization; until then real public transport remains fail-closed. |
| AI Strategist | Validate recorded proposals, shadow policy and budgets offline. Enable a permitted inference route only with separate owner authorization; no paid fallback. |
| Evaluation | Report the predeclared window and all comparisons, expenses and limitations. Owner decides whether to stop, improve or retain the simulator. Real trading is not a milestone. |

Required verification before claiming initial product completion:

- No private API access, exchange credentials, live broker, real orders or paid inference fallback in any runtime mode; attempt forbidden routes in isolated tests.
- Same frozen data and configuration produce identical deterministic outcomes; recorded LLM proposals replay without inference.
- Reject future data, unclosed candles, stale data, missing rules, malformed input, unsafe model outputs and budget overrun; no negative balances.
- Verify minimum-order/rounding/fees, partial and unfilled cases, slippage assumptions, independent groups and correct realized/unrealized accounting.
- Verify duplicate event/intent/fill handling, crash after intent and after fill, mismatch quarantine, durable pause, and safe restart.
- Demonstrate all three modes and report measured performance and usage, including failures and uncertainty.

Historical MVP completion is a usable checkpoint, not full-product acceptance. Full initial product completion requires all three modes and comparative evaluation including AI_SELECT evidence, or explicit owner acceptance of any unavailable AI evaluation limitation. Zero or negative profit is not a technical failure. No live migration, additional implementation task, or review cycle starts automatically.
