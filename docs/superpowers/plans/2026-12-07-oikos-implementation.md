# Oikos Hybrid Simulator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking. Execution method and scope require explicit Human Owner authorization.

**Goal:** Deliver a reproducible simulation-only research system that measures the incremental economic value of AI strategy selection.

**Architecture:** Oikos owns one deterministic Thin Simulator, clock, Decimal accounting and SQLite ledger across all modes. Frozen input works offline; a qualified bitbank-lab-cli public-only adapter is conditional. The optional strategist selects only fixed catalog entries.

**Tech Stack:** Python 3.12+, standard library (decimal, sqlite3, dataclasses, argparse, hashlib, json, unittest); Node 22+ only for qualified public CLI use; nonprivileged local execution.

**Spec:** [SPEC.md R0.1.2](../../../SPEC.md), [design record](../specs/2026-12-06-oikos-design.md), [AGENTS.md](../../../AGENTS.md).

**Authority:** Documentation only. Planning base 8687683e54a1b5d0af0689e66fa8bcc7545d021b; pin the approved plan/spec HEAD at execution. Hybrid accepted, implementation and external operations not approved. Test constants, catalog, rounding, interfaces and schedules below are planner proposals, not verified exchange rules or authorized evaluation parameters.

## Global Constraints

- Simulation only; each group initialized exactly once with JPY 10,000. No top-ups, cross-group transfers, real funds, live broker, private APIs, credentials, borrowing, leverage, derivatives or paid inference fallback.
- BACKTEST/REPLAY offline; no external dependencies or LLM required. PAPER and provider activation separately gated. No Docker socket, shared authenticated profile, arbitrary commands, private CLI or model order tools.
- Python Decimal, exact persisted values, stable run/group-scoped identities, sole SQLite authority and atomic fill/checkpoint transactions. Single writer, durable pause and recovery.
- UTC internally; event, availability and ingestion distinct. Closed candles; only subsequent eligible observations can fill orders. Invalid, missing or stale data halt new orders.
- Comparable groups use identical rules, observations, costs and execution assumptions. Negative/no-edge result is valid; no profit target, no requirement for zero findings.
- Proposed LLM budget: weekly one scheduled plus two event calls; maximum 13 per calendar month; visible target 2,000 input + 500 output per call, 32,500/month. Hard limits must include reasoning/retries; unknown compliance suspends calls.
- Preserve evidence and actual statuses; no automatic follow-on tasks or repeated independent reviews. No CI, merge, release, installation, public-network use or inference without owner authorization.

## Milestones and execution scope

| Milestone | Tasks | Deliverable |
| --- | --- | --- |
| H: Historical MVP | 1–3 | Offline deterministic backtest/replay on frozen synthetic fixture; useful independently |
| P: Forward paper | 4 | Conditional verified public adapter and forward loop |
| A: AI selection | 5 | Recorded proposals and durable budgets; provider disabled by default |
| E: Evaluation | 6 | Predeclared comparative economic report |

Recommend authorizing H only after plan acceptance. P, A and actual E experiments require additional scoped approval; a blocked adapter/provider must not block H. No source implementation is performed by this plan. Tasks 1–3 form one implementation increment; local test/commit boundaries are not mandatory independent review sessions.

## File map

| Path | Responsibility |
| --- | --- |
| `oikos/domain.py`, `data.py`, `clock.py` | Exact domain types, strict frozen data/policy loader, causal clock |
| `oikos/ledger.py`, `broker.py` | Sole SQLite ledger, reservations, fill simulation, recovery |
| `oikos/strategy.py`, `engine.py`, `report.py`, `__main__.py` | Fixed catalog, run/step, comparison, CLI |
| `oikos/public_policy.py`, `public_data.py`, `paper.py` | Conditional public read enforcement and forward loop |
| `oikos/strategist.py`, `budget.py` | Proposal validation, shadow, recorded/provider route and budgets |
| `oikos/evaluation.py` | Frozen manifests and comparison |
| `tests/test_*.py`, `tests/fixtures/*.json` | Tests and synthetic data |
| `docs/getting-started.md`, `docs/getting-started.ja.md`, README pair | Verified onboarding only |

Root package with `oikos/__init__.py`, no installation for H. Run tests with `python -m unittest discover -s tests -v`; CLI via `python -m oikos`. Paths in test commands below assume repository root.

### Shared interfaces

Use dataclasses and enums in domain.py. Decimal fields are finite canonical strings on disk; reject floats, bool-as-int, NaN and infinity. Strict schema, UTC offset-aware timestamps. Canonical JSON sorted keys UTF-8; stable hashes. No wall time/random IDs in deterministic economic state.

- Mode: BACKTEST, REPLAY, PAPER. Group: CASH, HOLD, FIXED, AI_SELECT. Side: BUY, SELL. OrderStatus: INTENT_RECORDED, OPEN, REJECTED, UNKNOWN, PARTIAL, FILLED, CANCELED. RuntimeState: PAPER_ACTIVE, PAPER_PAUSED, HALTED_DATA, HALTED_RECONCILIATION.
- Snapshot(id: str, pair: str, event_at: datetime, available_at: datetime, ingested_at: datetime, bid: Decimal | None, ask: Decimal | None, bid_qty: Decimal | None, ask_qty: Decimal | None, close: Decimal | None, closed: bool). Quote sizes represent modeled liquidity, not guaranteed executable liquidity.
- InstrumentRules(pair: str, source_id: str, effective_at: datetime, min_qty: Decimal, qty_step: Decimal, price_step: Decimal, min_notional: Decimal, max_qty: Decimal, maker_rate: Decimal, taker_rate: Decimal, enabled: bool, order_types: tuple[str, ...]); no invented missing rule.
- Policy(id: str, max_age_seconds: int, max_order_jpy: Decimal, max_exposure_jpy: Decimal, max_slippage_bps: Decimal, candle_spread_bps: Decimal, candle_liquidity_qty: Decimal, cancel_on_pause: bool).
- RunConfig(run_id: str, mode: Mode, dataset_id: str, rules: InstrumentRules, policy: Policy, catalog_version: str, simulator_version: str). Canonical digest binds all immutable inputs; same run_id with different digest halts.
- OrderIntent(id: str, run_id: str, group: Group, snapshot_id: str, side: Side, qty: Decimal, limit_price: Decimal | None, created_at: datetime, status: OrderStatus); Fill(id: str, intent_id: str, snapshot_id: str, qty: Decimal, price: Decimal, fee_jpy: Decimal, filled_at: datetime); Portfolio(cash: Decimal, inventory: Decimal, reserved_cash: Decimal, reserved_qty: Decimal), cash/inventory are total including reservations.
- Decision(group: Group, snapshot_id: str, action: str, reason: str, target_fraction: Decimal | None). HOLD never creates orders; TARGET in [0,1].
- Result(value, code: str) with OK, NO_TRADE, INVALID_INPUT, DATA_STALE, DATA_GAP, INSUFFICIENT_BALANCE, UNSUPPORTED_ORDER, LIMIT_EXCEEDED, CONFLICT, HALTED, BUDGET_EXHAUSTED, UNKNOWN. A rejected operation cannot create a new fill/activate a strategy. Invariant failures halt.

## Review Focus

- Future/unclosed data, duplicate ID with conflicting payload, stale and reversed timestamps: Task 1 validation.
- Crash before/after committed fill and duplicate intent: Task 2 atomic recovery.
- Fees, tiny residuals, min order, insufficient capacity: Task 2 exact broker and ledger.
- Shared public/private host, redirects, encoded path, arbitrary CLI flags: Task 4 deny-before-transmission.
- Unknown reasoning usage, malformed proposals and quota across restart: Task 5 durable budget and validation.

## Task 1: Frozen input and causal clock

**Files:** Create `oikos/__init__.py`, `oikos/domain.py`, `oikos/data.py`, `oikos/clock.py`, `tests/test_data.py`, `tests/fixtures/market.json`, `tests/fixtures/policy.json`.

**Interfaces:** `load_frozen(path: Path) -> Result` (tuple of Snapshot); `load_config(path: Path, mode: Mode, run_id: str, dataset_id: str) -> Result` (RunConfig); `dataset_digest(events: tuple[Snapshot, ...]) -> str`; `SimulationClock(start: datetime)` with `advance(event: Snapshot) -> Result` (datetime), `now: datetime`. Advance only to accepted event availability in input order. Do not silently sort away violations.

Fixture: synthetic btc_jpy; six or more successive closed UTC minute observations with bid/ask, quantities and closes around JPY 10,000,000. Explicit synthetic rules: min_qty/qty_step 0.0001, max_qty 1, price_step 1, min_notional 1, maker/taker 0.001, market and limit enabled. Policy: max age 120s, order/exposure cap 10,000 JPY, slippage bound 20 bps, candle spread 10 bps, candle capacity 0.0002 BTC, cancel_on_pause true. These are not current bitbank values. Use fixed fixture availability, ingestion and rule effective times. Missing/invalid policy fails initialization.

- [ ] Write failing tests in test_data.py: test_exact_decimal_and_digest (Decimal('0.0001'), same digest twice), test_future_unclosed_and_stale (reject or halt; no advance), test_duplicate_same_payload (no new event), test_conflicting_duplicate_and_out_of_order (halt), test_gap_detection (halt), test_missing_disabled_rules (NO_TRADE), test_invalid_decimal_and_timestamp (reject). Require ask >= bid, positive prices, nonnegative sizes, availability >= event, closed data; missing optional quotes are only valid for explicit candle approximation.
- [ ] Run `python -m unittest discover -s tests -p test_data.py -v`; expect RED until implemented.
- [ ] Implement types, loader and clock; cap input and validate exact schema, rules, policy, provenance; distinguish actual receipt from declared historical availability. No network.
- [ ] Rerun the command; expect PASS; synthetic labels and deterministic digest.
- [ ] Commit scoped files: `git add oikos/__init__.py oikos/domain.py oikos/data.py oikos/clock.py tests/test_data.py tests/fixtures/market.json tests/fixtures/policy.json && git commit -m "feat: add causal frozen data and simulation clock"`.

## Task 2: SQLite authority and causal Thin Simulator

**Files:** Create `oikos/ledger.py`, `oikos/broker.py`, `tests/test_ledger.py`, `tests/test_broker.py`.

**Interfaces:** `Ledger(path: Path)`: initialize(config: RunConfig, groups: tuple[Group, ...]) -> Result; portfolio(run_id: str, group: Group) -> Portfolio; record_intent(intent: OrderIntent) -> Result; open_intents(run_id: str, group: Group) -> tuple[OrderIntent, ...]; apply_event(run_id: str, group: Group, event: Snapshot, fills: tuple[Fill, ...], transitions: tuple[tuple[str, OrderStatus], ...]) -> Result; checkpoint(run_id: str, group: Group) -> str | None; reconcile(run_id: str) -> Result; state(run_id: str) -> RuntimeState; set_state(run_id: str, state: RuntimeState, reason: str) -> Result.
`Broker(ledger: Ledger, config: RunConfig)`: submit(intent: OrderIntent, observed: Snapshot) -> Result (OrderStatus); process(group: Group, observed: Snapshot) -> Result (tuple of Fill); cancel(group: Group, intent_id: str) -> Result. Submit persists intent before reservation/OPEN; never fills on trigger observation. Stable IDs from immutable run/group/event/ordinal.

SQL tables: run, portfolio_initial, market_snapshot, instrument_rule, strategy_version, strategy_proposal, decision, order_intent, order_transition, reservation, fill, equity_snapshot, llm_usage, health_event, event_checkpoint. Foreign keys, scoped unique IDs, config digest, schema version, single writer. Atomic transaction for fill, reservation, transition, projection and consumed event checkpoint; no separate balance authority. Duplicate identical operation idempotent, conflict halts. INTENT_RECORDED -> OPEN/REJECTED/UNKNOWN; OPEN -> PARTIAL/FILLED/CANCELED/UNKNOWN; PARTIAL -> FILLED/CANCELED/UNKNOWN. Terminal cannot regress. UNKNOWN halts until verified reconciliation.

Proposed synthetic fill model: later eligible event only. Market buy ask plus configured adverse slippage (round price up to step), sell bid minus slippage (round down). Recheck price bound, rules, freshness, limits, available/reserved cash and inventory. Limit fills only with executable quote and capacity, adverse price within limit; conservatively taker unless maker eligibility established. Consume modeled volume in stable order within each group, not shared across independent groups. Candle-only market fills use explicitly declared later close, spread and capacity approximation; candle crossing alone never fills a limit. Quantity floor to step; positive JPY fee rounded up to 1 JPY, negative rebate magnitude down, buy notional up to JPY 1 and sale notional down to JPY 1 (synthetic scenario, not exchange rule). Partial/unfilled remainder stays open or cancels per explicit policy. No funds beyond reservations, no negative balances. Missing real rule => NO_TRADE.

- [ ] Write failing ledger tests: test_four_groups_once (each Decimal('10000'), same config no reset, different digest halt), test_isolated_reservations, test_atomic_fill_checkpoint, test_duplicate_fill_exactly_once, test_conflicting_intent_halts, test_crash_before_commit, test_crash_after_commit_before_ack, test_restart_unfinished_intent, test_projection_mismatch_halt, test_durable_pause, test_terminal_no_regression. Inject exception/process exit and reopen actual temp DB; assert exact cash/inventory/checkpoint, never just return code.
- [ ] Write failing broker tests: test_no_trigger_fill; test_bid_ask_fee (buy 0.0001 at ask 10,010,000 +20bps => 10,030,020, raw notional 1003.002, rounded cost 1004, raw fee 1.003002 rounded 2, cash 8994, inventory 0.0001); test_minimum_step_and_max; test_fee_included_insufficient_cash; test_no_unowned_sell; test_partial_capacity_and_cancel; test_no_candle_cross_limit_fill; test_stale_disabled_missing_rule; test_rebate_rounding; test_price_bound_exposure; test_nonnegative_balances. Assert conservation and no fabricated fills. Synthetic rounding conventions must be reported.
- [ ] Run `python -m unittest discover -s tests -p test_ledger.py -v` and `python -m unittest discover -s tests -p test_broker.py -v`; expect RED.
- [ ] Implement interfaces and state machine. Derive balances from initial allocation and committed rounded cash legs including fees. On reopen compare projection and checkpoints; resume recorded intent only from verified causal checkpoint, otherwise HALTED_RECONCILIATION. Pause persists; no new simulated fill while paused; explicit cancel policy releases reservations, not filled inventory.
- [ ] Rerun both test commands and all prior tests; expect PASS. Verify crash and replay equivalence, independent groups, exact arithmetic, no double application.
- [ ] Commit `git add oikos/ledger.py oikos/broker.py tests/test_ledger.py tests/test_broker.py && git commit -m "feat: implement exact virtual ledger and paper broker"`.

## Task 3: Offline strategies, runner and report

**Files:** Create `oikos/strategy.py`, `oikos/engine.py`, `oikos/report.py`, `oikos/__main__.py`, `tests/test_engine.py`, `tests/test_report.py`, `docs/getting-started.md`, `docs/getting-started.ja.md`; update README pair only after verified usage.

**Interfaces:** `decide(group: Group, history: tuple[Snapshot, ...], portfolio: Portfolio, candidate_id: str | None) -> Decision`. CASH never trades; HOLD targets feasible initial buy once then holds (mark infeasible if minimum prevents purchase); FIXED_V1 proposes TARGET 0.5 if latest close exceeds mean of last 3 closed closes, TARGET 0 otherwise, HOLD before 3 closes. These are proposed fixture strategy choices; not claims of edge. AI_SELECT absent proposals = NOT_RUN, no performance ranking. Quantity floor after conservative reservations; prevent overlapping conflicting orders and unchanged repeated targets. `Engine(config: RunConfig, ledger: Ledger)`: step(event: Snapshot) -> Result, run(events: Iterable[Snapshot]) -> Result. Process previous intents on eligible event then decide from available history; stable group order and independent durable checkpoints. Backtest and replay use same engine; mode metadata distinct.
`report.build(ledger: Ledger, run_id: str, costs: Mapping[str, Decimal | None]) -> dict`; `render_json(report: dict) -> str`. Weighted-average acquisition cost including buy fees; sell net proceeds minus allocated basis, inventory conservatively valued at estimated net exit proceeds. NAV includes reserved assets once; trading PnL NAV minus 10000; economic PnL subtracts incremental costs once. Unknown cost/exit => derived metric null with reason, not zero. Include drawdown, turnover, fills, costs, feasibility, evidence identity, no-trade/halt reasons, actual subscription funding 0.
CLI: `python -m oikos backtest --data tests/fixtures/market.json --policy tests/fixtures/policy.json --db <new-path> --run-id fixture-backtest`; same flags for replay; `report --db <path> --run-id <id>`; pause/resume same db/run flags. No reset/live mode. JSON stdout, errors stderr; exit 0 success, 2 invalid input, 3 halted/unavailable.

- [ ] Write failing tests: test_backtest_replay_equivalent_economics, test_no_lookahead, test_cash_constant_hold_once_fixed_targets, test_infeasible_hold_explicit, test_ai_missing_not_run, test_restart_no_duplicate_fills, test_pause_resume_guard, test_cli_exit_codes, test_no_network_or_live_mode. Compare canonical economic sections rather than differing mode/run IDs; same run identity on restart.
- [ ] Write report tests: test_nav_reservations_once, test_realized_unrealized_fee_reconcile, test_drawdown_turnover_cost_delta, test_unknown_cost_null, test_ai_not_ranked, test_actual_funding_zero. Hand-calculated small fixture reconciles exact balances and net exit valuation.
- [ ] Run `python -m unittest discover -s tests -v`; expect new tests RED.
- [ ] Implement strategy, engine, report, CLI; record versioned decisions and evaluation provenance, data gaps/rejected trials; no external data or inference. Update onboarding only after commands verified.
- [ ] Run full suite, then both CLI modes in distinct fresh temp DBs. Compare economic sections, report again after reopen; assert real funds 0, LLM calls 0, actual funding 0, three deterministic groups and AI_SELECT NOT_RUN. Block network in isolated runtime if available and record actual containment evidence; if unavailable mark NOT_RUN, never enable public/inference on that basis.
- [ ] Commit `git add oikos/strategy.py oikos/engine.py oikos/report.py oikos/__main__.py tests/test_engine.py tests/test_report.py docs/getting-started.md docs/getting-started.ja.md README.md README.ja.md && git commit -m "feat: deliver offline historical simulation MVP"`.

**H checkpoint:** functional offline mechanics, not measured real-market returns. Stop after authorized H; report tests, repeatability, remaining unverified isolation and no-source/live boundary. Do not automatically start Task 4.

## Task 4: Conditional public adapter and forward loop

**Files:** Create `oikos/public_policy.py`, `oikos/public_data.py`, `oikos/paper.py`, `tests/test_public_data.py`, `tests/test_paper.py`; update CLI and verified onboarding. Minimal isolated runner config only if separately authorized.

**Interfaces:** PublicRequest(operation: str, pair: str | None, date: str | None); `PublicPolicy.resolve(request: PublicRequest) -> Result` (exact method, host, path); `PublicDataAdapter.read(request: PublicRequest) -> Result` (dict); `normalize(response: dict, received_at: datetime) -> Result` (Snapshot or InstrumentRules); `PaperLoop(engine: Engine, adapter: PublicDataAdapter).poll_once() -> Result`. Public run uses same simulator and ledger. Duplicates no new fill, stale/outage gap halt, changed material rule pauses for new approved policy/run. Poll cadence explicit, bounded retries only for public reads.

Candidate paths (verify pinned source and actual schema before enablement): GET public.bitbank.cc /approved_pair/ticker, /approved_pair/depth, /approved_pair/candlestick/approved_interval/validated_date; GET api.bitbank.cc /v1/spot/pairs, /v1/spot/status. Only fixed validated ASCII parameters, no arbitrary query/headers, auth, userinfo, port, encoded traversal, redirects. The exact path set is not yet live-verified. Separate egress enforcement must prevent direct socket/proxy bypass; candidate isolated worker with only constrained HTTPS public broker, TLS verification, deny-before-transmission. Wrapper alone insufficient. If CLI cannot operate within verified boundary, narrow public-only adapter behind same boundary with separate authorization; otherwise PAPER disabled. No CLI paper backend tests. No private requests even as a denial test.

- [ ] Write failing tests: test_exact_allowlist_and_fixed_argv, test_shared_host_private_denied, test_redirect_proxy_bypass_denied, test_path_traversal_and_arbitrary_flags_denied, test_no_auth_profile_env, test_artifact_mismatch_disabled, test_rule_incomplete_disabled_stale, test_malformed_response; mock transport receives zero denied calls. Forward tests test_same_broker, test_duplicate_event, test_gap_halt_recovery, test_restart_checkpoint, test_no_boundary_proof_disabled.
- [ ] Run `python -m unittest discover -s tests -p test_public_data.py -v` and `python -m unittest discover -s tests -p test_paper.py -v`; expect RED.
- [ ] Implement policy, adapter and forward loop. Pin artifact/lock and qualify compatibility before approved installation. Demonstrate boundary with isolated local test transport; live public requests only after explicit network approval. Preserve receipt/source hash, exact rule versions and observation gaps. If rules unknown, no trade; historical rules must not be silently replaced by today's fee.
- [ ] Run full suite and authorized public demonstration, observe actual adapter identity, no private requests, stop/restart and rule coverage. Public reachability is not containment proof. If unavailable report PAPER BLOCKED, retain H. If authorized historical download, freeze dataset digest/provenance/coverage and distinguish scenario rules from historically sourced rules.
- [ ] Commit scoped adapter, loop, tests and CLI/docs, no CI: `git add oikos/public_policy.py oikos/public_data.py oikos/paper.py oikos/__main__.py tests/test_public_data.py tests/test_paper.py && git commit -m "feat: add gated public data and forward paper loop"` (add only authorized changed docs/config before commit).

**P checkpoint:** public adapter use remains disabled unless proof obtained; no actual financial activity.

## Task 5: Recorded AI proposals and budget

**Files:** Create `oikos/strategist.py`, `oikos/budget.py`, `tests/test_strategist.py`, `tests/test_budget.py`, `tests/fixtures/proposals.json`; modify engine, ledger, strategy, report and CLI.

**Interfaces:** Proposal(schema_version: int, snapshot_id: str, candidate_id: str, reason_codes: tuple[str, ...], summary: str); `validate_proposal(raw: bytes, snapshot_id: str, allowed: frozenset[str], received_at: datetime, expires_at: datetime) -> Result` (Proposal). Catalog CASH/HOLD/FIXED_V1, reason codes INSUFFICIENT_EVIDENCE/TREND/NO_CHANGE (proposal), strict keys/types, max 4096 bytes and summary 256 characters, duplicate JSON keys rejected, expiry and snapshot binding. Summary display-only; no executable or order fields. Bind proposal to run/catalog/model/input hash and record exact sanitized input/output. Default shadow-only; activation at subsequent observation under owner-approved policy. Invalid/no proposal -> last permitted or HOLD, no new entry. Synthetic records labelled SYNTHETIC, no fabricated real AI result.
`Budget(ledger: Ledger, run_id: str)`: reserve(call_id: str, at: datetime, kind: str, upper_tokens: int) -> Result; settle(call_id: str, usage: int | None, cost_jpy: Decimal | None) -> Result; status(at: datetime) -> dict. Proposed JST calendar week/month; durable global budget across runs for selected provider (run_id for attribution, not reset scope); reserve before call, duplicate no second call, scheduled/event and 13/month caps, configured hard tokens include hidden reasoning and retries. Unknown usage suspends; reservation retained, no blind retry/fallback. Visible target not hidden-token bound. Provider unable to enforce/observe upper usage remains disabled.
`Strategist.propose(context: bytes, call_id: str) -> Result`; RecordedStrategist reads snapshot-bound records with zero calls. Actual route optional only with explicit terms/permissions and no extra API charge. Context bounded numerical summary plus prior decision IDs, no credentials/news/tool access.

- [ ] Write failing proposal tests: test_strict_schema_display_only, test_duplicate_unknown_oversized_keys, test_wrong_snapshot_expired_replayed, test_no_executable_fields, test_shadow_no_activation, test_recorded_replay_zero_calls, test_synthetic_label, test_invalid_safe_hold. Assert no unauthorized mutation.
- [ ] Write failing budget tests: test_week_caps, test_month_13_and_token_cap, test_jst_boundary_restart_across_runs, test_duplicate_reserve_no_call, test_unknown_usage_suspend, test_retry_counts_no_paid_fallback, test_unbounded_provider_refused. Fake transport only; assert durable call count and no silent refund.
- [ ] Run `python -m unittest discover -s tests -p test_strategist.py -v` and `python -m unittest discover -s tests -p test_budget.py -v`; expect RED.
- [ ] Implement validators, budget reservation, recorded route, shadow policy and provenance. No actual provider use without authorization; no provider route means deterministic baselines remain available. Do not activate on same observation or change risk policy from model output.
- [ ] Run full suite and recorded offline replay, assert zero network/inference, deterministic results and labelled synthetic inputs. Actual provider tests only with separate approval; measure reported usage/cost/unknowns.
- [ ] Commit `git add oikos/strategist.py oikos/budget.py oikos/engine.py oikos/ledger.py oikos/strategy.py oikos/report.py oikos/__main__.py tests/test_strategist.py tests/test_budget.py tests/fixtures/proposals.json && git commit -m "feat: add bounded recorded AI strategy selection"`.

**A checkpoint:** actual provider and activation policy separate; synthetic integration is not real AI performance.

## Task 6: Comparative economic evaluation

**Files:** Create `oikos/evaluation.py`, `tests/test_evaluation.py`, `docs/evaluation.md`; modify report and CLI, onboarding only as verified.

**Interfaces:** EvaluationManifest(run_ids: tuple[str, ...], dataset_ids: tuple[str, ...], calibration_window: tuple[datetime, datetime], evaluation_window: tuple[datetime, datetime], policy_digest: str, catalog_version: str, cost_assumptions_id: str); `compare(ledger: Ledger, manifest: EvaluationManifest) -> Result` (dict). Freeze before run. Validate matching inputs/rules/execution assumptions. Report all groups, AI minus each feasible baseline, net trading and economic PnL, realized/unrealized, drawdown, turnover, fees, spread/slippage assumptions, counts, rejects, gaps, actual usage, incremental electricity, inference cost and opportunity cost with provenance. Missing cost or AI result => null delta plus reason. Tax not applicable to simulated income, hypothetical tax UNKNOWN if unsupported. Actual funding 0. No winner from synthetic, in-sample or contaminated history.

- [ ] Write failing tests: test_frozen_manifest_disjoint_holdout, test_same_conditions_required, test_all_groups_ai_deltas (AI economic -50 minus FIXED +20 = -70), test_unknown_cost_infeasible_null, test_leakage_synthetic_labels, test_negative_valid, test_report_repeatable_with_failures.
- [ ] Run `python -m unittest discover -s tests -p test_evaluation.py -v`; expect RED.
- [ ] Implement manifest and comparison; predeclare calibration/holdout or walk-forward, catalog, market regimes and rejected trials. Historical LLM memorization caveat mandatory. Proposed 30-day forward window, not guaranteed significance; real dataset/window/rules and sustained run require separate approval. Retention proposal 90 days raw except frozen evaluation evidence; preserve exact reproducible input. Unknown costs remain unknown; no post-hoc tuning. No actual funding or live migration.
- [ ] Run full tests and synthetic manifest. Actual research run only if approved; distinguish incomplete window, synthetic evidence, no permitted route and measured failures. No automatic external upload. Owner can stop even on negative result; unavailable AI_SELECT requires explicit limitation acceptance, not claimed comparison.
- [ ] Commit `git add oikos/evaluation.py oikos/report.py oikos/__main__.py tests/test_evaluation.py docs/evaluation.md && git commit -m "feat: add predeclared comparative economic evaluation"` (include only authorized synchronized onboarding changes).

## Specification coverage and completion

| SPEC | Tasks |
| --- | --- |
| §1 scope | 1–6 simulation only, no profit requirement |
| §2 architecture | 1–3 shared simulator, 4 gated adapter, 5 isolated inference |
| §3 causality | 1 clock, 2 later fills, 3 replay, 4 forward, 5 recorded, 6 holdout |
| §4 portfolios/proposals | 2 initial balances, 3 catalog, 5 proposals |
| §5 budget | 3 zero calls, 5 caps, 6 cost evidence |
| §6 persistence | 2 atomicity/recovery, 3/6 reports, 5 usage |
| §7 recovery | 2 durable state, 3 CLI, 4 outage, 5 suspend |
| §8 evaluation | 3 baseline, 5 usage, 6 comparative manifest |
| §9 acceptance | H/P/A/E checkpoints and evidence |

H ends with offline MVP and reproducible test evidence; no public or LLM gate needed for H. Full product needs all modes and comparative evaluation with actual AI evidence or explicit owner-accepted limitation. Do not equate synthetic runs with real market efficacy. No independent review/correction cycle automatically follows any finding. Stop at approved boundary with status, limitations and next decision.

## Owner review and handoff

Plan choices for review include synthetic price/fee rounding, catalog, file map, weighted-average accounting, budget calendar and proposed public isolation method. Public adapter artifact and connectivity, network isolation, actual exchange rule history and provider terms are unverified. Recommend native execution of H as one authorized increment to minimize overhead; delegated execution is an alternative if owner chooses. No product code, dependency installation or runtime validation performed in this planning task.
