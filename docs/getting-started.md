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
