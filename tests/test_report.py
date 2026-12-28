import tempfile
import unittest
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import oikos.report as report_module
from oikos.data import load_config, load_frozen
from oikos.domain import Fill, Group, Mode, OrderIntent, OrderStatus, RuntimeState, Side
from oikos.engine import Engine
from oikos.ledger import Ledger
from oikos.report import build, render_json


ROOT = Path(__file__).parent
EVENTS = load_frozen(ROOT / "fixtures" / "market.json").value
POLICY = ROOT / "fixtures" / "policy.json"


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=ROOT)
        self.db = Path(self.temp.name) / "report.sqlite3"
        self.config = load_config(POLICY, Mode.BACKTEST, "report-run", "synthetic-btc-jpy-v1").value
        self.ledger = Ledger(self.db)
        self.ledger.initialize(self.config, tuple(Group))

    def tearDown(self):
        self.ledger.close()
        self.temp.cleanup()

    def _report(self, costs=None):
        return build(self.ledger, "report-run", {} if costs is None else costs)

    def test_nav_counts_reserved_assets_once(self):
        engine = Engine(self.config, self.ledger)
        self.assertTrue(engine.run((EVENTS[0],)).ok)
        report = self._report({"incremental_cost_jpy": Decimal("0")})
        hold = report["groups"]["HOLD"]
        self.assertGreater(hold["reserved_cash_jpy"], Decimal("0"))
        self.assertEqual(hold["nav_jpy"], Decimal("10000"))
        self.assertEqual(hold["subscription_funding_jpy"], Decimal("0"))

    def test_realized_unrealized_and_fee_accounting_reconcile(self):
        engine = Engine(self.config, self.ledger)
        self.assertTrue(engine.run(EVENTS).ok)
        report = self._report({"incremental_cost_jpy": Decimal("0")})
        for group_name in ("HOLD", "FIXED"):
            group = report["groups"][group_name]
            self.assertEqual(group["trading_pnl_jpy"], group["realized_pnl_jpy"] + group["unrealized_pnl_jpy"])
            self.assertGreaterEqual(group["fees_jpy"], Decimal("0"))
            self.assertEqual(group["fill_count"], len(self.ledger.fills("report-run", Group(group_name))))
        self.assertEqual(report["groups"]["FIXED"]["feasibility"], "FEASIBLE")
        self.assertNotEqual(report["groups"]["FIXED"]["realized_pnl_jpy"], Decimal("0"))

    def test_drawdown_turnover_and_economic_cost_delta(self):
        self.assertTrue(Engine(self.config, self.ledger).run(EVENTS).ok)
        report = self._report({"incremental_cost_jpy": Decimal("25")})
        hold = report["groups"]["HOLD"]
        self.assertGreaterEqual(hold["max_drawdown_pct"], Decimal("0"))
        self.assertGreater(hold["turnover_jpy"], Decimal("0"))
        self.assertEqual(hold["economic_pnl_jpy"], hold["trading_pnl_jpy"] - Decimal("25"))

    def test_unknown_cost_is_null_with_reason(self):
        self.assertTrue(Engine(self.config, self.ledger).run(EVENTS).ok)
        hold = self._report()["groups"]["HOLD"]
        self.assertIsNone(hold["economic_pnl_jpy"])
        self.assertIn("reason", hold["economic_pnl_unavailable"])

    def test_ai_select_not_run_and_not_ranked(self):
        self.assertTrue(Engine(self.config, self.ledger).run(EVENTS).ok)
        report = self._report({"incremental_cost_jpy": Decimal("0")})
        ai = report["groups"]["AI_SELECT"]
        self.assertEqual(ai["execution_status"], "NOT_RUN")
        self.assertIsNone(ai["trading_pnl_jpy"])
        self.assertIsNone(report["comparisons"]["AI_SELECT_minus_FIXED_trading_pnl_jpy"])
        self.assertIsNone(report["comparisons"]["AI_SELECT_minus_HOLD_trading_pnl_jpy"])
        self.assertIn("AI_SELECT_comparison_unavailable", report["comparisons"])
        self.assertNotIn("rank", ai)
        self.assertNotIn("winner", report)

    def test_empty_inventory_has_nav_without_any_price_observation(self):
        report = self._report({"incremental_cost_jpy": Decimal("0")})

        self.assertEqual(report["groups"]["CASH"]["nav_jpy"], Decimal("10000"))
        self.assertEqual(report["groups"]["CASH"]["trading_pnl_jpy"], Decimal("0"))
        self.assertEqual(report["groups"]["HOLD"]["nav_jpy"], Decimal("10000"))

    def test_report_uses_one_read_snapshot_for_all_groups(self):
        original_group_report = report_module._group_report
        changed = False

        def mutate_after_first_group(ledger, run_id, group, config, costs):
            nonlocal changed
            result = original_group_report(ledger, run_id, group, config, costs)
            if not changed:
                changed = True
                self.ledger.connection.execute(
                    "UPDATE portfolio SET cash='1' WHERE run_id=?", ("report-run",)
                )
            return result

        with patch.object(report_module, "_group_report", mutate_after_first_group):
            report = self._report({"incremental_cost_jpy": Decimal("0")})

        self.assertTrue(changed)
        self.assertEqual(
            {group["cash_jpy"] for group in report["groups"].values()},
            {Decimal("10000")},
        )

    def test_fixed_buy_buy_sell_accounting_has_independent_expected_values(self):
        config = replace(
            self.config,
            run_id="fixed-accounting",
            policy=replace(
                self.config.policy,
                max_slippage_bps=Decimal("0"),
                candle_spread_bps=Decimal("0"),
            ),
        )
        ledger = Ledger(Path(self.temp.name) / "fixed-accounting.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        events = tuple(
            replace(
                event,
                bid=Decimal(price),
                ask=Decimal(price),
                bid_qty=Decimal("10"),
                ask_qty=Decimal("10"),
                close=Decimal(price),
            )
            for event, price in zip(EVENTS[:4], ("100", "100", "120", "150"))
        )
        orders = (
            OrderIntent("buy-100", config.run_id, Group.HOLD, events[0].id, Side.BUY,
                        Decimal("1"), None, events[0].available_at),
            OrderIntent("buy-120", config.run_id, Group.HOLD, events[1].id, Side.BUY,
                        Decimal("1"), None, events[1].available_at),
            OrderIntent("sell-150", config.run_id, Group.HOLD, events[2].id, Side.SELL,
                        Decimal("1"), None, events[2].available_at),
        )
        fills = (
            Fill("fill-buy-100", orders[0].id, events[1].id, Decimal("1"), Decimal("100"),
                 Decimal("1"), events[1].available_at),
            Fill("fill-buy-120", orders[1].id, events[2].id, Decimal("1"), Decimal("120"),
                 Decimal("1"), events[2].available_at),
            Fill("fill-sell-150", orders[2].id, events[3].id, Decimal("1"), Decimal("150"),
                 Decimal("1"), events[3].available_at),
        )
        for index, (order, fill) in enumerate(zip(orders, fills)):
            reserve_cash = Decimal("122") if index == 1 else Decimal("101") if index == 0 else Decimal("0")
            reserve_qty = Decimal("1") if index == 2 else Decimal("0")
            self.assertTrue(ledger.record_intent(order, reserve_cash, reserve_qty).ok)
            self.assertTrue(
                ledger.apply_event(
                    config.run_id,
                    Group.HOLD,
                    events[index + 1],
                    (fill,),
                    ((order.id, OrderStatus.FILLED),),
                ).ok
            )

        report = build(ledger, config.run_id, {"incremental_cost_jpy": Decimal("0")})

        self.assertEqual(report["groups"]["HOLD"]["realized_pnl_jpy"], Decimal("38"))
        self.assertEqual(report["groups"]["HOLD"]["fees_jpy"], Decimal("3"))
        ledger.close()

    def test_json_output_deterministic(self):
        self.assertTrue(Engine(self.config, self.ledger).run(EVENTS).ok)
        report = self._report({"incremental_cost_jpy": Decimal("0")})
        first = render_json(report)
        self.assertEqual(first, render_json(report))
        self.assertTrue(first.endswith("\n"))
        self.assertIn('"subscription_funding_jpy": "0"', first)

    def test_halt_reason_is_in_report(self):
        self.assertTrue(Engine(self.config, self.ledger).run(EVENTS).ok)
        self.assertTrue(self.ledger.set_state(
            "report-run", RuntimeState.HALTED_DATA, "synthetic stale observation"
        ).ok)
        report = self._report({"incremental_cost_jpy": Decimal("0")})
        self.assertEqual(report["halt_reason"], "synthetic stale observation")

    def test_halted_empty_group_is_not_reported_as_no_trade(self):
        self.assertTrue(self.ledger.set_state(
            "report-run", RuntimeState.HALTED_DATA, "invalid first observation"
        ).ok)

        report = self._report({"incremental_cost_jpy": Decimal("0")})

        self.assertEqual(report["groups"]["HOLD"]["execution_status"], "HALTED")

    def test_candle_and_bid_ask_exit_marks_use_multiplicative_spread_and_slippage(self):
        config = replace(
            self.config,
            run_id="price-model",
            policy=replace(
                self.config.policy,
                candle_spread_bps=Decimal("1000"),
                max_slippage_bps=Decimal("500"),
                candle_liquidity_qty=Decimal("2"),
            ),
        )
        candle_events = tuple(
            replace(
                event,
                bid=None,
                ask=None,
                bid_qty=None,
                ask_qty=None,
                close=Decimal("10000"),
            )
            for event in EVENTS[:2]
        )
        quote_events = tuple(
            replace(
                event,
                bid=Decimal("9500"),
                ask=Decimal("10500"),
                bid_qty=Decimal("2"),
                ask_qty=Decimal("2"),
                close=Decimal("10000"),
            )
            for event in EVENTS[:2]
        )
        reports = []
        ledgers = []
        for name, events in (("candle", candle_events), ("quote", quote_events)):
            ledger = Ledger(Path(self.temp.name) / f"{name}-price.sqlite3")
            run_config = replace(config, run_id=f"price-model-{name}")
            self.assertTrue(ledger.initialize(run_config, tuple(Group)).ok)
            result = Engine(run_config, ledger).run(events)
            self.assertTrue(result.ok, result)
            reports.append(build(ledger, run_config.run_id, {"incremental_cost_jpy": Decimal("0")}))
            ledgers.append(ledger)

        candle_hold = reports[0]["groups"]["HOLD"]
        quote_hold = reports[1]["groups"]["HOLD"]
        self.assertEqual(ledgers[0].equity_points("price-model-candle", Group.HOLD)[-1]["mark_price"], "9025")
        self.assertEqual(ledgers[1].equity_points("price-model-quote", Group.HOLD)[-1]["mark_price"], "9025")
        self.assertEqual(candle_hold["nav_jpy"], quote_hold["nav_jpy"])
        self.assertEqual(candle_hold["max_drawdown_pct"], quote_hold["max_drawdown_pct"])
        self.assertEqual(candle_hold["nav_jpy"], Decimal("8168"))
        self.assertEqual(candle_hold["max_drawdown_pct"], Decimal("18.3200"))
        self.assertEqual(
            ledgers[0].equity_points("price-model-candle", Group.HOLD)[-1]["nav"],
            ledgers[1].equity_points("price-model-quote", Group.HOLD)[-1]["nav"],
        )
        self.assertEqual(candle_hold["nav_jpy"], Decimal("10000") + candle_hold["trading_pnl_jpy"])
        for ledger in ledgers:
            ledger.close()


if __name__ == "__main__":
    unittest.main()
