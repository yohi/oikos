from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from typing import Iterator

from .data import canonical_json
from .domain import (
    Decision,
    Fill,
    Group,
    OrderIntent,
    OrderStatus,
    Portfolio,
    Result,
    RunConfig,
    RuntimeState,
    Side,
    Snapshot,
)

_TERMINAL = {OrderStatus.REJECTED, OrderStatus.FILLED, OrderStatus.CANCELED}
_ALLOWED = {
    OrderStatus.INTENT_RECORDED: {OrderStatus.OPEN, OrderStatus.REJECTED, OrderStatus.UNKNOWN},
    OrderStatus.OPEN: {OrderStatus.PARTIAL, OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.UNKNOWN},
    OrderStatus.PARTIAL: {OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.UNKNOWN},
    OrderStatus.UNKNOWN: set(),
    OrderStatus.REJECTED: set(),
    OrderStatus.FILLED: set(),
    OrderStatus.CANCELED: set(),
}


class _Abort(Exception):
    def __init__(self, code: str, reason: str, *, halt: bool = False):
        super().__init__(reason)
        self.code = code
        self.reason = reason
        self.halt = halt


def _cash_leg(side: Side, qty: Decimal, price: Decimal, fee: Decimal) -> Decimal:
    notional = qty * price
    if side is Side.BUY:
        return -notional.quantize(Decimal("1"), rounding=ROUND_CEILING) - fee
    return notional.quantize(Decimal("1"), rounding=ROUND_FLOOR) - fee


class Ledger:
    """SQLite-only authority for virtual balances, orders, reservations and checkpoints."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path, isolation_level=None)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA foreign_keys=ON")
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self._schema()

    def _schema(self) -> None:
        self.connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS run (
                run_id TEXT PRIMARY KEY,
                config_digest TEXT NOT NULL,
                config_json TEXT NOT NULL,
                mode TEXT NOT NULL,
                runtime_state TEXT NOT NULL,
                state_reason TEXT
            );
            CREATE TABLE IF NOT EXISTS portfolio_initial (
                run_id TEXT NOT NULL REFERENCES run(run_id),
                group_id TEXT NOT NULL,
                cash TEXT NOT NULL,
                inventory TEXT NOT NULL,
                PRIMARY KEY(run_id, group_id)
            );
            CREATE TABLE IF NOT EXISTS portfolio (
                run_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                cash TEXT NOT NULL,
                inventory TEXT NOT NULL,
                PRIMARY KEY(run_id, group_id),
                FOREIGN KEY(run_id, group_id) REFERENCES portfolio_initial(run_id, group_id)
            );
            CREATE TABLE IF NOT EXISTS order_intent (
                intent_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                snapshot_id TEXT NOT NULL,
                side TEXT NOT NULL,
                qty TEXT NOT NULL,
                limit_price TEXT,
                created_at TEXT NOT NULL,
                status TEXT NOT NULL,
                payload TEXT NOT NULL,
                FOREIGN KEY(run_id, group_id) REFERENCES portfolio_initial(run_id, group_id)
            );
            CREATE TABLE IF NOT EXISTS reservation (
                intent_id TEXT PRIMARY KEY REFERENCES order_intent(intent_id),
                run_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                cash TEXT NOT NULL,
                qty TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS fill (
                fill_id TEXT PRIMARY KEY,
                intent_id TEXT NOT NULL REFERENCES order_intent(intent_id),
                snapshot_id TEXT NOT NULL,
                qty TEXT NOT NULL,
                price TEXT NOT NULL,
                fee_jpy TEXT NOT NULL,
                filled_at TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS order_transition (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                intent_id TEXT NOT NULL REFERENCES order_intent(intent_id),
                status TEXT NOT NULL,
                at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS event_checkpoint (
                run_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event_at TEXT NOT NULL,
                PRIMARY KEY(run_id, group_id)
            );
            CREATE TABLE IF NOT EXISTS market_snapshot (
                run_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY(run_id, group_id, event_id)
            );
            CREATE TABLE IF NOT EXISTS run_identity (
                run_id TEXT PRIMARY KEY REFERENCES run(run_id),
                dataset_digest TEXT
            );
            CREATE TABLE IF NOT EXISTS decision (
                run_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                action TEXT NOT NULL,
                reason TEXT NOT NULL,
                target_fraction TEXT,
                PRIMARY KEY(run_id, group_id, event_id),
                FOREIGN KEY(run_id, group_id) REFERENCES portfolio_initial(run_id, group_id)
            );
            CREATE TABLE IF NOT EXISTS equity_snapshot (
                run_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event_at TEXT NOT NULL,
                cash TEXT NOT NULL,
                inventory TEXT NOT NULL,
                mark_price TEXT NOT NULL,
                nav TEXT NOT NULL,
                PRIMARY KEY(run_id, group_id, event_id),
                FOREIGN KEY(run_id, group_id) REFERENCES portfolio_initial(run_id, group_id)
            );
            """
        )

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            yield self.connection
            self.connection.execute("COMMIT")
        except BaseException:
            self.connection.execute("ROLLBACK")
            raise

    def close(self) -> None:
        if self.connection:
            self.connection.close()

    def initialize(self, config: RunConfig, groups: tuple[Group, ...]) -> Result[None]:
        if len(set(groups)) != len(groups) or not groups:
            return Result(None, "INVALID_INPUT", "groups must be unique and non-empty")
        config_json = canonical_json(config)
        digest = hashlib.sha256(config_json.encode("utf-8")).hexdigest()
        try:
            with self.transaction() as db:
                row = db.execute("SELECT config_digest FROM run WHERE run_id=?", (config.run_id,)).fetchone()
                if row:
                    if row["config_digest"] != digest:
                        db.execute(
                            "UPDATE run SET runtime_state=?, state_reason=? WHERE run_id=?",
                            (RuntimeState.HALTED_RECONCILIATION.value, "run config identity mismatch", config.run_id),
                        )
                        return Result(None, "CONFLICT", "run_id already bound to different immutable config")
                    existing = {
                        item["group_id"]
                        for item in db.execute("SELECT group_id FROM portfolio_initial WHERE run_id=?", (config.run_id,))
                    }
                    if existing != {group.value for group in groups}:
                        return Result(None, "CONFLICT", "run group set differs from initialized groups")
                    return Result(None)
                db.execute(
                    "INSERT INTO run VALUES(?,?,?,?,?,?)",
                    (config.run_id, digest, config_json, config.mode.value, RuntimeState.PAPER_ACTIVE.value, None),
                )
                for group in groups:
                    db.execute("INSERT INTO portfolio_initial VALUES(?,?,?,?)",
                               (config.run_id, group.value, "10000", "0"))
                    db.execute("INSERT INTO portfolio VALUES(?,?,?,?)",
                               (config.run_id, group.value, "10000", "0"))
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def portfolio(self, run_id: str, group: Group) -> Portfolio:
        row = self.connection.execute(
            "SELECT cash, inventory FROM portfolio WHERE run_id=? AND group_id=?", (run_id, group.value)
        ).fetchone()
        if row is None:
            raise KeyError(f"unknown run/group: {run_id}/{group.value}")
        reservations = self.connection.execute(
            "SELECT cash, qty FROM reservation WHERE run_id=? AND group_id=?", (run_id, group.value)
        ).fetchall()
        reserved_cash = sum((Decimal(item["cash"]) for item in reservations), Decimal(0))
        reserved_qty = sum((Decimal(item["qty"]) for item in reservations), Decimal(0))
        return Portfolio(Decimal(row["cash"]), Decimal(row["inventory"]), reserved_cash, reserved_qty)

    def record_intent(
        self, intent: OrderIntent, reserved_cash: Decimal = Decimal(0), reserved_qty: Decimal = Decimal(0)
    ) -> Result[None]:
        if reserved_cash < 0 or reserved_qty < 0:
            return Result(None, "INVALID_INPUT", "reservation cannot be negative")
        payload = canonical_json(intent)
        try:
            with self.transaction() as db:
                existing = db.execute("SELECT payload FROM order_intent WHERE intent_id=?", (intent.id,)).fetchone()
                if existing:
                    if existing["payload"] != payload:
                        self._halt(db, intent.run_id, "conflicting intent identity")
                        return Result(None, "CONFLICT", "intent id has conflicting payload")
                    return Result(None)
                if not self._active(db, intent.run_id):
                    return Result(None, "HALTED", "run is paused or halted")
                portfolio = db.execute(
                    "SELECT cash, inventory FROM portfolio WHERE run_id=? AND group_id=?",
                    (intent.run_id, intent.group.value),
                ).fetchone()
                if portfolio is None:
                    return Result(None, "INVALID_INPUT", "unknown run/group")
                reserved = db.execute(
                    "SELECT cash, qty FROM reservation WHERE run_id=? AND group_id=?",
                    (intent.run_id, intent.group.value),
                ).fetchall()
                already_cash = sum((Decimal(row["cash"]) for row in reserved), Decimal(0))
                already_qty = sum((Decimal(row["qty"]) for row in reserved), Decimal(0))
                if reserved_cash + already_cash > Decimal(portfolio["cash"]):
                    return Result(None, "INSUFFICIENT_BALANCE", "cash reservation exceeds free cash")
                if reserved_qty + already_qty > Decimal(portfolio["inventory"]):
                    return Result(None, "INSUFFICIENT_BALANCE", "quantity reservation exceeds inventory")
                db.execute(
                    "INSERT INTO order_intent VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (intent.id, intent.run_id, intent.group.value, intent.snapshot_id, intent.side.value,
                     format(intent.qty, "f"), None if intent.limit_price is None else format(intent.limit_price, "f"),
                     intent.created_at.isoformat(), OrderStatus.INTENT_RECORDED.value, payload),
                )
                db.execute("INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)",
                           (intent.id, OrderStatus.INTENT_RECORDED.value, intent.created_at.isoformat()))
                db.execute("INSERT INTO reservation VALUES(?,?,?,?,?)",
                           (intent.id, intent.run_id, intent.group.value, format(reserved_cash, "f"),
                            format(reserved_qty, "f")))
                db.execute("UPDATE order_intent SET status=? WHERE intent_id=?",
                           (OrderStatus.OPEN.value, intent.id))
                db.execute("INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)",
                           (intent.id, OrderStatus.OPEN.value, intent.created_at.isoformat()))
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def open_intents(self, run_id: str, group: Group) -> tuple[OrderIntent, ...]:
        rows = self.connection.execute(
            "SELECT * FROM order_intent WHERE run_id=? AND group_id=? AND status IN (?,?) ORDER BY intent_id",
            (run_id, group.value, OrderStatus.OPEN.value, OrderStatus.PARTIAL.value),
        ).fetchall()
        return tuple(self._row_intent(row) for row in rows)

    @staticmethod
    def _row_intent(row: sqlite3.Row) -> OrderIntent:
        return OrderIntent(row["intent_id"], row["run_id"], Group(row["group_id"]), row["snapshot_id"],
                           Side(row["side"]), Decimal(row["qty"]),
                           None if row["limit_price"] is None else Decimal(row["limit_price"]),
                           datetime.fromisoformat(row["created_at"]), OrderStatus(row["status"]))

    def get_intent(self, intent_id: str) -> OrderIntent:
        row = self.connection.execute("SELECT * FROM order_intent WHERE intent_id=?", (intent_id,)).fetchone()
        if row is None:
            raise KeyError(intent_id)
        return self._row_intent(row)

    def reservation(self, intent_id: str) -> tuple[Decimal, Decimal]:
        row = self.connection.execute(
            "SELECT cash,qty FROM reservation WHERE intent_id=?", (intent_id,)
        ).fetchone()
        return (Decimal(0), Decimal(0)) if row is None else (Decimal(row["cash"]), Decimal(row["qty"]))

    def transition(self, intent_id: str, status: OrderStatus) -> Result[None]:
        try:
            with self.transaction() as db:
                row = db.execute("SELECT * FROM order_intent WHERE intent_id=?", (intent_id,)).fetchone()
                if row is None:
                    return Result(None, "INVALID_INPUT", "unknown intent")
                current = OrderStatus(row["status"])
                if status == current:
                    return Result(None)
                if status not in _ALLOWED[current]:
                    return Result(None, "CONFLICT", f"invalid transition {current.value}->{status.value}")
                filled_qty = sum(
                    (Decimal(item["qty"]) for item in db.execute(
                        "SELECT qty FROM fill WHERE intent_id=?", (intent_id,)
                    )),
                    Decimal(0),
                )
                if status is OrderStatus.FILLED and filled_qty != Decimal(row["qty"]):
                    return Result(None, "CONFLICT", "FILLED transition requires the full intent quantity")
                if status is OrderStatus.PARTIAL and not (Decimal(0) < filled_qty < Decimal(row["qty"])):
                    return Result(None, "CONFLICT", "PARTIAL transition requires a nonzero remaining quantity")
                db.execute("UPDATE order_intent SET status=? WHERE intent_id=?", (status.value, intent_id))
                db.execute("INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)",
                           (intent_id, status.value, datetime.fromisoformat(row["created_at"]).isoformat()))
                if status in _TERMINAL:
                    db.execute("DELETE FROM reservation WHERE intent_id=?", (intent_id,))
                if status is OrderStatus.UNKNOWN:
                    self._halt(db, row["run_id"], "order entered UNKNOWN state")
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def apply_event(
        self,
        run_id: str,
        group: Group,
        event: Snapshot,
        fills: tuple[Fill, ...],
        transitions: tuple[tuple[str, OrderStatus], ...],
    ) -> Result[None]:
        payload_event = canonical_json(event)
        try:
            with self.transaction() as db:
                prior = db.execute(
                    "SELECT event_id FROM event_checkpoint WHERE run_id=? AND group_id=?", (run_id, group.value)
                ).fetchone()
                if prior and prior["event_id"] == event.id:
                    saved_event = db.execute(
                        "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? AND event_id=?",
                        (run_id, group.value, event.id),
                    ).fetchone()
                    if saved_event is None or saved_event["payload"] != payload_event:
                        raise _Abort("CONFLICT", "checkpoint event id has conflicting snapshot payload", halt=True)
                    for fill in fills:
                        row = db.execute("SELECT payload FROM fill WHERE fill_id=?", (fill.id,)).fetchone()
                        if row is None or row["payload"] != canonical_json(fill):
                            return Result(None, "CONFLICT", "duplicate event conflicts with committed fill")
                    return Result(None)
                if prior:
                    previous_event = db.execute(
                        "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? AND event_id=?",
                        (run_id, group.value, prior["event_id"]),
                    ).fetchone()
                    if previous_event:
                        prev = json.loads(previous_event["payload"])
                        if event.available_at.isoformat() <= prev["available_at"]:
                            self._halt(db, run_id, "out-of-order event checkpoint")
                            return Result(None, "CONFLICT", "event checkpoint cannot move backward")
                if not self._active(db, run_id):
                    return Result(None, "HALTED", "run is paused or halted")
                db.execute("INSERT INTO market_snapshot VALUES(?,?,?,?)",
                           (run_id, group.value, event.id, payload_event))
                for fill in fills:
                    intent_row = db.execute("SELECT * FROM order_intent WHERE intent_id=?", (fill.intent_id,)).fetchone()
                    if intent_row is None or intent_row["run_id"] != run_id or intent_row["group_id"] != group.value:
                        raise _Abort("CONFLICT", "fill does not belong to run/group")
                    intent = self._row_intent(intent_row)
                    if intent.status not in {OrderStatus.OPEN, OrderStatus.PARTIAL}:
                        raise _Abort("CONFLICT", "fill applied to non-open intent")
                    if fill.snapshot_id != event.id or event.available_at <= intent.created_at:
                        raise _Abort("CONFLICT", "fill is not from a later eligible event")
                    existing = db.execute("SELECT payload FROM fill WHERE fill_id=?", (fill.id,)).fetchone()
                    if existing:
                        if existing["payload"] != canonical_json(fill):
                            raise _Abort("CONFLICT", "fill id has conflicting payload", halt=True)
                        continue
                    remaining = intent.qty - sum(
                        (Decimal(row["qty"]) for row in db.execute(
                            "SELECT qty FROM fill WHERE intent_id=?", (intent.id,)
                        )), Decimal(0)
                    )
                    if fill.qty <= 0 or fill.qty > remaining or fill.price <= 0:
                        raise _Abort("INVALID_INPUT", "fill quantity/price/fee outside intent")
                    reservation = db.execute(
                        "SELECT cash,qty FROM reservation WHERE intent_id=?", (intent.id,)
                    ).fetchone()
                    if reservation is None:
                        raise _Abort("CONFLICT", "fill has no active reservation")
                    if intent.side is Side.BUY:
                        reserved_cash = Decimal(reservation["cash"])
                        if self._ceil_jpy(fill.qty * fill.price) + max(Decimal(0), fill.fee_jpy) > reserved_cash:
                            raise _Abort("INSUFFICIENT_BALANCE", "fill exceeds reserved cash")
                    elif fill.qty > Decimal(reservation["qty"]):
                        raise _Abort("INSUFFICIENT_BALANCE", "fill exceeds reserved inventory")
                    portfolio = db.execute(
                        "SELECT cash,inventory FROM portfolio WHERE run_id=? AND group_id=?", (run_id, group.value)
                    ).fetchone()
                    new_cash = Decimal(portfolio["cash"]) + _cash_leg(intent.side, fill.qty, fill.price, fill.fee_jpy)
                    new_inventory = Decimal(portfolio["inventory"]) + (
                        fill.qty if intent.side is Side.BUY else -fill.qty
                    )
                    if new_cash < 0 or new_inventory < 0:
                        raise _Abort("INSUFFICIENT_BALANCE", "fill would create a negative balance")
                    db.execute("INSERT INTO fill VALUES(?,?,?,?,?,?,?,?)",
                               (fill.id, fill.intent_id, fill.snapshot_id, format(fill.qty, "f"),
                                format(fill.price, "f"), format(fill.fee_jpy, "f"), fill.filled_at.isoformat(),
                                canonical_json(fill)))
                    db.execute("UPDATE portfolio SET cash=?, inventory=? WHERE run_id=? AND group_id=?",
                               (format(new_cash, "f"), format(new_inventory, "f"), run_id, group.value))
                    if reservation:
                        left = remaining - fill.qty
                        fraction = left / remaining if remaining else Decimal(0)
                        next_cash = Decimal(reservation["cash"]) * fraction
                        next_qty = Decimal(reservation["qty"]) * fraction
                        db.execute("UPDATE reservation SET cash=?,qty=? WHERE intent_id=?",
                                   (format(next_cash, "f"), format(next_qty, "f"), intent.id))
                for intent_id, status in transitions:
                    row = db.execute(
                        "SELECT status,created_at,qty FROM order_intent WHERE intent_id=?", (intent_id,)
                    ).fetchone()
                    if row is None:
                        raise _Abort("INVALID_INPUT", "unknown order transition")
                    current = OrderStatus(row["status"])
                    if status != current and status not in _ALLOWED[current]:
                        raise _Abort("CONFLICT", f"invalid transition {current.value}->{status.value}")
                    filled_qty = sum(
                        (Decimal(item["qty"]) for item in db.execute(
                            "SELECT qty FROM fill WHERE intent_id=?", (intent_id,)
                        )),
                        Decimal(0),
                    )
                    order_qty = Decimal(row["qty"])
                    if status is OrderStatus.FILLED and filled_qty != order_qty:
                        raise _Abort("CONFLICT", "FILLED transition requires the full intent quantity")
                    if status is OrderStatus.PARTIAL and not (Decimal(0) < filled_qty < order_qty):
                        raise _Abort("CONFLICT", "PARTIAL transition requires a nonzero remaining quantity")
                    db.execute("UPDATE order_intent SET status=? WHERE intent_id=?", (status.value, intent_id))
                    if status != current:
                        db.execute("INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)",
                                   (intent_id, status.value, event.available_at.isoformat()))
                    if status in _TERMINAL:
                        db.execute("DELETE FROM reservation WHERE intent_id=?", (intent_id,))
                    if status is OrderStatus.UNKNOWN:
                        self._halt(db, run_id, "order entered UNKNOWN state")
                db.execute(
                    "INSERT INTO event_checkpoint VALUES(?,?,?,?) ON CONFLICT(run_id,group_id) "
                    "DO UPDATE SET event_id=excluded.event_id,event_at=excluded.event_at",
                    (run_id, group.value, event.id, event.available_at.isoformat()),
                )
            return Result(None)
        except _Abort as exc:
            if exc.halt:
                self.set_state(run_id, RuntimeState.HALTED_RECONCILIATION, exc.reason)
            return Result(None, exc.code, exc.reason)
        except (sqlite3.Error, ArithmeticError, ValueError) as exc:
            return Result(None, "HALTED", str(exc))

    def checkpoint(self, run_id: str, group: Group) -> str | None:
        row = self.connection.execute(
            "SELECT event_id FROM event_checkpoint WHERE run_id=? AND group_id=?", (run_id, group.value)
        ).fetchone()
        return None if row is None else row["event_id"]

    def checkpoint_at(self, run_id: str, group: Group) -> datetime | None:
        row = self.connection.execute(
            "SELECT event_at FROM event_checkpoint WHERE run_id=? AND group_id=?", (run_id, group.value)
        ).fetchone()
        return None if row is None else datetime.fromisoformat(row["event_at"])

    def fills(self, run_id: str, group: Group | None = None) -> tuple[Fill, ...]:
        if group is None:
            rows = self.connection.execute(
                "SELECT f.* FROM fill f JOIN order_intent i ON i.intent_id=f.intent_id "
                "WHERE i.run_id=? ORDER BY f.filled_at,f.fill_id", (run_id,)
            ).fetchall()
        else:
            rows = self.connection.execute(
                "SELECT f.* FROM fill f JOIN order_intent i ON i.intent_id=f.intent_id "
                "WHERE i.run_id=? AND i.group_id=? ORDER BY f.filled_at,f.fill_id",
                (run_id, group.value),
            ).fetchall()
        return tuple(Fill(row["fill_id"], row["intent_id"], row["snapshot_id"], Decimal(row["qty"]),
                          Decimal(row["price"]), Decimal(row["fee_jpy"]),
                          datetime.fromisoformat(row["filled_at"])) for row in rows)

    def record_decision(self, run_id: str, decision: Decision) -> Result[None]:
        try:
            with self.transaction() as db:
                prior = db.execute(
                    "SELECT action,reason,target_fraction FROM decision "
                    "WHERE run_id=? AND group_id=? AND event_id=?",
                    (run_id, decision.group.value, decision.snapshot_id),
                ).fetchone()
                payload = (
                    decision.action,
                    decision.reason,
                    None if decision.target_fraction is None else format(decision.target_fraction, "f"),
                )
                if prior:
                    if tuple(prior) != payload:
                        self._halt(db, run_id, "conflicting decision for snapshot")
                        return Result(None, "CONFLICT", "decision identity has conflicting payload")
                    return Result(None)
                db.execute("INSERT INTO decision VALUES(?,?,?,?,?,?)",
                           (run_id, decision.group.value, decision.snapshot_id, *payload))
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def decisions(self, run_id: str, group: Group | None = None) -> tuple[dict[str, str | None], ...]:
        if group is None:
            rows = self.connection.execute(
                "SELECT * FROM decision WHERE run_id=? ORDER BY event_id,group_id", (run_id,)
            ).fetchall()
        else:
            rows = self.connection.execute(
                "SELECT * FROM decision WHERE run_id=? AND group_id=? ORDER BY event_id",
                (run_id, group.value),
            ).fetchall()
        return tuple(dict(row) for row in rows)

    def record_equity(self, run_id: str, group: Group, event: Snapshot, mark_price: Decimal) -> Result[None]:
        portfolio = self.portfolio(run_id, group)
        nav = portfolio.cash + portfolio.inventory * mark_price
        values = (event.event_at.isoformat(), format(portfolio.cash, "f"), format(portfolio.inventory, "f"),
                  format(mark_price, "f"), format(nav, "f"))
        try:
            with self.transaction() as db:
                prior = db.execute(
                    "SELECT event_at,cash,inventory,mark_price,nav FROM equity_snapshot "
                    "WHERE run_id=? AND group_id=? AND event_id=?",
                    (run_id, group.value, event.id),
                ).fetchone()
                if prior:
                    if tuple(prior) != values:
                        self._halt(db, run_id, "conflicting equity snapshot")
                        return Result(None, "CONFLICT", "equity snapshot identity conflict")
                    return Result(None)
                db.execute("INSERT INTO equity_snapshot VALUES(?,?,?,?,?,?,?,?)",
                           (run_id, group.value, event.id, *values))
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def equity_points(self, run_id: str, group: Group) -> tuple[dict[str, str], ...]:
        rows = self.connection.execute(
            "SELECT event_id,event_at,cash,inventory,mark_price,nav FROM equity_snapshot "
            "WHERE run_id=? AND group_id=? ORDER BY event_at,event_id",
            (run_id, group.value),
        ).fetchall()
        return tuple(dict(row) for row in rows)

    def latest_snapshot(self, run_id: str, group: Group) -> Snapshot | None:
        row = self.connection.execute(
            "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? "
            "ORDER BY rowid DESC LIMIT 1",
            (run_id, group.value),
        ).fetchone()
        if row is None:
            return None
        raw = json.loads(row["payload"])
        return Snapshot(
            raw["id"], raw["pair"], datetime.fromisoformat(raw["event_at"].replace("Z", "+00:00")),
            datetime.fromisoformat(raw["available_at"].replace("Z", "+00:00")),
            datetime.fromisoformat(raw["ingested_at"].replace("Z", "+00:00")),
            None if raw["bid"] is None else Decimal(raw["bid"]),
            None if raw["ask"] is None else Decimal(raw["ask"]),
            None if raw["bid_qty"] is None else Decimal(raw["bid_qty"]),
            None if raw["ask_qty"] is None else Decimal(raw["ask_qty"]),
            None if raw["close"] is None else Decimal(raw["close"]),
            raw["closed"],
        )

    def set_dataset_digest(self, run_id: str, digest: str) -> Result[None]:
        try:
            with self.transaction() as db:
                row = db.execute("SELECT dataset_digest FROM run_identity WHERE run_id=?", (run_id,)).fetchone()
                if row is not None and row["dataset_digest"] not in {None, digest}:
                    self._halt(db, run_id, "dataset digest mismatch")
                    return Result(None, "CONFLICT", "run is bound to another dataset")
                db.execute(
                    "INSERT INTO run_identity VALUES(?,?) ON CONFLICT(run_id) "
                    "DO UPDATE SET dataset_digest=excluded.dataset_digest",
                    (run_id, digest),
                )
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def identity(self, run_id: str) -> dict[str, str | None]:
        run = self.connection.execute("SELECT * FROM run WHERE run_id=?", (run_id,)).fetchone()
        if run is None:
            raise KeyError(run_id)
        dataset = self.connection.execute("SELECT dataset_digest FROM run_identity WHERE run_id=?", (run_id,)).fetchone()
        return {
            "config_digest": run["config_digest"],
            "config_json": run["config_json"],
            "mode": run["mode"],
            "dataset_digest": None if dataset is None else dataset["dataset_digest"],
        }

    def reconcile(self, run_id: str) -> Result[None]:
        try:
            with self.transaction() as db:
                groups = db.execute("SELECT group_id,cash,inventory FROM portfolio WHERE run_id=?", (run_id,)).fetchall()
                if not groups:
                    return Result(None, "INVALID_INPUT", "unknown run")
                for group_row in groups:
                    group_id = group_row["group_id"]
                    initial = db.execute(
                        "SELECT cash,inventory FROM portfolio_initial WHERE run_id=? AND group_id=?",
                        (run_id, group_id),
                    ).fetchone()
                    cash, inventory = Decimal(initial["cash"]), Decimal(initial["inventory"])
                    fills = db.execute(
                        "SELECT f.qty,f.price,f.fee_jpy,i.side FROM fill f JOIN order_intent i "
                        "ON i.intent_id=f.intent_id WHERE i.run_id=? AND i.group_id=? ORDER BY f.rowid",
                        (run_id, group_id),
                    ).fetchall()
                    for fill in fills:
                        qty, price, fee = Decimal(fill["qty"]), Decimal(fill["price"]), Decimal(fill["fee_jpy"])
                        side = Side(fill["side"])
                        cash += _cash_leg(side, qty, price, fee)
                        inventory += qty if side is Side.BUY else -qty
                    if cash != Decimal(group_row["cash"]) or inventory != Decimal(group_row["inventory"]):
                        self._halt(db, run_id, "portfolio projection mismatch")
                        return Result(None, "HALTED", f"projection mismatch for {group_id}")
                    if cash < 0 or inventory < 0:
                        self._halt(db, run_id, "negative reconstructed balance")
                        return Result(None, "HALTED", f"negative balance for {group_id}")
                    reservations = db.execute(
                        "SELECT cash,qty FROM reservation WHERE run_id=? AND group_id=?",
                        (run_id, group_id),
                    ).fetchall()
                    reserved_cash = sum((Decimal(item["cash"]) for item in reservations), Decimal(0))
                    reserved_qty = sum((Decimal(item["qty"]) for item in reservations), Decimal(0))
                    if (
                        reserved_cash < 0 or reserved_qty < 0
                        or reserved_cash > cash or reserved_qty > inventory
                    ):
                        self._halt(db, run_id, "reservation projection mismatch")
                        return Result(None, "HALTED", f"reservation mismatch for {group_id}")
                    intents = db.execute(
                        "SELECT intent_id,qty,status FROM order_intent WHERE run_id=? AND group_id=?",
                        (run_id, group_id),
                    ).fetchall()
                    for intent in intents:
                        filled_qty = sum(
                            (Decimal(item["qty"]) for item in db.execute(
                                "SELECT qty FROM fill WHERE intent_id=?", (intent["intent_id"],)
                            )),
                            Decimal(0),
                        )
                        status = OrderStatus(intent["status"])
                        has_reservation = db.execute(
                            "SELECT 1 FROM reservation WHERE intent_id=?", (intent["intent_id"],)
                        ).fetchone() is not None
                        if status is OrderStatus.UNKNOWN:
                            self._halt(db, run_id, "unknown order requires manual reconciliation")
                            return Result(None, "HALTED", "UNKNOWN order blocks restart")
                        if status is OrderStatus.FILLED and filled_qty != Decimal(intent["qty"]):
                            self._halt(db, run_id, "filled intent quantity mismatch")
                            return Result(None, "HALTED", "FILLED order has an incomplete quantity")
                        if status in {OrderStatus.OPEN, OrderStatus.PARTIAL} and not has_reservation:
                            self._halt(db, run_id, "open intent is missing reservation")
                            return Result(None, "HALTED", "open intent has no reservation")
                        if status in _TERMINAL and has_reservation:
                            self._halt(db, run_id, "terminal intent retains reservation")
                            return Result(None, "HALTED", "terminal intent has a reservation")
                checkpoint_rows = db.execute(
                    "SELECT group_id,event_id FROM event_checkpoint WHERE run_id=?", (run_id,)
                ).fetchall()
                for checkpoint in checkpoint_rows:
                    exists = db.execute(
                        "SELECT 1 FROM market_snapshot WHERE run_id=? AND group_id=? AND event_id=?",
                        (run_id, checkpoint["group_id"], checkpoint["event_id"]),
                    ).fetchone()
                    if exists is None:
                        self._halt(db, run_id, "checkpoint refers to missing market snapshot")
                        return Result(None, "HALTED", "checkpoint has no persisted snapshot")
                return Result(None)
        except (sqlite3.Error, ValueError) as exc:
            return Result(None, "HALTED", str(exc))

    def state(self, run_id: str) -> RuntimeState:
        row = self.connection.execute("SELECT runtime_state FROM run WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise KeyError(run_id)
        return RuntimeState(row["runtime_state"])

    def state_reason(self, run_id: str) -> str | None:
        row = self.connection.execute("SELECT state_reason FROM run WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise KeyError(run_id)
        return row["state_reason"]

    def set_state(self, run_id: str, state: RuntimeState, reason: str) -> Result[None]:
        row = self.connection.execute("SELECT runtime_state FROM run WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            return Result(None, "INVALID_INPUT", "unknown run")
        current = RuntimeState(row["runtime_state"])
        if state is current:
            return Result(None)
        if current in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION} and state is not current:
            return Result(None, "HALTED", "halted state cannot be cleared by pause/resume")
        if state is RuntimeState.PAPER_ACTIVE and current is not RuntimeState.PAPER_PAUSED:
            return Result(None, "CONFLICT", "resume requires a durably paused run")
        if state is RuntimeState.PAPER_PAUSED and current is not RuntimeState.PAPER_ACTIVE:
            return Result(None, "CONFLICT", "pause requires an active run")
        if state is RuntimeState.PAPER_ACTIVE and current is RuntimeState.PAPER_PAUSED:
            reconciled = self.reconcile(run_id)
            if not reconciled.ok:
                return reconciled
        try:
            with self.transaction() as db:
                run_row = db.execute("SELECT config_json FROM run WHERE run_id=?", (run_id,)).fetchone()
                db.execute("UPDATE run SET runtime_state=?,state_reason=? WHERE run_id=?",
                           (state.value, reason, run_id))
                cancel_on_pause = json.loads(run_row["config_json"])["policy"]["cancel_on_pause"]
                if state is RuntimeState.PAPER_PAUSED and cancel_on_pause:
                    rows = db.execute(
                        "SELECT intent_id FROM order_intent WHERE run_id=? AND status IN (?,?)",
                        (run_id, OrderStatus.OPEN.value, OrderStatus.PARTIAL.value),
                    ).fetchall()
                    for intent in rows:
                        db.execute("UPDATE order_intent SET status=? WHERE intent_id=?",
                                   (OrderStatus.CANCELED.value, intent["intent_id"]))
                        db.execute("INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)",
                                   (intent["intent_id"], OrderStatus.CANCELED.value,
                                    datetime.now(timezone.utc).isoformat()))
                    db.execute("DELETE FROM reservation WHERE run_id=?", (run_id,))
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    @staticmethod
    def _active(db: sqlite3.Connection, run_id: str) -> bool:
        row = db.execute("SELECT runtime_state FROM run WHERE run_id=?", (run_id,)).fetchone()
        return row is not None and row["runtime_state"] == RuntimeState.PAPER_ACTIVE.value

    @staticmethod
    def _ceil_jpy(value: Decimal) -> Decimal:
        return value.quantize(Decimal("1"), rounding=ROUND_CEILING)

    @staticmethod
    def _halt(db: sqlite3.Connection, run_id: str, reason: str) -> None:
        db.execute("UPDATE run SET runtime_state=?,state_reason=? WHERE run_id=?",
                   (RuntimeState.HALTED_RECONCILIATION.value, reason, run_id))
