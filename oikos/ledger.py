from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from typing import Iterator

from .data import canonical_json
from .domain import (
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
                db.execute("UPDATE order_intent SET status=? WHERE intent_id=?", (status.value, intent_id))
                db.execute("INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)",
                           (intent_id, status.value, datetime.fromisoformat(row["created_at"]).isoformat()))
                if status in _TERMINAL:
                    db.execute("DELETE FROM reservation WHERE intent_id=?", (intent_id,))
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
                    reservation = db.execute("SELECT cash,qty FROM reservation WHERE intent_id=?", (intent.id,)).fetchone()
                    if reservation:
                        left = remaining - fill.qty
                        fraction = left / remaining if remaining else Decimal(0)
                        next_cash = Decimal(reservation["cash"]) * fraction
                        next_qty = Decimal(reservation["qty"]) * fraction
                        db.execute("UPDATE reservation SET cash=?,qty=? WHERE intent_id=?",
                                   (format(next_cash, "f"), format(next_qty, "f"), intent.id))
                for intent_id, status in transitions:
                    row = db.execute("SELECT status,created_at FROM order_intent WHERE intent_id=?", (intent_id,)).fetchone()
                    if row is None:
                        raise _Abort("INVALID_INPUT", "unknown order transition")
                    current = OrderStatus(row["status"])
                    if status != current and status not in _ALLOWED[current]:
                        raise _Abort("CONFLICT", f"invalid transition {current.value}->{status.value}")
                    db.execute("UPDATE order_intent SET status=? WHERE intent_id=?", (status.value, intent_id))
                    if status != current:
                        db.execute("INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)",
                                   (intent_id, status.value, event.available_at.isoformat()))
                    if status in _TERMINAL:
                        db.execute("DELETE FROM reservation WHERE intent_id=?", (intent_id,))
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
                return Result(None)
        except (sqlite3.Error, ValueError) as exc:
            return Result(None, "HALTED", str(exc))

    def state(self, run_id: str) -> RuntimeState:
        row = self.connection.execute("SELECT runtime_state FROM run WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise KeyError(run_id)
        return RuntimeState(row["runtime_state"])

    def set_state(self, run_id: str, state: RuntimeState, reason: str) -> Result[None]:
        row = self.connection.execute("SELECT runtime_state FROM run WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            return Result(None, "INVALID_INPUT", "unknown run")
        current = RuntimeState(row["runtime_state"])
        if current in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION} and state is RuntimeState.PAPER_ACTIVE:
            return Result(None, "HALTED", "halted state requires reconciliation")
        try:
            with self.transaction() as db:
                db.execute("UPDATE run SET runtime_state=?,state_reason=? WHERE run_id=?",
                           (state.value, reason, run_id))
                if state is RuntimeState.PAPER_PAUSED:
                    db.execute("UPDATE order_intent SET status=? WHERE run_id=? AND status IN (?,?)",
                               (OrderStatus.CANCELED.value, run_id, OrderStatus.OPEN.value, OrderStatus.PARTIAL.value))
                    db.execute("DELETE FROM reservation WHERE run_id=?", (run_id,))
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    @staticmethod
    def _active(db: sqlite3.Connection, run_id: str) -> bool:
        row = db.execute("SELECT runtime_state FROM run WHERE run_id=?", (run_id,)).fetchone()
        return row is not None and row["runtime_state"] == RuntimeState.PAPER_ACTIVE.value

    @staticmethod
    def _halt(db: sqlite3.Connection, run_id: str, reason: str) -> None:
        db.execute("UPDATE run SET runtime_state=?,state_reason=? WHERE run_id=?",
                   (RuntimeState.HALTED_RECONCILIATION.value, reason, run_id))
