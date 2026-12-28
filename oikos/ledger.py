from __future__ import annotations

import hashlib
import json
import os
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

if os.name == "nt":
    import msvcrt
else:
    import fcntl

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
_ORDER_STATUS_UPDATE = "UPDATE order_intent SET status=? WHERE intent_id=?"
_ORDER_TRANSITION_INSERT = "INSERT INTO order_transition(intent_id,status,at) VALUES(?,?,?)"
_RUN_STATE_SELECT = "SELECT runtime_state FROM run WHERE run_id=?"
_FILL_QTY_SELECT = "SELECT qty FROM fill WHERE intent_id=?"
_INTENT_SELECT = "SELECT * FROM order_intent WHERE intent_id=?"
_CHECKPOINT_EVENT_SELECT = "SELECT event_id FROM event_checkpoint WHERE run_id=? AND group_id=?"
_UTC_OFFSET_SUFFIX = "+00:00"


def _dict_row(cursor: sqlite3.Cursor, values: tuple[object, ...]) -> dict[str, object]:
    return dict(zip((column[0] for column in cursor.description), values))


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
        self.path = Path(path).resolve()
        if not self.path.is_relative_to(Path.cwd().resolve()):
            raise ValueError("database path must stay within the current working directory")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path, isolation_level=None, uri=False)
        self.connection.row_factory = _dict_row
        self.connection.execute("PRAGMA foreign_keys=ON")
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self._schema()
        self._writer_lock_fds: dict[str, int] = {}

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
            CREATE TABLE IF NOT EXISTS dataset_provenance (
                run_id TEXT PRIMARY KEY REFERENCES run(run_id),
                provenance_json TEXT NOT NULL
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
    def transaction(self, run_id: str) -> Iterator[sqlite3.Connection]:
        if run_id not in self._writer_lock_fds:
            raise RuntimeError("transaction requires active run writer ownership")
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
            self.connection = None
        for fd in self._writer_lock_fds.values():
            self._unlock_fd(fd)
            os.close(fd)
        self._writer_lock_fds.clear()

    @contextmanager
    def read_snapshot(self) -> Iterator[Ledger]:
        connection = sqlite3.connect(
            f"{self.path.as_uri()}?mode=ro",
            isolation_level=None,
            uri=True,
        )
        connection.row_factory = _dict_row
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        reader = object.__new__(Ledger)
        reader.path = self.path
        reader.connection = connection
        reader._writer_lock_fds = {}
        try:
            yield reader
        finally:
            connection.execute("ROLLBACK")
            connection.close()

    @staticmethod
    def _lock_fd(fd: int) -> None:
        if os.name == "nt":
            if os.fstat(fd).st_size == 0:
                os.write(fd, b"\0")
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    @staticmethod
    def _unlock_fd(fd: int) -> None:
        if os.name == "nt":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)

    def _acquire_writer_lock(self, run_id: str) -> bool:
        if run_id in self._writer_lock_fds:
            return True
        suffix = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:24]
        path = self.path.with_name(f".{self.path.name}.{suffix}.writer-lock")
        try:
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
        except OSError:
            return False
        try:
            self._lock_fd(fd)
        except OSError:
            os.close(fd)
            return False
        self._writer_lock_fds[run_id] = fd
        return True

    def _release_writer_lock(self, run_id: str) -> None:
        fd = self._writer_lock_fds.pop(run_id, None)
        if fd is not None:
            self._unlock_fd(fd)
            os.close(fd)

    def _owns_writer(self, run_id: str) -> bool:
        return run_id in self._writer_lock_fds

    def initialize(self, config: RunConfig, groups: tuple[Group, ...]) -> Result[None]:
        if len(set(groups)) != len(groups) or not groups:
            return Result(None, "INVALID_INPUT", "groups must be unique and non-empty")
        already_owned = self._owns_writer(config.run_id)
        if not self._acquire_writer_lock(config.run_id):
            return Result(None, "CONFLICT", "run already has an active ledger writer")
        config_json = canonical_json(config)
        digest = hashlib.sha256(config_json.encode("utf-8")).hexdigest()
        initialized = False
        try:
            with self.transaction(config.run_id) as db:
                row = db.execute("SELECT config_digest FROM run WHERE run_id=?", (config.run_id,)).fetchone()
                if row:
                    if row["config_digest"] != digest:
                        self._halt(db, config.run_id, "run config identity mismatch")
                        return Result(None, "CONFLICT", "run_id already bound to different immutable config")
                    existing = {
                        item["group_id"]
                        for item in db.execute("SELECT group_id FROM portfolio_initial WHERE run_id=?", (config.run_id,))
                    }
                    if existing != {group.value for group in groups}:
                        self._halt(db, config.run_id, "run group identity mismatch")
                        return Result(None, "CONFLICT", "run group set differs from initialized groups")
                    initialized = True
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
            initialized = True
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))
        finally:
            if not initialized and not already_owned:
                self._release_writer_lock(config.run_id)

    def claim_writer(self, run_id: str) -> Result[None]:
        already_owned = self._owns_writer(run_id)
        if not self._acquire_writer_lock(run_id):
            return Result(None, "CONFLICT", "run already has an active ledger writer")
        run = self.connection.execute(
            "SELECT 1 FROM run WHERE run_id=?", (run_id,)
        ).fetchone()
        groups = self.connection.execute(
            "SELECT 1 FROM portfolio_initial WHERE run_id=? LIMIT 1", (run_id,)
        ).fetchone()
        if run is None or groups is None:
            if not already_owned:
                self._release_writer_lock(run_id)
            return Result(None, "INVALID_INPUT", "unknown or uninitialized run")
        return Result(None)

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
        if not self._owns_writer(intent.run_id):
            return Result(None, "CONFLICT", "intent write requires active run writer ownership")
        if reserved_cash < 0 or reserved_qty < 0:
            return Result(None, "INVALID_INPUT", "reservation cannot be negative")
        payload = canonical_json(intent)
        try:
            with self.transaction(intent.run_id) as db:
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
                db.execute(_ORDER_TRANSITION_INSERT,
                           (intent.id, OrderStatus.INTENT_RECORDED.value, intent.created_at.isoformat()))
                db.execute("INSERT INTO reservation VALUES(?,?,?,?,?)",
                           (intent.id, intent.run_id, intent.group.value, format(reserved_cash, "f"),
                            format(reserved_qty, "f")))
                db.execute(_ORDER_STATUS_UPDATE,
                           (OrderStatus.OPEN.value, intent.id))
                db.execute(_ORDER_TRANSITION_INSERT,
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
        row = dict(row)
        return OrderIntent(row["intent_id"], row["run_id"], Group(row["group_id"]), row["snapshot_id"],
                           Side(row["side"]), Decimal(row["qty"]),
                           None if row["limit_price"] is None else Decimal(row["limit_price"]),
                           datetime.fromisoformat(row["created_at"]), OrderStatus(row["status"]))

    def get_intent(self, intent_id: str) -> OrderIntent:
        row = self.connection.execute(_INTENT_SELECT, (intent_id,)).fetchone()
        if row is None:
            raise KeyError(intent_id)
        return self._row_intent(row)

    def reservation(self, intent_id: str) -> tuple[Decimal, Decimal]:
        row = self.connection.execute(
            "SELECT cash,qty FROM reservation WHERE intent_id=?", (intent_id,)
        ).fetchone()
        return (Decimal(0), Decimal(0)) if row is None else (Decimal(row["cash"]), Decimal(row["qty"]))

    def transition(self, intent_id: str, status: OrderStatus) -> Result[None]:
        intent_row = self.connection.execute(
            "SELECT run_id FROM order_intent WHERE intent_id=?", (intent_id,)
        ).fetchone()
        if intent_row is None:
            return Result(None, "INVALID_INPUT", "unknown intent")
        if intent_row["run_id"] not in self._writer_lock_fds:
            return Result(None, "CONFLICT", "transition requires active run writer ownership")
        try:
            with self.transaction(intent_row["run_id"]) as db:
                row = db.execute(_INTENT_SELECT, (intent_id,)).fetchone()
                if row is None:
                    return Result(None, "INVALID_INPUT", "unknown intent")
                current = OrderStatus(row["status"])
                if status == current:
                    return Result(None)
                if status not in _ALLOWED[current]:
                    return Result(None, "CONFLICT", f"invalid transition {current.value}->{status.value}")
                filled_qty = sum(
                    (Decimal(item["qty"]) for item in db.execute(
                        _FILL_QTY_SELECT, (intent_id,)
                    )),
                    Decimal(0),
                )
                if status is OrderStatus.FILLED and filled_qty != Decimal(row["qty"]):
                    return Result(None, "CONFLICT", "FILLED transition requires the full intent quantity")
                if status is OrderStatus.PARTIAL and not (Decimal(0) < filled_qty < Decimal(row["qty"])):
                    return Result(None, "CONFLICT", "PARTIAL transition requires a nonzero remaining quantity")
                db.execute(_ORDER_STATUS_UPDATE, (status.value, intent_id))
                db.execute(_ORDER_TRANSITION_INSERT,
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
        if not self._owns_writer(run_id):
            return Result(None, "CONFLICT", "event write requires active run writer ownership")
        payload_event = canonical_json(event)
        try:
            with self.transaction(run_id) as db:
                duplicate = self._duplicate_event_result(db, run_id, group, event, fills, payload_event)
                if duplicate is not None:
                    return duplicate
                checkpoint = self._checkpoint_order_result(db, run_id, group, event)
                if checkpoint is not None:
                    return checkpoint
                if not self._active(db, run_id):
                    return Result(None, "HALTED", "run is paused or halted")
                db.execute("INSERT INTO market_snapshot VALUES(?,?,?,?)",
                           (run_id, group.value, event.id, payload_event))
                self._apply_fills(db, run_id, group, event, fills)
                self._apply_transitions(db, run_id, group, event, transitions)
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

    def _duplicate_event_result(
        self,
        db: sqlite3.Connection,
        run_id: str,
        group: Group,
        event: Snapshot,
        fills: tuple[Fill, ...],
        payload_event: str,
    ) -> Result[None] | None:
        saved_event = db.execute(
            "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? AND event_id=?",
            (run_id, group.value, event.id),
        ).fetchone()
        if saved_event is None:
            return None
        if not self._snapshot_payload_matches(saved_event["payload"], payload_event):
            raise _Abort("CONFLICT", "committed event id has conflicting snapshot payload", halt=True)
        for fill in fills:
            row = db.execute("SELECT payload FROM fill WHERE fill_id=?", (fill.id,)).fetchone()
            if row is None or row["payload"] != canonical_json(fill):
                return Result(None, "CONFLICT", "duplicate event conflicts with committed fill")
        return Result(None)

    def _checkpoint_order_result(
        self, db: sqlite3.Connection, run_id: str, group: Group, event: Snapshot
    ) -> Result[None] | None:
        prior = db.execute(_CHECKPOINT_EVENT_SELECT, (run_id, group.value)).fetchone()
        if prior is None:
            return None
        previous_event = db.execute(
            "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? AND event_id=?",
            (run_id, group.value, prior["event_id"]),
        ).fetchone()
        if previous_event and event.available_at <= datetime.fromisoformat(
            json.loads(previous_event["payload"])["available_at"].replace("Z", "+00:00")
        ):
            self._halt(db, run_id, "out-of-order event checkpoint")
            return Result(None, "CONFLICT", "event checkpoint cannot move backward")
        return None

    def _filled_qty(self, db: sqlite3.Connection, intent_id: str) -> Decimal:
        rows = db.execute(_FILL_QTY_SELECT, (intent_id,))
        return sum((Decimal(row["qty"]) for row in rows), Decimal(0))

    def _apply_fills(
        self, db: sqlite3.Connection, run_id: str, group: Group, event: Snapshot, fills: tuple[Fill, ...]
    ) -> None:
        for fill in fills:
            self._apply_fill(db, run_id, group, event, fill)

    def _apply_fill(
        self, db: sqlite3.Connection, run_id: str, group: Group, event: Snapshot, fill: Fill
    ) -> None:
        intent_row = db.execute(_INTENT_SELECT, (fill.intent_id,)).fetchone()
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
            return
        remaining = intent.qty - self._filled_qty(db, intent.id)
        if fill.qty <= 0 or fill.qty > remaining or fill.price <= 0:
            raise _Abort("INVALID_INPUT", "fill quantity/price/fee outside intent")
        reservation = db.execute(
            "SELECT cash,qty FROM reservation WHERE intent_id=?", (intent.id,)
        ).fetchone()
        if reservation is None:
            raise _Abort("CONFLICT", "fill has no active reservation")
        self._validate_fill_reservation(intent, fill, reservation)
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
        next_cash = Decimal(reservation["cash"])
        next_qty = Decimal(reservation["qty"])
        if intent.side is Side.BUY:
            consumed_cash = self._ceil_jpy(fill.qty * fill.price) + max(
                Decimal(0), fill.fee_jpy
            )
            next_cash -= consumed_cash
        else:
            next_qty -= fill.qty
        if next_cash < 0 or next_qty < 0:
            raise _Abort("INSUFFICIENT_BALANCE", "fill exceeds active reservation")
        db.execute("UPDATE reservation SET cash=?,qty=? WHERE intent_id=?",
                   (format(next_cash, "f"), format(next_qty, "f"), intent.id))

    def _validate_fill_reservation(
        self, intent: OrderIntent, fill: Fill, reservation: dict[str, object]
    ) -> None:
        if intent.side is Side.BUY:
            reserved_cash = Decimal(reservation["cash"])
            if self._ceil_jpy(fill.qty * fill.price) + max(Decimal(0), fill.fee_jpy) > reserved_cash:
                raise _Abort("INSUFFICIENT_BALANCE", "fill exceeds reserved cash")
        elif fill.qty > Decimal(reservation["qty"]):
            raise _Abort("INSUFFICIENT_BALANCE", "fill exceeds reserved inventory")

    def _apply_transitions(
        self,
        db: sqlite3.Connection,
        run_id: str,
        group: Group,
        event: Snapshot,
        transitions: tuple[tuple[str, OrderStatus], ...],
    ) -> None:
        for intent_id, status in transitions:
            row = db.execute(
                "SELECT status,created_at,qty,run_id,group_id FROM order_intent WHERE intent_id=?",
                (intent_id,),
            ).fetchone()
            if row is None:
                raise _Abort("INVALID_INPUT", "unknown order transition")
            if row["run_id"] != run_id or row["group_id"] != group.value:
                raise _Abort("CONFLICT", "order transition does not belong to run/group")
            current = OrderStatus(row["status"])
            filled_qty = self._filled_qty(db, intent_id)
            order_qty = Decimal(row["qty"])
            self._validate_transition(current, status, filled_qty, order_qty)
            db.execute(_ORDER_STATUS_UPDATE, (status.value, intent_id))
            if status != current:
                db.execute(_ORDER_TRANSITION_INSERT, (intent_id, status.value, event.available_at.isoformat()))
            if status in _TERMINAL:
                db.execute("DELETE FROM reservation WHERE intent_id=?", (intent_id,))
            if status is OrderStatus.UNKNOWN:
                self._halt(db, run_id, "order entered UNKNOWN state")

    @staticmethod
    def _validate_transition(
        current: OrderStatus, status: OrderStatus, filled_qty: Decimal, order_qty: Decimal
    ) -> None:
        if status != current and status not in _ALLOWED[current]:
            raise _Abort("CONFLICT", f"invalid transition {current.value}->{status.value}")
        if status is OrderStatus.FILLED and filled_qty != order_qty:
            raise _Abort("CONFLICT", "FILLED transition requires the full intent quantity")
        if status is OrderStatus.PARTIAL and not (Decimal(0) < filled_qty < order_qty):
            raise _Abort("CONFLICT", "PARTIAL transition requires a nonzero remaining quantity")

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

    def event_fills(
        self, run_id: str, group: Group, event: Snapshot
    ) -> Result[tuple[Fill, ...]] | None:
        saved = self.connection.execute(
            "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? AND event_id=?",
            (run_id, group.value, event.id),
        ).fetchone()
        if saved is None:
            return None
        if not self._snapshot_payload_matches(saved["payload"], canonical_json(event)):
            return Result(None, "CONFLICT", "committed event id has conflicting snapshot payload")
        rows = self.connection.execute(
            "SELECT f.* FROM fill f JOIN order_intent i ON i.intent_id=f.intent_id "
            "WHERE i.run_id=? AND i.group_id=? AND f.snapshot_id=? ORDER BY f.fill_id",
            (run_id, group.value, event.id),
        ).fetchall()
        return Result(tuple(
            Fill(
                row["fill_id"],
                row["intent_id"],
                row["snapshot_id"],
                Decimal(row["qty"]),
                Decimal(row["price"]),
                Decimal(row["fee_jpy"]),
                datetime.fromisoformat(row["filled_at"]),
            )
            for row in rows
        ))

    @staticmethod
    def _snapshot_payload_matches(saved_payload: str, expected_payload: str) -> bool:
        try:
            saved = json.loads(saved_payload)
            expected = json.loads(expected_payload)
        except (TypeError, ValueError):
            return False
        if not isinstance(saved, dict) or not isinstance(expected, dict):
            return False
        saved.setdefault("provenance", [])
        expected.setdefault("provenance", [])
        return canonical_json(saved) == canonical_json(expected)

    def record_decision(self, run_id: str, decision: Decision) -> Result[None]:
        if not self._owns_writer(run_id):
            return Result(None, "CONFLICT", "decision write requires active run writer ownership")
        try:
            with self.transaction(run_id) as db:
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
                    prior_payload = (
                        prior["action"], prior["reason"], prior["target_fraction"]
                    )
                    if prior_payload != payload:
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
        if not self._owns_writer(run_id):
            return Result(None, "CONFLICT", "equity write requires active run writer ownership")
        portfolio = self.portfolio(run_id, group)
        nav = portfolio.cash + portfolio.inventory * mark_price
        values = (event.event_at.isoformat(), format(portfolio.cash, "f"), format(portfolio.inventory, "f"),
                  format(mark_price, "f"), format(nav, "f"))
        try:
            with self.transaction(run_id) as db:
                prior = db.execute(
                    "SELECT event_at,cash,inventory,mark_price,nav FROM equity_snapshot "
                    "WHERE run_id=? AND group_id=? AND event_id=?",
                    (run_id, group.value, event.id),
                ).fetchone()
                if prior:
                    prior_values = (
                        prior["event_at"],
                        prior["cash"],
                        prior["inventory"],
                        prior["mark_price"],
                        prior["nav"],
                    )
                    if prior_values != values:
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
        return self._snapshot_from_payload(row["payload"])

    def snapshots(self, run_id: str, group: Group) -> tuple[Snapshot, ...]:
        rows = self.connection.execute(
            "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? "
            "ORDER BY rowid",
            (run_id, group.value),
        ).fetchall()
        return tuple(self._snapshot_from_payload(row["payload"]) for row in rows)

    @staticmethod
    def _snapshot_from_payload(payload: str) -> Snapshot:
        raw = json.loads(payload)
        provenance = raw.get("provenance", ())
        if isinstance(provenance, dict):
            provenance = tuple(sorted(provenance.items()))
        else:
            provenance = tuple((item[0], item[1]) for item in provenance)
        return Snapshot(
            raw["id"], raw["pair"],
            datetime.fromisoformat(raw["event_at"].replace("Z", _UTC_OFFSET_SUFFIX)),
            datetime.fromisoformat(raw["available_at"].replace("Z", _UTC_OFFSET_SUFFIX)),
            datetime.fromisoformat(raw["ingested_at"].replace("Z", _UTC_OFFSET_SUFFIX)),
            None if raw["bid"] is None else Decimal(raw["bid"]),
            None if raw["ask"] is None else Decimal(raw["ask"]),
            None if raw["bid_qty"] is None else Decimal(raw["bid_qty"]),
            None if raw["ask_qty"] is None else Decimal(raw["ask_qty"]),
            None if raw["close"] is None else Decimal(raw["close"]),
            raw["closed"], provenance,
        )

    def set_dataset_digest(
        self,
        run_id: str,
        digest: str,
        *,
        provenance: dict[str, str] | None = None,
    ) -> Result[None]:
        if not self._owns_writer(run_id):
            return Result(None, "CONFLICT", "dataset write requires active run writer ownership")
        try:
            with self.transaction(run_id) as db:
                row = db.execute("SELECT dataset_digest FROM run_identity WHERE run_id=?", (run_id,)).fetchone()
                if row is not None and row["dataset_digest"] not in {None, digest}:
                    self._halt(db, run_id, "dataset digest mismatch")
                    return Result(None, "CONFLICT", "run is bound to another dataset")
                provenance_json = (
                    None if provenance is None else canonical_json(provenance)
                )
                persisted_provenance = db.execute(
                    "SELECT provenance_json FROM dataset_provenance WHERE run_id=?",
                    (run_id,),
                ).fetchone()
                if (provenance_json is not None and persisted_provenance is not None
                        and persisted_provenance["provenance_json"] != provenance_json):
                    self._halt(db, run_id, "dataset provenance mismatch")
                    return Result(None, "CONFLICT", "run is bound to different dataset provenance")
                db.execute(
                    "INSERT INTO run_identity VALUES(?,?) ON CONFLICT(run_id) "
                    "DO UPDATE SET dataset_digest=excluded.dataset_digest",
                    (run_id, digest),
                )
                if provenance_json is not None and persisted_provenance is None:
                    db.execute(
                        "INSERT INTO dataset_provenance VALUES(?,?)",
                        (run_id, provenance_json),
                    )
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def identity(self, run_id: str) -> dict[str, object]:
        run = self.connection.execute("SELECT * FROM run WHERE run_id=?", (run_id,)).fetchone()
        if run is None:
            raise KeyError(run_id)
        dataset = self.connection.execute("SELECT dataset_digest FROM run_identity WHERE run_id=?", (run_id,)).fetchone()
        provenance = self.connection.execute(
            "SELECT provenance_json FROM dataset_provenance WHERE run_id=?", (run_id,)
        ).fetchone()
        return {
            "config_digest": run["config_digest"],
            "config_json": run["config_json"],
            "mode": run["mode"],
            "dataset_digest": None if dataset is None else dataset["dataset_digest"],
            "dataset_provenance": (
                None if provenance is None else json.loads(provenance["provenance_json"])
            ),
        }

    def reconcile(self, run_id: str) -> Result[None]:
        if not self._owns_writer(run_id):
            return Result(None, "CONFLICT", "reconciliation requires active run writer ownership")
        try:
            with self.transaction(run_id) as db:
                return self._reconcile_in_transaction(db, run_id)
        except (sqlite3.Error, ValueError) as exc:
            return Result(None, "HALTED", str(exc))

    def _reconcile_in_transaction(
        self, db: sqlite3.Connection, run_id: str
    ) -> Result[None]:
        groups = db.execute(
            "SELECT group_id,cash,inventory FROM portfolio WHERE run_id=?", (run_id,)
        ).fetchall()
        if not groups:
            return Result(None, "INVALID_INPUT", "unknown run")
        for group_row in groups:
            result = self._reconcile_group(db, run_id, group_row)
            if not result.ok:
                return result
        return self._reconcile_checkpoints(db, run_id)

    def verify_event_completion(self, run_id: str) -> Result[None]:
        if not self._owns_writer(run_id):
            return Result(None, "CONFLICT", "checkpoint verification requires active run writer ownership")
        try:
            with self.transaction(run_id) as db:
                return self._verify_event_completion_in_transaction(db, run_id)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    def _verify_event_completion_in_transaction(
        self, db: sqlite3.Connection, run_id: str
    ) -> Result[None]:
        incomplete = db.execute(
            "SELECT c.group_id,c.event_id FROM event_checkpoint c "
            "LEFT JOIN decision d ON d.run_id=c.run_id AND d.group_id=c.group_id "
            "AND d.event_id=c.event_id "
            "LEFT JOIN equity_snapshot e ON e.run_id=c.run_id AND e.group_id=c.group_id "
            "AND e.event_id=c.event_id "
            "WHERE c.run_id=? AND (d.event_id IS NULL OR e.event_id IS NULL) "
            "ORDER BY c.group_id LIMIT 1",
            (run_id,),
        ).fetchone()
        if incomplete is None:
            partial = db.execute(
                "SELECT event_id,COUNT(DISTINCT group_id) AS completed_groups "
                "FROM event_checkpoint WHERE run_id=? GROUP BY event_id "
                "HAVING completed_groups != "
                "(SELECT COUNT(*) FROM portfolio_initial WHERE run_id=?) "
                "ORDER BY event_id LIMIT 1",
                (run_id, run_id),
            ).fetchone()
            if partial is None:
                return Result(None)
            reason = f"event checkpoint group set incomplete for {partial['event_id']}"
            self._halt(db, run_id, reason)
            return Result(None, "HALTED", reason)
        reason = f"incomplete checkpoint for {incomplete['group_id']}:{incomplete['event_id']}"
        self._halt(db, run_id, reason)
        return Result(None, "HALTED", reason)

    def _reconcile_group(
        self, db: sqlite3.Connection, run_id: str, group_row: dict[str, object]
    ) -> Result[None]:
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
            return self._reconciliation_failure(db, run_id, "portfolio projection mismatch",
                                                f"projection mismatch for {group_id}")
        if cash < 0 or inventory < 0:
            return self._reconciliation_failure(db, run_id, "negative reconstructed balance",
                                                f"negative balance for {group_id}")
        reservation_error = self._reservation_error(db, run_id, group_id, cash, inventory)
        if reservation_error is not None:
            return self._reconciliation_failure(db, run_id, "reservation projection mismatch",
                                                f"reservation mismatch for {group_id}")
        return self._reconcile_intents(db, run_id, group_id)

    def _reservation_error(
        self, db: sqlite3.Connection, run_id: str, group_id: str, cash: Decimal, inventory: Decimal
    ) -> str | None:
        reservations = db.execute(
            "SELECT cash,qty FROM reservation WHERE run_id=? AND group_id=?",
            (run_id, group_id),
        ).fetchall()
        reserved_cash = sum((Decimal(item["cash"]) for item in reservations), Decimal(0))
        reserved_qty = sum((Decimal(item["qty"]) for item in reservations), Decimal(0))
        if reserved_cash < 0 or reserved_qty < 0 or reserved_cash > cash or reserved_qty > inventory:
            return "reservation projection mismatch"
        return None

    def _reconcile_intents(self, db: sqlite3.Connection, run_id: str, group_id: str) -> Result[None]:
        intents = db.execute(
            "SELECT intent_id,qty,status FROM order_intent WHERE run_id=? AND group_id=?",
            (run_id, group_id),
        ).fetchall()
        for intent in intents:
            error = self._intent_reconciliation_error(db, intent)
            if error is not None:
                return self._reconciliation_failure(db, run_id, error[0], error[1])
        return Result(None)

    def _intent_reconciliation_error(
        self, db: sqlite3.Connection, intent: dict[str, object]
    ) -> tuple[str, str] | None:
        filled_qty = self._filled_qty(db, intent["intent_id"])
        status = OrderStatus(intent["status"])
        has_reservation = db.execute(
            "SELECT 1 FROM reservation WHERE intent_id=?", (intent["intent_id"],)
        ).fetchone() is not None
        if status is OrderStatus.UNKNOWN:
            return "unknown order requires manual reconciliation", "UNKNOWN order blocks restart"
        if status is OrderStatus.FILLED and filled_qty != Decimal(intent["qty"]):
            return "filled intent quantity mismatch", "FILLED order has an incomplete quantity"
        if status in {OrderStatus.OPEN, OrderStatus.PARTIAL} and not has_reservation:
            return "open intent is missing reservation", "open intent has no reservation"
        if status in _TERMINAL and has_reservation:
            return "terminal intent retains reservation", "terminal intent has a reservation"
        return None

    def _reconcile_checkpoints(self, db: sqlite3.Connection, run_id: str) -> Result[None]:
        checkpoint_rows = db.execute(
            "SELECT group_id,event_id FROM event_checkpoint WHERE run_id=?", (run_id,)
        ).fetchall()
        for checkpoint in checkpoint_rows:
            exists = db.execute(
                "SELECT 1 FROM market_snapshot WHERE run_id=? AND group_id=? AND event_id=?",
                (run_id, checkpoint["group_id"], checkpoint["event_id"]),
            ).fetchone()
            if exists is None:
                return self._reconciliation_failure(
                    db, run_id, "checkpoint refers to missing market snapshot",
                    "checkpoint has no persisted snapshot",
                )
        return Result(None)

    def _reconciliation_failure(
        self, db: sqlite3.Connection, run_id: str, reason: str, message: str
    ) -> Result[None]:
        self._halt(db, run_id, reason)
        return Result(None, "HALTED", message)

    def state(self, run_id: str) -> RuntimeState:
        row = self.connection.execute(_RUN_STATE_SELECT, (run_id,)).fetchone()
        if row is None:
            raise KeyError(run_id)
        return RuntimeState(row["runtime_state"])

    def state_reason(self, run_id: str) -> str | None:
        row = self.connection.execute("SELECT state_reason FROM run WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise KeyError(run_id)
        return row["state_reason"]

    def set_state(self, run_id: str, state: RuntimeState, reason: str) -> Result[None]:
        if not self._owns_writer(run_id):
            return Result(None, "CONFLICT", "state write requires active run writer ownership")
        try:
            with self.transaction(run_id) as db:
                run_row = db.execute(
                    "SELECT runtime_state,config_json FROM run WHERE run_id=?", (run_id,)
                ).fetchone()
                if run_row is None:
                    return Result(None, "INVALID_INPUT", "unknown run")
                current = RuntimeState(run_row["runtime_state"])
                if state is current:
                    return Result(None)
                validation = self._state_transition_error(current, state)
                if validation is not None:
                    return validation
                if state is RuntimeState.PAPER_ACTIVE and current is RuntimeState.PAPER_PAUSED:
                    reconciled = self._reconcile_in_transaction(db, run_id)
                    if not reconciled.ok:
                        return reconciled
                    complete = self._verify_event_completion_in_transaction(db, run_id)
                    if not complete.ok:
                        return complete
                cursor = db.execute(
                    "UPDATE run SET runtime_state=?,state_reason=? "
                    "WHERE run_id=? AND runtime_state=?",
                    (state.value, reason, run_id, current.value),
                )
                if cursor.rowcount != 1:
                    return Result(None, "CONFLICT", "run state changed during transition")
                cancel_on_pause = json.loads(run_row["config_json"])["policy"]["cancel_on_pause"]
                if state is RuntimeState.PAPER_PAUSED and cancel_on_pause:
                    self._cancel_open_orders(db, run_id)
            return Result(None)
        except sqlite3.Error as exc:
            return Result(None, "HALTED", str(exc))

    @staticmethod
    def _state_transition_error(
        current: RuntimeState, state: RuntimeState
    ) -> Result[None] | None:
        if current in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION} and state is not current:
            return Result(None, "HALTED", "halted state cannot be cleared by pause/resume")
        if state is RuntimeState.PAPER_ACTIVE and current is not RuntimeState.PAPER_PAUSED:
            return Result(None, "CONFLICT", "resume requires a durably paused run")
        if state is RuntimeState.PAPER_PAUSED and current is not RuntimeState.PAPER_ACTIVE:
            return Result(None, "CONFLICT", "pause requires an active run")
        return None

    def _cancel_open_orders(self, db: sqlite3.Connection, run_id: str) -> None:
        rows = db.execute(
            "SELECT intent_id FROM order_intent WHERE run_id=? AND status IN (?,?)",
            (run_id, OrderStatus.OPEN.value, OrderStatus.PARTIAL.value),
        ).fetchall()
        for intent in rows:
            db.execute(_ORDER_STATUS_UPDATE, (OrderStatus.CANCELED.value, intent["intent_id"]))
            db.execute(_ORDER_TRANSITION_INSERT,
                       (intent["intent_id"], OrderStatus.CANCELED.value, datetime.now(timezone.utc).isoformat()))
        db.execute("DELETE FROM reservation WHERE run_id=?", (run_id,))

    @staticmethod
    def _active(db: sqlite3.Connection, run_id: str) -> bool:
        row = db.execute(_RUN_STATE_SELECT, (run_id,)).fetchone()
        return row is not None and row["runtime_state"] == RuntimeState.PAPER_ACTIVE.value

    @staticmethod
    def _ceil_jpy(value: Decimal) -> Decimal:
        return value.quantize(Decimal("1"), rounding=ROUND_CEILING)

    @staticmethod
    def _halt(db: sqlite3.Connection, run_id: str, reason: str) -> None:
        db.execute(
            "UPDATE run SET runtime_state=?,state_reason=? WHERE run_id=? "
            "AND runtime_state NOT IN (?,?)",
            (
                RuntimeState.HALTED_RECONCILIATION.value,
                reason,
                run_id,
                RuntimeState.HALTED_DATA.value,
                RuntimeState.HALTED_RECONCILIATION.value,
            ),
        )
