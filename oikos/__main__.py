from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from .data import frozen_dataset_id, load_config, load_frozen
from .domain import Group, Mode, RuntimeState
from .engine import Engine
from .ledger import Ledger
from .report import build, render_json


def _error(code: str, message: str) -> int:
    sys.stderr.write(json.dumps({"error": code, "message": message}, sort_keys=True) + "\n")
    return 2 if code == "INVALID_INPUT" else 3


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m oikos", description="Offline historical virtual portfolio simulator")
    subparsers = parser.add_subparsers(dest="command", required=True)
    for name in ("backtest", "replay"):
        child = subparsers.add_parser(name)
        child.add_argument("--data", required=True, type=Path)
        child.add_argument("--policy", required=True, type=Path)
        child.add_argument("--db", required=True, type=Path)
        child.add_argument("--run-id", required=True)
    for name in ("report", "pause", "resume"):
        child = subparsers.add_parser(name)
        child.add_argument("--db", required=True, type=Path)
        child.add_argument("--run-id", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    try:
        args = _parser().parse_args(argv)
    except SystemExit as exc:
        return int(exc.code)
    if args.command in {"backtest", "replay"}:
        events = load_frozen(args.data)
        if not events.ok:
            return _error("INVALID_INPUT", events.reason or "invalid frozen dataset")
        dataset = frozen_dataset_id(args.data)
        if not dataset.ok or dataset.value is None:
            return _error("INVALID_INPUT", dataset.reason or "invalid dataset identity")
        mode = Mode.BACKTEST if args.command == "backtest" else Mode.REPLAY
        config = load_config(args.policy, mode, args.run_id, dataset.value)
        if not config.ok or config.value is None:
            return _error("INVALID_INPUT", config.reason or "invalid policy")
        try:
            ledger = Ledger(args.db)
        except (OSError, sqlite3.Error) as exc:
            return _error("UNAVAILABLE", str(exc))
        try:
            initialized = ledger.initialize(config.value, tuple(Group))
            if not initialized.ok:
                return _error(initialized.code, initialized.reason or "cannot initialize run")
            result = Engine(config.value, ledger).run(events.value)
            if not result.ok:
                return _error(result.code, result.reason or "simulation failed")
            sys.stdout.write(render_json(build(ledger, args.run_id, {})))
            return 0
        finally:
            ledger.close()
    if not args.db.exists():
        return _error("UNAVAILABLE", f"database does not exist: {args.db}")
    try:
        ledger = Ledger(args.db)
    except (OSError, sqlite3.Error) as exc:
        return _error("UNAVAILABLE", str(exc))
    try:
        try:
            state = ledger.state(args.run_id)
        except KeyError:
            return _error("UNAVAILABLE", f"unknown run: {args.run_id}")
        if args.command == "report":
            sys.stdout.write(render_json(build(ledger, args.run_id, {})))
            return 3 if state in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION} else 0
        new_state = RuntimeState.PAPER_PAUSED if args.command == "pause" else RuntimeState.PAPER_ACTIVE
        result = ledger.set_state(args.run_id, new_state, f"CLI {args.command}")
        if not result.ok:
            return _error(result.code, result.reason or "state transition failed")
        sys.stdout.write(json.dumps({"run_id": args.run_id, "state": new_state.value}, sort_keys=True) + "\n")
        return 0
    finally:
        ledger.close()


if __name__ == "__main__":
    raise SystemExit(main())
