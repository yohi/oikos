from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from .data import load_config, load_frozen_dataset
from .domain import Group, Mode, RuntimeState
from .engine import Engine
from .ledger import Ledger
from .report import build, render_json


def _error(code: str, message: str) -> int:
    sys.stderr.write(json.dumps({"error": code, "message": message}, sort_keys=True) + "\n")
    return 2 if code == "INVALID_INPUT" else 3


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive integer") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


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
    paper = subparsers.add_parser("paper")
    paper.add_argument("--policy", required=True, type=Path)
    paper.add_argument("--db", required=True, type=Path)
    paper.add_argument("--run-id", required=True)
    paper.add_argument("--max-polls", required=True, type=_positive_int)
    return parser


def _scope_cli_paths(args: argparse.Namespace) -> None:
    root = Path.cwd().resolve()
    for name in ("data", "policy", "db"):
        path = getattr(args, name, None)
        if path is None:
            continue
        try:
            resolved = path.resolve()
        except (OSError, RuntimeError) as exc:
            raise ValueError(f"--{name} path cannot be resolved") from exc
        if not resolved.is_relative_to(root):
            raise ValueError(f"--{name} path must stay within the current working directory")
        setattr(args, name, resolved)


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        _scope_cli_paths(args)
    except ValueError as exc:
        return _error("INVALID_INPUT", str(exc))
    if args.command in {"backtest", "replay"}:
        return _run_simulation(args)
    if args.command == "paper":
        return _error(
            "PAPER_BLOCKED",
            "public adapter identity and independent network boundary are not verified",
        )
    return _run_control(args)


def _run_simulation(args: argparse.Namespace) -> int:
    dataset = load_frozen_dataset(args.data)
    if not dataset.ok or dataset.value is None:
        return _error(dataset.code, dataset.reason or "invalid frozen dataset")
    mode = Mode.BACKTEST if args.command == "backtest" else Mode.REPLAY
    config = load_config(args.policy, mode, args.run_id, dataset.value.dataset_id)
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
        result = Engine(config.value, ledger).run(
            dataset.value.events,
            frozen_rules=dataset.value.rules,
            provenance=(
                None
                if dataset.value.provenance is None
                else dict(dataset.value.provenance)
            ),
            clock_contract=(
                None
                if dataset.value.clock_contract is None
                else dict(dataset.value.clock_contract)
            ),
        )
        if not result.ok:
            return _error(result.code, result.reason or "simulation failed")
        sys.stdout.write(render_json(build(ledger, args.run_id, {})))
        return 0
    finally:
        ledger.close()


def _run_control(args: argparse.Namespace) -> int:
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
        writer = ledger.claim_writer(args.run_id)
        if not writer.ok:
            return _error(writer.code, writer.reason or "cannot acquire run writer")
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
