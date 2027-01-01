from __future__ import annotations

import argparse
import json
import math
import re
import shutil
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


def _positive_seconds(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive finite number") from exc
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive finite number")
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
    for name in ("report", "pause", "resume", "reconcile"):
        child = subparsers.add_parser(name)
        child.add_argument("--db", required=True, type=Path)
        child.add_argument("--run-id", required=True)
        if name == "report":
            child.add_argument("--lineage", type=Path)
    recorded = subparsers.add_parser(
        "recorded", help="verify a recorded public session and export it offline"
    )
    recorded.add_argument("--session", required=True, type=Path)
    recorded.add_argument("--policy", required=True, type=Path)
    recorded.add_argument("--output", type=Path)
    recorded.add_argument("--lineage", type=Path)
    paper = subparsers.add_parser("paper")
    paper.add_argument("--policy", required=True, type=Path)
    paper.add_argument("--db", required=True, type=Path)
    paper.add_argument("--run-id", required=True)
    paper.add_argument("--max-polls", type=_positive_int)
    paper.add_argument(
        "--public", action="store_true",
        help="virtual trading on a finite, owner-approved public collection session",
    )
    paper.add_argument("--session-id")
    paper.add_argument("--output-dir", type=Path)
    paper.add_argument("--max-duration-seconds", type=_positive_seconds)
    paper.add_argument("--max-runs", type=_positive_int)
    paper.add_argument("--max-requests", type=_positive_int)
    paper.set_defaults(interval_seconds=60.0, mock=False)
    observe = subparsers.add_parser(
        "observe", help="collect bounded observations (Mock-only in this build)"
    )
    observe.add_argument("--run-id", required=True)
    observe.add_argument("--output-dir", required=True, type=Path)
    observe.add_argument("--max-requests", type=_positive_int, default=10)
    observe.add_argument(
        "--max-duration-seconds", type=_positive_seconds, default=120.0
    )
    observation_source = observe.add_mutually_exclusive_group()
    observation_source.add_argument(
        "--mock",
        action="store_true",
        help="use the offline local Mock transport (no public HTTPS)",
    )
    observation_source.add_argument(
        "--public",
        action="store_true",
        help="request a bounded public observation after terminal owner approval",
    )
    collect = subparsers.add_parser(
        "collect", help="run a finite series of bounded observation runs"
    )
    collect.add_argument("--session-id", required=True)
    collect.add_argument("--output-dir", required=True, type=Path)
    collect.add_argument("--max-duration-seconds", required=True, type=_positive_seconds)
    collect.add_argument("--max-runs", type=_positive_int, default=60)
    collect.add_argument("--max-requests", required=True, type=_positive_int)
    collect.add_argument("--interval-seconds", type=_positive_seconds, default=60.0)
    collection_source = collect.add_mutually_exclusive_group(required=True)
    collection_source.add_argument("--mock", action="store_true")
    collection_source.add_argument("--public", action="store_true")
    return parser


def _scope_cli_paths(args: argparse.Namespace) -> None:
    root = Path.cwd().resolve()
    for name in ("data", "policy", "db", "session", "output", "lineage"):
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
    output_dir = getattr(args, "output_dir", None)
    if output_dir is not None:
        try:
            resolved = output_dir.resolve()
        except (OSError, RuntimeError) as exc:
            raise ValueError("--output-dir path cannot be resolved") from exc
        if not resolved.is_relative_to(root):
            raise ValueError("--output-dir must stay within the current working directory")
        if output_dir.is_symlink():
            raise ValueError("--output-dir must not be a symlink")
        setattr(args, "output_dir", resolved)


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        _scope_cli_paths(args)
    except ValueError as exc:
        return _error("INVALID_INPUT", str(exc))
    if args.command in {"backtest", "replay"}:
        return _run_simulation(args)
    if args.command == "paper":
        if args.public:
            return _run_public_paper(args)
        return _error(
            "PAPER_BLOCKED",
            "only the explicit --public paper path with owner approval is available",
        )
    if args.command == "recorded":
        return _run_recorded(args)
    if args.command == "observe":
        return _run_observation(args)
    if args.command == "collect":
        return _run_collection(args)
    return _run_control(args)


def _run_observation(args: argparse.Namespace) -> int:
    if not args.mock and not args.public:
        return _error(
            "PUBLIC_OBSERVATION_BLOCKED",
            "select --mock or --public explicitly; public mode still requires terminal approval",
        )
    if not isinstance(args.run_id, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{1,64}", args.run_id
    ):
        return _error("INVALID_INPUT", "observation run id is invalid")
    if args.max_requests > 10 or args.max_duration_seconds > 120:
        return _error(
            "INVALID_INPUT",
            "Observation limits cannot exceed 10 requests or 120 seconds",
        )
    try:
        from .observation import run_mock_observation, run_public_observation

        run_observation = run_public_observation if args.public else run_mock_observation
        result = run_observation(
            output_dir=args.output_dir,
            run_id=args.run_id,
            max_requests=args.max_requests,
            max_duration_seconds=args.max_duration_seconds,
            app_root=Path.cwd(),
            python=sys.executable,
            bubblewrap=shutil.which("bwrap") or "",
            runtime_files=(),
        )
    except (OSError, RuntimeError, ValueError) as exc:
        if isinstance(exc, RuntimeError) and str(exc).startswith(
            "PUBLIC_OBSERVATION_BLOCKED:"
        ):
            return _error(
                "PUBLIC_OBSERVATION_BLOCKED",
                str(exc).removeprefix("PUBLIC_OBSERVATION_BLOCKED:").lstrip(),
            )
        return _error("OBSERVATION_FAILED", f"{type(exc).__name__}: {exc}")
    sys.stdout.write(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n")
    return 0 if result["manifest"]["status"] == "COMPLETE" else 3


def _run_recorded(args: argparse.Namespace) -> int:
    from .public_paper import export_recorded, import_recorded

    config = load_config(args.policy, Mode.REPLAY, "recorded-check", "recorded-public")
    if not config.ok or config.value is None:
        return _error("INVALID_INPUT", config.reason or "invalid policy")
    if (args.output is None) != (args.lineage is None):
        return _error("INVALID_INPUT", "--output and --lineage must be given together")
    from .public_rules import verified_rules

    if config.value.rules != verified_rules():
        return _error("RULES_UNVERIFIED", "rules differ from the reviewed record")
    if args.output is None:
        imported = import_recorded(args.session, config.value)
        if not imported.ok or imported.value is None:
            return _error(imported.code, imported.reason or "recorded session is unusable")
        lineage, digests = imported.value[1], {}
    else:
        exported = export_recorded(args.session, config.value, args.output, args.lineage)
        if not exported.ok or exported.value is None:
            return _error(exported.code, exported.reason or "export failed")
        lineage = exported.value.pop("lineage")
        digests = exported.value
    sys.stdout.write(json.dumps({
        "session_id": lineage["session_id"],
        "session_status": lineage["session_status"],
        "accepted_runs": lineage["accepted_run_count"],
        "rejected_runs": lineage["rejected_runs"],
        "accepted_observations": len(lineage["accepted"]),
        "excluded_observations": lineage["excluded"],
        "rules_applicability": lineage["rules_applicability"],
        **digests,
    }, sort_keys=True) + "\n")
    return 0


def _run_public_paper(args: argparse.Namespace) -> int:
    from datetime import datetime, timezone

    from .public_paper import check_paper_start

    required = ("session_id", "output_dir", "max_duration_seconds", "max_runs",
                "max_requests")
    missing = [name for name in required if getattr(args, name) is None]
    if missing:
        return _error(
            "INVALID_INPUT",
            "--public paper requires " + ", ".join(
                "--" + name.replace("_", "-") for name in missing
            ),
        )
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.run_id):
        return _error("INVALID_INPUT", "paper run id is invalid")
    if args.max_polls is not None:
        # Accepting it without applying it would look like an enforced limit.
        return _error("INVALID_INPUT", "--public paper is bounded by --max-runs, not --max-polls")
    if args.max_requests % 3:
        # A shorter final run has no complete observation set to trade on.
        return _error("INVALID_INPUT", "--max-requests must be a multiple of 3")
    config = load_config(args.policy, Mode.PAPER, args.run_id, "live-public-paper-v1")
    if not config.ok or config.value is None:
        return _error("INVALID_INPUT", config.reason or "invalid policy")
    checked = check_paper_start(config.value, args.db, now=datetime.now(timezone.utc))
    if not checked.ok:
        return _error(checked.code, checked.reason or "paper start refused")
    return _run_collection(args, paper=config.value)


def _run_collection(args: argparse.Namespace, paper=None) -> int:
    from .collection import (
        CollectionLimits,
        CollectionOwnerApprovalAuthority,
        CollectionSession,
        collection_profile,
    )
    from .observation import (
        ObservationProfile,
        OwnerApprovalAuthority,
        run_mock_observation,
        run_public_observation,
    )

    if not isinstance(args.session_id, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{1,52}", args.session_id
    ):
        return _error("INVALID_INPUT", "collection session id is invalid")
    try:
        limits = CollectionLimits(
            collection_interval_seconds=args.interval_seconds,
            maximum_session_duration_seconds=args.max_duration_seconds,
            maximum_observation_runs=args.max_runs,
            maximum_attempts_per_run=3,
            maximum_total_http_attempts=args.max_requests,
        )
    except ValueError as exc:
        return _error("INVALID_INPUT", str(exc))

    source = "PUBLIC" if args.public else "MOCK"
    approval_authority = None
    approval = None
    from .public_policy import PublicPolicy

    policy_identity = PublicPolicy().digest
    extension = None
    notice = None
    if paper is not None:
        import hashlib

        from .data import canonical_json

        extension = {"paper": {
            "run_id": paper.run_id,
            "config_digest": hashlib.sha256(
                canonical_json(paper).encode("utf-8")
            ).hexdigest(),
            "database": str(args.db),
        }}
        notice = (
            f"run {paper.run_id}, rules {paper.rules.source_id}, ledger {args.db}, "
            "JPY 10,000 per group, no real funds"
        )
    if args.public:
        import time

        profile_digest = collection_profile(limits, policy_identity, extension)[1]
        run_profile_digest = OwnerApprovalAuthority._profile_identity_digest(
            ObservationProfile.initial_public_observation()
        )
        session_deadline = time.monotonic() + limits.maximum_session_duration_seconds
        try:
            approval_authority = CollectionOwnerApprovalAuthority(
                session_id=args.session_id,
                source=source,
                profile_digest=profile_digest,
                output_dir=args.output_dir,
                expires_at=session_deadline,
                maximum_runs=limits.maximum_observation_runs,
                maximum_total_attempts=limits.maximum_total_http_attempts,
                maximum_storage_bytes=limits.maximum_storage_bytes,
                policy_identity=policy_identity,
                run_profile_digest=run_profile_digest,
                virtual_order_notice=notice,
            )
        except ValueError as exc:
            return _error("INVALID_INPUT", str(exc))
        approval = approval_authority.confirm_from_terminal()
        if approval is None:
            return _error(
                "OWNER_APPROVAL_REQUIRED",
                "session approval was absent, rejected, or timed out; no request was made",
            )

    run_observation = run_public_observation if args.public else run_mock_observation

    def run_one(
        *,
        output_dir: Path,
        run_id: str,
        max_requests: int,
        max_duration_seconds: float,
        maximum_storage_bytes: int,
        session_authority=None,
        session_approval=None,
        session_deadline: float | None = None,
        session_run_number: int | None = None,
        session_reserved_run_output_dir: Path | None = None,
        session_reserved_attempts: int | None = None,
        session_reserved_storage_bytes: int | None = None,
    ) -> dict:
        kwargs = {
            "output_dir": output_dir,
            "run_id": run_id,
            "max_requests": max_requests,
            "max_duration_seconds": max_duration_seconds,
            "maximum_storage_bytes": maximum_storage_bytes,
            "app_root": Path.cwd(),
            "python": sys.executable,
            "bubblewrap": shutil.which("bwrap") or "",
            "runtime_files": (),
        }
        if args.public:
            kwargs.update(
                {
                    "_session_authority": session_authority,
                    "_session_approval": session_approval,
                    "_session_deadline": session_deadline,
                    "_session_run_number": session_run_number,
                    "_session_reserved_run_output_dir": (
                        session_reserved_run_output_dir
                    ),
                    "_session_reserved_attempts": session_reserved_attempts,
                    "_session_reserved_storage_bytes": session_reserved_storage_bytes,
                }
            )
        return run_observation(**kwargs)

    ledger = None
    consumer = None
    if paper is not None:
        # Written only after owner approval; conditions may have changed since.
        from datetime import datetime, timezone

        from .public_paper import PublicPaperConsumer, open_paper_ledger

        opened = open_paper_ledger(paper, args.db, now=datetime.now(timezone.utc))
        if not opened.ok or opened.value is None:
            return _error(opened.code, opened.reason or "paper start refused")
        ledger = opened.value
        consumer = PublicPaperConsumer(
            Engine(paper, ledger), max_polls=limits.maximum_observation_runs
        )
    try:
        session = CollectionSession(
            session_id=args.session_id,
            output_dir=args.output_dir,
            source=source,
            limits=limits,
            run_one=run_one,
            approval_authority=approval_authority,
            approval=approval,
            policy_identity=policy_identity,
            profile_extension=extension,
            after_run=None if consumer is None else consumer.after_run,
        )
        try:
            manifest = session.run()
        except (OSError, PermissionError, RuntimeError, ValueError, sqlite3.Error) as exc:
            return _error("COLLECTION_FAILED", f"{type(exc).__name__}: {exc}")
        output = manifest if consumer is None else {
            "session": manifest, "paper": consumer.summary
        }
        sys.stdout.write(
            json.dumps(output, sort_keys=True, separators=(",", ":")) + "\n"
        )
        return 0 if manifest["status"] == "COMPLETE" else 3
    finally:
        if ledger is not None:
            ledger.close()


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
            lineage = None
            if args.lineage is not None:
                from .public_paper import decode_lineage

                try:
                    with args.lineage.open("rb") as stream:
                        lineage = decode_lineage(stream.read(4_000_001))
                    report = build(ledger, args.run_id, {}, lineage=lineage)
                except (OSError, ValueError) as exc:
                    return _error("INVALID_INPUT", str(exc))
            else:
                report = build(ledger, args.run_id, {})
            sys.stdout.write(render_json(report))
            return 3 if state in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION} else 0
        writer = ledger.claim_writer(args.run_id)
        if not writer.ok:
            return _error(writer.code, writer.reason or "cannot acquire run writer")
        if args.command == "reconcile":
            for check in (ledger.reconcile, ledger.verify_event_completion):
                checked = check(args.run_id)
                if not checked.ok:
                    return _error(checked.code, checked.reason or "reconciliation failed")
            sys.stdout.write(json.dumps({
                "run_id": args.run_id, "reconciled": True,
                "state": ledger.state(args.run_id).value,
            }, sort_keys=True) + "\n")
            return 0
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
