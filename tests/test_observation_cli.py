import argparse
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from oikos.__main__ import _scope_cli_paths, main
from oikos.observation import RuntimeIdentity


class ObservationCliTests(unittest.TestCase):
    def test_observe_preserves_blocked_error_without_space_after_prefix(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            stderr = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with (
                    patch("sys.stderr", stderr),
                    patch(
                        "oikos.observation.run_mock_observation",
                        side_effect=RuntimeError(
                            "PUBLIC_OBSERVATION_BLOCKED:approval unavailable"
                        ),
                    ),
                ):
                    exit_code = main([
                        "observe",
                        "--mock",
                        "--run-id", "run-1",
                        "--output-dir", "observations/run-1",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(exit_code, 3)
            self.assertIn(
                '"message": "approval unavailable"',
                stderr.getvalue(),
            )

    def test_scope_cli_paths_rejects_output_parent_traversal(self):
        for output_dir in (Path(".."), Path("sub/../..")):
            with self.subTest(output_dir=output_dir):
                args = argparse.Namespace(
                    data=None,
                    policy=None,
                    db=None,
                    output_dir=output_dir,
                )

                with self.assertRaisesRegex(ValueError, "--output-dir"):
                    _scope_cli_paths(args)

    def test_scope_cli_paths_rejects_output_symlink_outside_working_directory(self):
        with (
            tempfile.TemporaryDirectory() as outside,
            tempfile.TemporaryDirectory(dir=Path.cwd()) as inside,
        ):
            link = Path(inside) / "outside-link"
            link.symlink_to(outside, target_is_directory=True)
            inside_link = Path(inside) / "inside-link"
            inside_link.symlink_to(
                Path(inside) / "future-output",
                target_is_directory=True,
            )

            for output_dir in (link, inside_link):
                with self.subTest(output_dir=output_dir):
                    args = argparse.Namespace(
                        data=None,
                        policy=None,
                        db=None,
                        output_dir=output_dir,
                    )

                    with self.assertRaisesRegex(ValueError, "--output-dir"):
                        _scope_cli_paths(args)

    def test_observe_without_explicit_mock_source_fails_before_creating_output(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            output = root / "observations" / "run-1"
            stderr = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with patch("sys.stderr", stderr):
                    exit_code = main([
                        "observe",
                        "--run-id", "run-1",
                        "--output-dir", "observations/run-1",
                        "--max-requests", "3",
                        "--max-duration-seconds", "15",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(exit_code, 3)
            self.assertIn("PUBLIC_OBSERVATION_BLOCKED", stderr.getvalue())
            self.assertFalse(output.exists())

    def test_observe_public_selects_public_launcher_without_mock_fallback(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            output = root / "observations" / "run-public"
            stdout = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with (
                    patch("sys.stdout", stdout),
                    patch(
                        "oikos.observation.run_public_observation",
                        return_value={
                            "manifest": {"status": "INCOMPLETE"},
                            "transport_attempts": 0,
                            "broker_requests": 0,
                        },
                        create=True,
                    ) as run_public,
                    patch("oikos.observation.run_mock_observation") as run_mock,
                ):
                    exit_code = main([
                        "observe",
                        "--public",
                        "--run-id", "run-public",
                        "--output-dir", "observations/run-public",
                        "--max-requests", "3",
                        "--max-duration-seconds", "120",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(exit_code, 3)
            run_public.assert_called_once()
            run_mock.assert_not_called()
            self.assertEqual(run_public.call_args.kwargs["run_id"], "run-public")
            self.assertEqual(run_public.call_args.kwargs["max_requests"], 3)
            self.assertFalse(output.exists())

    def test_observe_public_without_terminal_approval_never_starts_market_transport(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            (root / "observations").mkdir()
            output = root / "observations" / "blocked-public"
            identity = RuntimeIdentity(
                session_id="approval-test",
                application_identity="sha256:application",
                policy_digest="sha256:policy",
                broker_pid=1,
                broker_start_time="test-broker",
                sandbox_pid=2,
                sandbox_start_time="test-worker",
                network_namespace="net:[test]",
                socket_path="/run/oikos-test.sock",
                socket_device=3,
                socket_inode=4,
                mount_digest="sha256:mounts",
            )
            context = SimpleNamespace(
                identity=identity,
                worker=Mock(),
            )
            context.worker.poll.return_value = None
            transports = []

            def start_runtime(**kwargs):
                transports.append(kwargs["transport"])
                kwargs["before_worker_release"](context)

            from oikos.observation import run_public_observation

            with (
                patch.object(RuntimeIdentity, "is_current", return_value=True),
                patch("oikos.observation._start_mock_runtime", side_effect=start_runtime),
            ):
                with self.assertRaisesRegex(
                    PermissionError, "OWNER_APPROVAL_REQUIRED"
                ):
                    run_public_observation(
                        output_dir=output,
                        run_id="blocked-public",
                        max_requests=3,
                        max_duration_seconds=120,
                        app_root=Path.cwd(),
                        python=sys.executable,
                        bubblewrap="unused-in-test",
                        runtime_files=(),
                        _controlled_responses={},
                        _approval_provider=lambda authority, runtime, profile: None,
                    )

            self.assertEqual(len(transports), 1)
            self.assertEqual(transports[0].calls, 0)
            self.assertFalse(output.exists())

    def test_observe_mock_rejects_limits_above_initial_profile(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            stderr = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with patch("sys.stderr", stderr):
                    exit_code = main([
                        "observe",
                        "--mock",
                        "--run-id", "run-1",
                        "--output-dir", "observations/run-1",
                        "--max-requests", "11",
                        "--max-duration-seconds", "15",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(exit_code, 2)
            self.assertIn("INVALID_INPUT", stderr.getvalue())
            self.assertFalse((root / "observations" / "run-1").exists())

    def test_observe_rejects_invalid_run_id_before_starting_worker(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            stderr = io.StringIO()
            stdout = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with (
                    patch("sys.stderr", stderr),
                    patch("sys.stdout", stdout),
                    patch(
                        "oikos.observation.run_mock_observation",
                        create=True,
                        return_value={"manifest": {"status": "INCOMPLETE"}},
                    ) as run,
                ):
                    exit_code = main([
                        "observe",
                        "--mock",
                        "--run-id", "invalid/run",
                        "--output-dir", "observations/run-1",
                    ])
            finally:
                os.chdir(original)

        self.assertEqual(exit_code, 2)
        self.assertIn("INVALID_INPUT", stderr.getvalue())
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
