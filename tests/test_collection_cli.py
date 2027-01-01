import hashlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from oikos.__main__ import main


class CollectionCliTests(unittest.TestCase):
    def test_collect_public_invalid_output_directory_returns_invalid_input(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            stderr = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with patch("sys.stderr", stderr):
                    result = main([
                        "collect",
                        "--public",
                        "--session-id", "invalid-output",
                        "--output-dir", ".",
                        "--max-duration-seconds", "3600",
                        "--max-runs", "60",
                        "--max-requests", "180",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(result, 2)
            error = json.loads(stderr.getvalue())
            self.assertEqual(error["error"], "INVALID_INPUT")

    def test_incomplete_session_manifest_uses_incomplete_exit_status(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            (root / "observations").mkdir()
            stdout = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with (
                    patch("sys.stdout", stdout),
                    patch(
                        "oikos.collection.CollectionSession.run",
                        return_value={"status": "INCOMPLETE"},
                    ),
                ):
                    result = main([
                        "collect",
                        "--mock",
                        "--session-id", "incomplete-session",
                        "--output-dir", "observations/incomplete-session",
                        "--max-duration-seconds", "120",
                        "--max-runs", "2",
                        "--max-requests", "6",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(result, 3)
            self.assertEqual(json.loads(stdout.getvalue())["status"], "INCOMPLETE")

    def test_collect_mock_never_falls_back_to_public_source(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            parent = root / "observations"
            parent.mkdir()
            output = parent / "mock-session"
            stdout = io.StringIO()

            def mock_run(*, output_dir, run_id, max_requests, **_):
                output_dir.mkdir(mode=0o700)
                payload = b'{"mock":true}\n'
                (output_dir / "observations.jsonl").write_bytes(payload)
                manifest = {
                    "run_id": run_id,
                    "source": "MOCK",
                    "status": "COMPLETE",
                    "attempts": max_requests,
                    "broker_requests": max_requests,
                    "transport_attempts": max_requests,
                    "saved_count": max_requests,
                    "failed_count": 0,
                    "operation_counts": {"ticker": 1, "depth": 1,
                                         "circuit_break_info": 1},
                    "files": {
                        "observations.jsonl": {
                            "bytes": len(payload),
                            "sha256": hashlib.sha256(payload).hexdigest(),
                        }
                    },
                }
                manifest["manifest_digest"] = hashlib.sha256(
                    json.dumps(
                        manifest, sort_keys=True, separators=(",", ":")
                    ).encode()
                ).hexdigest()
                (output_dir / "manifest.json").write_text(
                    json.dumps(manifest, sort_keys=True, separators=(",", ":")),
                    encoding="utf-8",
                )
                return {"manifest": manifest, "runtime_identity": "runtime-mock"}

            original = Path.cwd()
            os.chdir(root)
            try:
                with (
                    patch("sys.stdout", stdout),
                    patch("oikos.observation.run_mock_observation", side_effect=mock_run),
                    patch("oikos.observation.run_public_observation") as public_run,
                ):
                    result = main([
                        "collect",
                        "--mock",
                        "--session-id", "mock-session",
                        "--output-dir", "observations/mock-session",
                        "--max-duration-seconds", "120",
                        "--max-runs", "1",
                        "--max-requests", "3",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(result, 0)
            public_run.assert_not_called()
            self.assertEqual(json.loads(stdout.getvalue())["source"], "MOCK")
            self.assertTrue((output / "session-manifest.json").is_file())

    def test_collect_public_without_terminal_approval_does_not_start_run(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            (root / "observations").mkdir()
            output = root / "observations" / "public-session"
            stderr = io.StringIO()
            original = Path.cwd()
            os.chdir(root)
            try:
                with (
                    patch("sys.stderr", stderr),
                    patch(
                        "oikos.collection.CollectionOwnerApprovalAuthority.confirm_from_terminal",
                        return_value=None,
                    ),
                    patch("oikos.observation.run_public_observation") as public_run,
                    patch("oikos.observation.run_mock_observation") as mock_run,
                ):
                    result = main([
                        "collect",
                        "--public",
                        "--session-id", "public-session",
                        "--output-dir", "observations/public-session",
                        "--max-duration-seconds", "3600",
                        "--max-runs", "60",
                        "--max-requests", "180",
                    ])
            finally:
                os.chdir(original)

            self.assertEqual(result, 3)
            self.assertIn("OWNER_APPROVAL_REQUIRED", stderr.getvalue())
            self.assertFalse(output.exists())
            public_run.assert_not_called()
            mock_run.assert_not_called()

    def test_collect_requires_explicit_source(self):
        with self.assertRaises(SystemExit) as caught:
            main([
                "collect",
                "--session-id", "no-source",
                "--output-dir", "observations/no-source",
                "--max-duration-seconds", "30",
                "--max-requests", "3",
            ])
        self.assertEqual(caught.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
