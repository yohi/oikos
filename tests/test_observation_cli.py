import argparse
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from oikos.__main__ import _scope_cli_paths, main


class ObservationCliTests(unittest.TestCase):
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
