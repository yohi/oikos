import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from oikos.__main__ import main


class ObservationCliTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
