import unittest

from oikos.observation_worker import _run_worker


class ObservationWorkerTests(unittest.TestCase):
    def test_worker_rejects_request_count_above_fixed_limit(self):
        self.assertEqual(_run_worker(11, 1000), 2)


if __name__ == "__main__":
    unittest.main()
