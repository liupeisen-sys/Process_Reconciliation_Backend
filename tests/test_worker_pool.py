"""Exercise child lifecycle and verify grace-expiry state changes."""

import os
import tempfile
import unittest
from pathlib import Path

from app.store import Store
from app.worker import SolveFailure, WarmSolver, WorkerStopping, backoff, work_once

PAYLOAD = {"left": ["CREATED"], "right": ["CREATED"], "engine": "auto", "review_threshold": 1}
SOLVER_ARGS = {
    "timeout": 8, "lease_seconds": 3, "renew": lambda: True, "stopping": lambda: False,
    "metadata": {"job_id": "test"},
}


class WorkerPoolTests(unittest.TestCase):
    def test_reuse_threshold_and_fault_recycling(self):
        with WarmSolver(recycle_tasks=2) as solver:
            self.assertEqual(solver.solve(PAYLOAD, **SOLVER_ARGS)["cost"], 0)
            first = solver.process.pid
            self.assertNotEqual(first, os.getpid())
            self.assertEqual(solver.completed, 1)
            self.assertEqual(solver.solve(PAYLOAD, **SOLVER_ARGS)["cost"], 0)
            self.assertIsNone(solver.process)
            self.assertEqual(solver.solve(PAYLOAD, **SOLVER_ARGS)["cost"], 0)
            self.assertNotEqual(solver.process.pid, first)
            with self.assertRaises(SolveFailure) as failure:
                solver.solve(dict(PAYLOAD, left=["BAD"]), **SOLVER_ARGS)
            self.assertEqual(failure.exception.code, "INVALID_ALIGNMENT_PAYLOAD")
            self.assertFalse(failure.exception.retryable)
            self.assertIsNone(solver.process)

    def test_timeout_terminates_child(self):
        with WarmSolver() as solver:
            with self.assertRaises(SolveFailure) as failure:
                solver.solve(PAYLOAD, **dict(SOLVER_ARGS, timeout=0.0001))
            self.assertEqual(failure.exception.code, "ALIGNMENT_TIMEOUT")
            self.assertIsNone(solver.process)

    def test_stopping_releases_lease_and_refunds_attempt(self):
        class StoppedSolver:
            def solve(self, *_args, **_kwargs):
                raise WorkerStopping

        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "reconciliation.db")
            store.initialize()
            job, _ = store.submit("tenant-a", "alice", "grace-test", PAYLOAD)
            self.assertTrue(work_once(store, "worker-1", solver=StoppedSolver()))
            queued = store.get_job(job["id"], "tenant-a", "alice")
            self.assertEqual((queued["status"], queued["attempt"]), ("QUEUED", 0))
            self.assertTrue(work_once(store, "worker-2"))
            done = store.get_job(job["id"], "tenant-a", "alice")
            self.assertEqual((done["status"], done["attempt"]), ("COMPLETED", 1))

    def test_retry_delay_is_growing_jittered_and_capped(self):
        self.assertEqual([backoff(i, random_draw=lambda: 0) for i in (1, 2, 3, 4)], [1, 2, 4, 8])
        self.assertEqual(backoff(3, random_draw=lambda: 0.5), 4.5)
        self.assertEqual(backoff(20, random_draw=lambda: 0.5), 30)


if __name__ == "__main__":
    unittest.main()
