"""Deterministic persistence checks for claim expiry, retries and stale results."""

from pathlib import Path
import tempfile
import unittest

from app.store import Store, StoreError


class Clock:
    def __init__(self):
        self.now = 1_000.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class LeaseTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="reconciliation-leases-")
        self.addCleanup(temp.cleanup)
        self.clock = Clock()
        self.path = Path(temp.name) / "queue.db"
        self.store = Store(self.path, clock=self.clock)
        self.store.initialize()
        job, replayed = self.store.submit(
            "tenant-a", "alice", "lease-test",
            {"left": ["CREATED"], "right": ["CREATED"], "engine": "auto",
             "review_threshold": 1},
        )
        self.assertFalse(replayed)
        self.job_id = job["id"]

    def get_job(self):
        return self.store.get_job(self.job_id, "tenant-a", "alice")

    def get_event_types(self):
        return [
            event["type"]
            for event in self.store.event_page(self.job_id, "tenant-a", "alice")
        ]

    def test_renewal_and_expiry_fence_off_previous_owner(self):
        first = self.store.claim("worker-1", lease_seconds=8, max_attempts=3)
        old_token = first["lease_token"]
        self.assertEqual(first["attempt"], 1)
        self.clock.advance(3)
        self.assertTrue(self.store.renew(self.job_id, old_token, lease_seconds=8))
        self.clock.advance(5)
        restarted = Store(self.path, clock=self.clock)
        restarted.initialize()
        self.assertIsNone(restarted.claim("worker-2", lease_seconds=8, max_attempts=3))

        self.clock.advance(3)
        self.assertFalse(self.store.finish(self.job_id, old_token, {"cost": 70}, False))
        self.assertEqual(restarted.sweep(max_attempts=3), 1)
        new_lease = restarted.claim("worker-2", lease_seconds=8, max_attempts=3)
        self.assertEqual(new_lease["id"], self.job_id)
        self.assertEqual(new_lease["attempt"], 2)
        self.assertNotEqual(new_lease["lease_token"], old_token)
        self.assertFalse(self.store.renew(self.job_id, old_token, lease_seconds=8))
        self.assertFalse(self.store.finish(self.job_id, old_token, {"cost": 70}, False))
        self.assertFalse(self.store.fail(self.job_id, old_token, "LATE", True, 3, 3))
        self.assertTrue(restarted.finish(self.job_id, new_lease["lease_token"], {"cost": 0}, False))
        self.assertEqual(self.get_job()["result"], {"cost": 0})
        self.assertEqual(self.get_event_types(),
                         ["submitted", "started", "lease_expired", "started", "completed"])

    def test_retry_backoff_then_attempt_budget(self):
        claimed = self.store.claim("worker-1", lease_seconds=40, max_attempts=2)
        self.assertTrue(self.store.fail(
            self.job_id, claimed["lease_token"], "SIMULATED_FAILURE", True, 2, 5
        ))
        self.assertEqual(self.get_job()["status"], "QUEUED")
        self.assertIsNone(self.store.claim("worker-2", lease_seconds=40, max_attempts=2))
        self.clock.advance(4.9)
        self.assertIsNone(self.store.claim("worker-2", lease_seconds=40, max_attempts=2))
        self.clock.advance(0.1)
        retry = self.store.claim("worker-2", lease_seconds=40, max_attempts=2)
        self.assertEqual(retry["attempt"], 2)
        self.assertTrue(self.store.fail(
            self.job_id, retry["lease_token"], "SIMULATED_FAILURE", True, 2, 5
        ))
        self.clock.advance(240)
        self.assertIsNone(self.store.claim("worker-3", lease_seconds=40, max_attempts=2))
        self.assertEqual(self.get_job()["status"], "FAILED")
        self.assertEqual(self.get_job()["error_code"], "SIMULATED_FAILURE")
        self.assertEqual(self.get_event_types(),
                         ["submitted", "started", "retry_scheduled", "started", "failed"])

    def test_manual_retry_restarts_failed_job_without_stale_ownership(self):
        original = self.store.claim("worker-1", lease_seconds=10, max_attempts=1)
        self.assertTrue(self.store.fail(self.job_id, original["lease_token"], "INVALID", False, 1, 0))
        with self.assertRaises(StoreError) as unauthorized:
            self.store.retry("tenant-b", "riley", "reviewer", self.job_id)
        self.assertEqual(unauthorized.exception.status, 404)
        job = self.store.retry("tenant-a", "riley", "reviewer", self.job_id)
        self.assertEqual((job["status"], job["attempt"], job["error_code"]), ("QUEUED", 0, None))
        self.assertFalse(self.store.finish(self.job_id, original["lease_token"], {}, False))
        retry = self.store.claim("worker-2", lease_seconds=10, max_attempts=1)
        self.assertEqual(retry["attempt"], 1)
        self.assertEqual(self.get_event_types(), ["submitted", "started", "failed", "manual_retry", "started"])

    def test_crashed_final_attempt_ends_with_expiry_record(self):
        self.assertIsNotNone(self.store.claim("crashed-worker", lease_seconds=10, max_attempts=1))
        self.clock.advance(10)
        self.assertIsNone(self.store.claim("next-worker", lease_seconds=10, max_attempts=1))
        self.assertEqual(self.store.sweep(max_attempts=1), 1)
        self.assertEqual(self.get_job()["status"], "FAILED")
        self.assertEqual(self.get_job()["error_code"], "lease_expired")
        self.assertEqual(self.get_event_types(), ["submitted", "started", "lease_expired", "failed"])


if __name__ == "__main__":
    unittest.main()
