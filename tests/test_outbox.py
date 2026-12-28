"""Outbox transaction, stale-lease, replay, and signed delivery invariants."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app.mock_webhook import receiver
from app.relay import relay_once, send_webhook, signature
from app.store import Store, StoreError


SECRET = b"fixture-only-secret-128-bits"
TRACE = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"
PAYLOAD = {"left": ["CREATED", "VALIDATED"], "right": ["CREATED"], "review_threshold": 1}


@contextmanager
def mock_receiver(path, fail_after_commit_once=False):
    with receiver(("127.0.0.1", 0), path, SECRET, fail_after_commit_once) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join(timeout=2)


class OutboxTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.now = 100.0
        self.store = Store(self.path / "store.sqlite3", clock=lambda: self.now)
        self.store.initialize()

    def pending_review(self):
        job, _ = self.store.submit("tenant-a", "alice", "key", PAYLOAD, "request-a", TRACE)
        lease = self.store.claim("worker", 15, 3)
        self.assertTrue(self.store.finish(job["id"], lease["lease_token"], {"cost": 30}, True))
        return job["id"]

    def approve(self, job_id):
        return self.store.review(job_id, "tenant-a", "riley", "approve", "Reviewed")

    def counts(self):
        with closing(sqlite3.connect(self.store.path)) as db:
            return tuple(db.execute(sql).fetchone()[0] for sql in (
                "SELECT COUNT(*) FROM reviews", "SELECT COUNT(*) FROM tickets", "SELECT COUNT(*) FROM outbox_events"
            ))

    def test_outbox_insert_failure_rolls_back_review_and_ticket(self):
        job_id = self.pending_review()
        with closing(sqlite3.connect(self.store.path)) as db, db:
            db.execute("""
                CREATE TRIGGER break_outbox BEFORE INSERT ON outbox_events
                BEGIN SELECT RAISE(ABORT, 'injected write failure'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.approve(job_id)
        self.assertEqual((0, 0, 0), self.counts())
        self.assertEqual("AWAITING_REVIEW", self.store.get_job(job_id, "tenant-a", "alice")["status"])

    def test_same_job_concurrent_approvals_create_one_event(self):
        job_id = self.pending_review()
        with ThreadPoolExecutor(max_workers=6) as pool:
            outcomes = list(pool.map(lambda _: self.approve(job_id), range(6)))
        self.assertEqual(1, len({view["ticket_id"] for view, _ in outcomes}))
        self.assertEqual(1, sum(not replay for _, replay in outcomes))
        self.assertEqual((1, 1, 1), self.counts())
        record = self.store.claim_outbox(15, 3)
        self.assertEqual(job_id, record["payload"]["job_id"])
        self.assertEqual(TRACE, record["traceparent"])

    def test_expired_final_delivery_is_replayed_with_stable_event_id(self):
        job_id = self.pending_review()
        self.approve(job_id)
        first = self.store.claim_outbox(1, 1)
        self.assertIsNone(self.store.claim_outbox(1, 1))
        self.now += 2
        self.assertFalse(self.store.settle_outbox(first["event_id"], first["lease_token"], delivered=True))
        self.store.sweep_outbox(1)
        self.assertEqual(first["event_id"], self.store.list_dlq("tenant-a")[0]["event_id"])
        self.assertEqual([], self.store.list_dlq("tenant-b"))
        with self.assertRaises(StoreError):
            self.store.replay_dlq("tenant-b", "ops", first["event_id"])
        self.store.replay_dlq("tenant-a", "ops", first["event_id"])
        again = self.store.claim_outbox(1, 1)
        self.assertEqual(first["event_id"], again["event_id"])
        self.assertEqual(1, again["attempt"])
        self.assertNotEqual(first["lease_token"], again["lease_token"])
        self.assertTrue(self.store.settle_outbox(again["event_id"], again["lease_token"], delivered=True))
        self.assertEqual([], self.store.list_dlq("tenant-a"))

    def test_ack_lost_then_relay_retries_against_persisted_receipt(self):
        job_id = self.pending_review()
        self.approve(job_id)
        receipt_path = self.path / "webhook.sqlite3"
        with mock_receiver(receipt_path, True) as url:
            self.assertTrue(relay_once(self.store, url=url + "/webhook", secret=SECRET, timeout=1.0,
                                       lease_seconds=3.0, max_attempts=3, retry_base=0.1))
            self.assertIsNone(self.store.claim_outbox(3, 3), "Backoff must prevent immediate reclaim")
        self.now += 3
        with mock_receiver(receipt_path, True) as url:
            self.assertTrue(relay_once(self.store, url=url + "/webhook", secret=SECRET, timeout=1.0,
                                       lease_seconds=3.0, max_attempts=3, retry_base=0.1))
            with urlopen(url + "/receipts", timeout=2) as response:
                items = json.load(response)["items"]
        self.assertEqual(1, len(items))
        self.assertEqual((2, job_id, "request-a", TRACE),
                         (items[0]["attempts"], items[0]["job_id"], items[0]["request_id"], items[0]["traceparent"]))
        self.assertIsNone(self.store.claim_outbox(3, 3))

    def test_signature_authenticates_event_id_body_and_freshness(self):
        with mock_receiver(self.path / "webhook.sqlite3") as url:
            endpoint = url + "/webhook"
            payload = {"event_type": "ticket.created", "ticket_id": "a", "tenant": "tenant-a", "job_id": "b"}
            event = {"event_id": "item-1", "payload": payload}
            self.assertTrue(send_webhook(event, url=endpoint, secret=SECRET, timeout=1).success)
            conflict = send_webhook({**event, "payload": {**payload, "ticket_id": "other"}},
                                    url=endpoint, secret=SECRET, timeout=1)
            self.assertTrue(conflict.permanent)
            self.assertEqual("WEBHOOK_HTTP_409", conflict.error_code)

            body = json.dumps(payload).encode()
            now = int(time.time())
            invalid_requests = (
                ("item-2", now, "item-1", body),
                ("item-1", now - 600, "item-1", body),
                ("item-1", now, "item-1", body + b" "),
            )
            for event_id, timestamp, signed_id, transmitted_body in invalid_requests:
                req = Request(endpoint, data=transmitted_body, method="POST", headers={
                    "Idempotency-Key": event_id, "X-Webhook-Timestamp": str(timestamp),
                    "X-Webhook-Signature": signature(SECRET, timestamp, signed_id, body),
                })
                with self.assertRaises(HTTPError) as caught:
                    urlopen(req, timeout=1)
                self.assertEqual(401, caught.exception.code)
                caught.exception.close()


if __name__ == "__main__":
    unittest.main()
