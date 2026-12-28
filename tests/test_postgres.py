"""Run with RECON_TEST_POSTGRES_URL against a role that can create schemas."""

import os
import queue
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4


DATABASE_URL = os.environ.get("RECON_TEST_POSTGRES_URL")


@unittest.skipUnless(DATABASE_URL, "set RECON_TEST_POSTGRES_URL for PostgreSQL integration tests")
class PostgresQueueTests(unittest.TestCase):
    def setUp(self):
        import psycopg
        from alembic import command
        from alembic.config import Config
        from psycopg import sql
        from psycopg.conninfo import make_conninfo
        from sqlalchemy import create_engine
        from sqlalchemy.pool import NullPool

        from app.postgres import PostgresStore

        self.schema = "recon_test_" + uuid4().hex
        self.admin = psycopg.connect(DATABASE_URL, autocommit=True)
        self.addCleanup(self.admin.close)
        self.admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.addCleanup(
            self.admin.execute, sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema))
        )
        self.dsn = make_conninfo(
            DATABASE_URL,
            options=f"-c search_path={self.schema} -c lock_timeout=2000",
            application_name=self.schema,
        )
        engine = create_engine(
            "postgresql+psycopg://",
            creator=lambda: psycopg.connect(self.dsn),
            poolclass=NullPool,
        )
        self.addCleanup(engine.dispose)
        project = Path(__file__).resolve().parents[1]
        migration = Config(str(project / "alembic.ini"))
        with engine.begin() as connection:
            migration.attributes["connection"] = connection
            command.upgrade(migration, "head")

        self.store = PostgresStore(self.dsn)
        self.addCleanup(self.store.close)
        self.assertTrue(self.store.ready())

    def submit(self, key, actor="alice", tenant="alpha"):
        view, same = self.store.submit(
            tenant, actor, key, {"planned": ["CREATED"], "observed": ["APPROVED"]},
            request_id="demo-req", traceparent="00-0123456789abcdeffedcba9876543210-0123456789abcdef-01",
        )
        self.assertFalse(same)
        return view

    def claim(self, worker="test-worker", attempts=3):
        return self.store.claim(worker, 15, attempts)

    def force_expiry(self, table, row_id):
        # Fixed table names supplied by the tests. Expiry uses the DB clock;
        # selecting an expired timestamp keeps this verification deterministic.
        from psycopg import sql

        self.assertIn(table, ("jobs", "outbox_events"))
        with self.store.pool.connection() as db:
            db.execute(
                sql.SQL("UPDATE {} SET lease_until = 0 WHERE id = %s").format(sql.Identifier(table)),
                (row_id,),
            )

    def test_skip_locked_and_distinct_parallel_claims(self):
        import psycopg

        oldest = self.submit("oldest")
        second = self.submit("second")
        with psycopg.connect(self.dsn) as db:
            db.execute("SELECT id FROM jobs WHERE id = %s FOR UPDATE", (oldest["id"],))
            self.assertEqual(self.claim()["id"], second["id"])
        jobs = [oldest] + [self.submit(f"burst-{index}") for index in range(7)]
        with ThreadPoolExecutor(max_workers=8) as executor:
            claimed = list(executor.map(lambda index: self.claim(f"worker-{index}"), range(8)))
        self.assertEqual({item["id"] for item in claimed}, {item["id"] for item in jobs})
        self.assertEqual(len({item["lease_token"] for item in claimed}), 8)
        self.assertIsNone(self.claim())

    def test_database_clock_fencing_and_graceful_refund(self):
        job_id = self.submit("lease")["id"]
        first = self.claim()
        self.assertEqual(first["attempt"], 1)
        self.force_expiry("jobs", job_id)
        self.assertFalse(self.store.finish(job_id, first["lease_token"], {}, False))
        self.assertFalse(self.store.renew(job_id, first["lease_token"], 15))
        self.assertEqual(self.store.sweep(), 1)
        second = self.claim()
        self.assertNotEqual(first["lease_token"], second["lease_token"])
        self.assertEqual(second["attempt"], 2)
        self.assertFalse(self.store.release(job_id, first["lease_token"]))
        self.assertTrue(self.store.release(job_id, second["lease_token"]))
        third = self.claim(attempts=2)
        self.assertEqual(third["attempt"], 2)
        self.force_expiry("jobs", job_id)
        self.assertEqual(self.store.sweep(), 1)
        self.assertEqual(self.store.get_job(job_id, "alpha", "alice")["status"], "FAILED")
        self.assertEqual(self.store.retry("alpha", "alice", "submitter", job_id)["attempt"], 0)
        self.assertEqual(self.store.telemetry()["counters"]["lease_expired"], 2)

    def test_concurrent_approval_and_outbox_dead_letter_replay(self):
        job_id = self.submit("review")["id"]
        lease = self.claim()
        self.assertTrue(self.store.finish(job_id, lease["lease_token"], {"changes": []}, True))
        with ThreadPoolExecutor(max_workers=6) as executor:
            approvals = list(executor.map(
                lambda _: self.store.review(job_id, "alpha", "reviewer", "approve", "checked"),
                range(6),
            ))
        views, duplicates = zip(*approvals)
        self.assertEqual(sum(duplicates), 5)
        self.assertEqual(len({view["ticket_id"] for view in views}), 1)
        first = self.store.claim_outbox(10, 1)
        self.assertEqual(first["payload"]["ticket_id"], views[0]["ticket_id"])
        self.assertEqual(first["request_id"], "demo-req")
        self.assertIsNone(self.store.claim_outbox(10, 1))
        self.force_expiry("outbox_events", first["event_id"])
        self.assertFalse(self.store.settle_outbox(first["event_id"], first["lease_token"], delivered=True))
        self.assertEqual(self.store.sweep_outbox(1), 1)
        self.assertEqual(self.store.list_dlq("other"), [])
        self.assertEqual(self.store.list_dlq("alpha")[0]["event_id"], first["event_id"])
        self.store.replay_dlq("alpha", "ops", first["event_id"])
        second = self.store.claim_outbox(10, 1)
        self.assertEqual(second["event_id"], first["event_id"])
        self.assertEqual(second["attempt"], 1)
        self.assertNotEqual(second["lease_token"], first["lease_token"])
        self.assertTrue(self.store.settle_outbox(second["event_id"], second["lease_token"], delivered=True))
        self.assertEqual(self.store.list_dlq("alpha"), [])

    def test_approval_is_atomic_when_outbox_insert_fails(self):
        import psycopg

        job_id = self.submit("rollback")["id"]
        lease = self.claim()
        self.assertTrue(self.store.finish(job_id, lease["lease_token"], {}, True))
        with self.store.pool.connection() as db:
            db.execute("ALTER TABLE outbox_events ADD CHECK (kind <> 'ticket.created')")
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.store.review(job_id, "alpha", "reviewer", "approve", "checked")
        persisted = self.store.get_job(job_id, "alpha", "alice")
        self.assertEqual(persisted["status"], "AWAITING_REVIEW")
        self.assertIsNone(persisted["ticket_id"])
        self.assertIsNone(persisted["review"])
        self.assertFalse(any(event["type"] == "approved" for event in self.store.event_page(
            job_id, "alpha", "alice",
        )))

    def test_visibility_keyset_and_cancel(self):
        from app.store import StoreError

        alice = self.submit("alice")
        bob = self.submit("bob", actor="bob")
        self.submit("other", tenant="other")
        self.assertEqual([row["id"] for row in self.store.list_jobs("alpha", "alice", "submitter")], [alice["id"]])
        first = self.store.list_jobs("alpha", "op", "reviewer", limit=1)[0]
        self.assertEqual(first["id"], bob["id"])
        next_page = self.store.list_jobs(
            "alpha", "op", "reviewer", before=(first["created_at"], first["id"]),
        )
        self.assertEqual([row["id"] for row in next_page], [alice["id"]])
        with self.assertRaises(StoreError) as exc:
            self.store.cancel("alpha", "alice", bob["id"])
        self.assertEqual(exc.exception.status, 404)
        self.assertEqual(self.store.cancel("alpha", "alice", alice["id"])["status"], "CANCELLED")
        self.assertEqual(self.store.list_jobs("alpha", "op", "reviewer", "QUEUED")[0]["id"], bob["id"])

    def test_listen_and_durable_event_cursor(self):
        stop = threading.Event()
        notified = queue.Queue()
        listener = threading.Thread(target=self.store.listen, args=(stop, notified.put), daemon=True)
        listener.start()
        self.addCleanup(listener.join, 5)
        self.addCleanup(stop.set)
        # Wait until the dedicated database session has registered LISTEN.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            listening = self.admin.execute(
                """
                SELECT 1 FROM pg_stat_activity WHERE application_name = %s
                 AND state = 'idle' AND query = 'LISTEN reconciliation_events'
                """,
                (self.schema,),
            ).fetchone()
            if listening:
                break
            time.sleep(0.02)
        else:
            self.fail("LISTEN session did not register")
        job_id = self.submit("cursor")["id"]
        self.assertEqual(notified.get(timeout=5), job_id)
        _, initial = self.store.event_snapshot(job_id, "alpha", "alice")
        self.assertEqual([event["type"] for event in initial], ["submitted"])
        lease = self.claim()
        self.assertTrue(self.store.finish(job_id, lease["lease_token"], {}, False))
        view, tail = self.store.event_snapshot(job_id, "alpha", "alice", after=initial[-1]["id"])
        self.assertEqual(view["status"], "COMPLETED")
        self.assertEqual([event["type"] for event in tail], ["started", "completed"])
