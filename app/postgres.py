"""PostgreSQL storage for a leased queue, durable SSE, and webhook outbox."""

import json
import logging
import os
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

from .store import JOB_STATES, MAX_ACTIVE_JOBS_PER_TENANT, StoreError, _encode, same_request

LOGGER = logging.getLogger(__name__)
EVENT_CHANNEL = "reconciliation_events"
SCHEMA_REVISION = "20261228_01"
VIEW_FIELDS = """
    j.id, j.status, j.created_at, j.updated_at, j.started_at, j.attempt,
           j.result_json, j.error_code, j.request_id, j.traceparent,
           COALESCE(j.payload_json::jsonb->>'policy_version', 'legacy_v1') AS policy_version,
           t.id AS ticket_id, r.actor AS review_actor, r.decision, r.reason, r.at AS review_at
"""
VIEW_JOINS = """
      FROM jobs AS j
      LEFT JOIN tickets AS t ON t.job_id = j.id
      LEFT JOIN reviews AS r ON r.job_id = j.id
"""
VIEW_BASE = f"SELECT {VIEW_FIELDS} {VIEW_JOINS}"
VISIBLE = "j.id = %s AND j.tenant = %s AND (j.actor = %s OR %s)"


def _now(db):
    return db.execute("SELECT EXTRACT(EPOCH FROM clock_timestamp())::float8 AS now").fetchone()["now"]


def _view(row):
    if row is None:
        raise StoreError(404, "job_not_found")
    data = dict(row)
    encoded = data.pop("result_json")
    data["result"] = json.loads(encoded) if encoded is not None else None
    review = {
        "actor": data.pop("review_actor"),
        "decision": data.pop("decision"),
        "reason": data.pop("reason"),
        "at": data.pop("review_at"),
    }
    data["review"] = review if review["decision"] is not None else None
    return data


def _get(db, job_id, tenant, actor, reviewer):
    return _view(db.execute(f"{VIEW_BASE} WHERE {VISIBLE}", (job_id, tenant, actor, reviewer)).fetchone())


def _event(db, job_id, kind, at, **data):
    db.execute(
        "INSERT INTO events (job_id, type, at, data_json) VALUES (%s, %s, %s, %s)",
        (job_id, kind, at, _encode(data)),
    )
    # PostgreSQL publishes the wakeup only once this transaction commits.
    db.execute("SELECT pg_notify(%s, %s)", (EVENT_CHANNEL, job_id))


def _release(db, job_id, status, now, available, error=None, result=None):
    db.execute(
        """
        UPDATE jobs
           SET status = %s, updated_at = %s, available_at = %s, error_code = %s,
               result_json = %s, lease_token = NULL, lease_owner = NULL, lease_until = NULL
         WHERE id = %s
        """,
        (status, now, available, error, result, job_id),
    )


def _lease(db, job_id, token):
    row = db.execute(
        """
        SELECT attempt, lease_until FROM jobs
         WHERE id = %s AND status = 'RUNNING' AND lease_token = %s
         FOR UPDATE
        """,
        (job_id, token),
    ).fetchone()
    now = _now(db)
    valid = row if row is not None and row["lease_until"] > now else None
    return valid, now


def _lock_tenant(db, tenant):
    # Issuing the lock select as a separate statement gives a fresh READ COMMITTED
    # snapshot after an overlapping admission transaction finishes.
    db.execute("INSERT INTO tenant_admission (tenant) VALUES (%s) ON CONFLICT DO NOTHING", (tenant,))
    db.execute("SELECT tenant FROM tenant_admission WHERE tenant = %s FOR UPDATE", (tenant,))


def _check_capacity(db, tenant):
    occupied = db.execute(
        """
        SELECT 1 FROM jobs WHERE tenant = %s AND status IN ('QUEUED', 'RUNNING')
         LIMIT 1 OFFSET %s
        """,
        (tenant, MAX_ACTIVE_JOBS_PER_TENANT - 1),
    ).fetchone()
    if occupied is not None:
        raise StoreError(429, "tenant_queue_full")


def _reviewer(role):
    return role is True or role == "reviewer"


class PostgresStore:
    def __init__(self, database_url):
        self.database_url = database_url
        self.pool = ConnectionPool(
            database_url,
            kwargs={"row_factory": dict_row, "connect_timeout": 3},
            min_size=1,
            max_size=int(os.environ.get("RECON_DB_POOL_SIZE", "8")),
            timeout=4,
            open=False,
        )
        self.pool.open()

    def close(self):
        self.pool.close()

    def initialize(self):
        if not self.ready():
            raise RuntimeError("PostgreSQL schema unavailable. Run alembic upgrade head first.")

    def ready(self):
        try:
            with self.pool.connection() as db:
                revision = db.execute("SELECT version_num FROM alembic_version").fetchone()
                db.execute("SELECT 1 FROM jobs LIMIT 1")
                return revision is not None and revision["version_num"] == SCHEMA_REVISION
        except (psycopg.Error, PoolTimeout):
            return False

    def submit(self, tenant, actor, request_key, payload, request_id=None, traceparent=None):
        encoded = _encode(payload)
        with self.pool.connection() as db:
            _lock_tenant(db, tenant)
            existing = db.execute(
                "SELECT id, payload_json FROM jobs WHERE tenant = %s AND actor = %s AND request_key = %s",
                (tenant, actor, request_key),
            ).fetchone()
            if existing is not None:
                if not same_request(existing["payload_json"], payload):
                    raise StoreError(409, "idempotency_key_conflict")
                return _get(db, existing["id"], tenant, actor, False), True
            _check_capacity(db, tenant)
            job_id = str(uuid4())
            now = _now(db)
            snapshot = payload.get("policy_snapshot")
            if snapshot is not None:
                version = payload["policy_version"]
                if snapshot.get("version") != version:
                    raise StoreError(422, "invalid_policy_snapshot")
                policy = _encode(snapshot)
                db.execute(
                    """INSERT INTO policy_versions(version, snapshot_json, created_at)
                       VALUES (%s, %s, %s) ON CONFLICT (version) DO NOTHING""",
                    (version, policy, now),
                )
                registered = db.execute(
                    "SELECT snapshot_json FROM policy_versions WHERE version = %s", (version,)
                ).fetchone()
                if registered["snapshot_json"] != policy:
                    raise StoreError(409, "policy_version_conflict")
            db.execute(
                """
                INSERT INTO jobs (
                    id, tenant, actor, request_key, payload_json, status,
                    created_at, updated_at, available_at, request_id, traceparent
                ) VALUES (%s, %s, %s, %s, %s, 'QUEUED', %s, %s, %s, %s, %s)
                """,
                (job_id, tenant, actor, request_key, encoded, now, now, now, request_id, traceparent),
            )
            _event(db, job_id, "submitted", now, status="QUEUED")
            return _get(db, job_id, tenant, actor, False), False

    def get_job(self, job_id, tenant, actor, reviewer=False):
        with self.pool.connection() as db:
            return _get(db, job_id, tenant, actor, bool(reviewer))

    def event_snapshot(self, job_id, tenant, actor, reviewer=False, after=0, limit=50):
        if not 0 <= after <= 2**63 - 1 or not 1 <= limit <= 100:
            raise StoreError(422, "invalid_event_window")
        with self.pool.connection() as db:
            row = db.execute(
                f"""
                SELECT {VIEW_FIELDS}, feed.items
                {VIEW_JOINS}
                LEFT JOIN LATERAL (
                    SELECT jsonb_agg(jsonb_build_object(
                        'id', x.id, 'type', x.type, 'at', x.at, 'data', x.data_json::jsonb
                    ) ORDER BY x.id) AS items
                    FROM (
                        SELECT id, type, at, data_json FROM events
                         WHERE job_id = j.id AND id > %s
                         ORDER BY id LIMIT %s
                    ) AS x
                ) AS feed ON true
                WHERE {VISIBLE}
                """,
                (after, limit, job_id, tenant, actor, bool(reviewer)),
            ).fetchone()
            if row is None:
                raise StoreError(404, "job_not_found")
            events = row.pop("items") or []
            return _view(row), events

    def event_page(self, job_id, tenant, actor, reviewer=False, after=0, limit=50):
        return self.event_snapshot(job_id, tenant, actor, reviewer, after, limit)[1]

    def list_jobs(self, tenant, actor, role, status=None, before=None, limit=20):
        if not 1 <= limit <= 101 or (status is not None and status not in JOB_STATES):
            raise StoreError(422, "invalid_job_window")
        conditions = ["j.tenant = %s"]
        params = [tenant]
        if not _reviewer(role):
            conditions.append("j.actor = %s")
            params.append(actor)
        if status is not None:
            conditions.append("j.status = %s")
            params.append(status)
        if before is not None:
            conditions.append("(j.created_at, j.id) < (%s, %s)")
            params.extend(before)
        params.append(limit)
        clause = " AND ".join(conditions)
        with self.pool.connection() as db:
            rows = db.execute(
                f"{VIEW_BASE} WHERE {clause} ORDER BY j.created_at DESC, j.id DESC LIMIT %s",
                params,
            ).fetchall()
        return [_view(row) for row in rows]

    def cancel(self, tenant, actor, job_id):
        with self.pool.connection() as db:
            row = db.execute(
                "SELECT status FROM jobs WHERE id = %s AND tenant = %s AND actor = %s FOR UPDATE",
                (job_id, tenant, actor),
            ).fetchone()
            if row is None:
                raise StoreError(404, "job_not_found")
            if row["status"] == "CANCELLED":
                return _get(db, job_id, tenant, actor, False)
            if row["status"] != "QUEUED":
                raise StoreError(409, "job_not_queued")
            now = _now(db)
            _release(db, job_id, "CANCELLED", now, now)
            _event(db, job_id, "cancelled", now, status="CANCELLED", actor=actor)
            return _get(db, job_id, tenant, actor, False)

    def retry(self, tenant, actor, role, job_id):
        with self.pool.connection() as db:
            _lock_tenant(db, tenant)
            row = db.execute(
                f"SELECT j.status, j.error_code FROM jobs AS j WHERE {VISIBLE} FOR UPDATE",
                (job_id, tenant, actor, _reviewer(role)),
            ).fetchone()
            if row is None:
                raise StoreError(404, "job_not_found")
            if row["status"] != "FAILED":
                raise StoreError(409, "job_not_failed")
            _check_capacity(db, tenant)
            now = _now(db)
            _release(db, job_id, "QUEUED", now, now)
            db.execute("UPDATE jobs SET attempt = 0 WHERE id = %s", (job_id,))
            _event(
                db, job_id, "manual_retry", now, status="QUEUED",
                actor=actor, previous_error=row["error_code"],
            )
            return _get(db, job_id, tenant, actor, _reviewer(role))

    def claim(self, worker_id, lease_seconds, max_attempts):
        if lease_seconds <= 0 or max_attempts < 1:
            raise ValueError("Lease duration and attempt budget must be positive")
        with self.pool.connection() as db:
            ready_at = _now(db)
            row = db.execute(
                """
                SELECT id, attempt, payload_json, request_id, traceparent FROM jobs
                 WHERE status = 'QUEUED' AND available_at <= %s AND attempt < %s
                 ORDER BY available_at, created_at, id LIMIT 1
                 FOR UPDATE SKIP LOCKED
                """,
                (ready_at, max_attempts),
            ).fetchone()
            if row is None:
                return None
            now = _now(db)
            token = str(uuid4())
            attempt = row["attempt"] + 1
            db.execute(
                """
                UPDATE jobs
                   SET status = 'RUNNING', attempt = %s, attempt_budget = %s, updated_at = %s,
                       started_at = COALESCE(started_at, %s), error_code = NULL,
                       lease_owner = %s, lease_token = %s, lease_until = %s
                 WHERE id = %s
                """,
                (attempt, max_attempts, now, now, worker_id, token, now + lease_seconds, row["id"]),
            )
            _event(
                db, row["id"], "started", now, status="RUNNING",
                attempt=attempt, worker_id=worker_id,
            )
            return dict(
                id=row["id"], attempt=attempt, lease_token=token,
                payload=json.loads(row["payload_json"]), request_id=row["request_id"],
                traceparent=row["traceparent"],
            )

    def sweep(self, limit=100, max_attempts=3, retry_delay=0):
        if not 1 <= limit <= 1000 or max_attempts < 1 or retry_delay < 0:
            raise ValueError("Invalid sweep policy")
        with self.pool.connection() as db:
            now = _now(db)
            expired = db.execute(
                """
                SELECT id, attempt, attempt_budget FROM jobs
                 WHERE status = 'RUNNING' AND lease_until <= %s
                 ORDER BY lease_until, id LIMIT %s FOR UPDATE SKIP LOCKED
                """,
                (now, limit),
            ).fetchall()
            for row in expired:
                job_id = row["id"]
                attempt = row["attempt"]
                _event(db, job_id, "lease_expired", now, attempt=attempt)
                if attempt < row["attempt_budget"]:
                    _release(db, job_id, "QUEUED", now, now + retry_delay, "lease_expired")
                else:
                    _release(db, job_id, "FAILED", now, now, "lease_expired")
                    _event(db, job_id, "failed", now, status="FAILED", error_code="lease_expired")
            remaining = limit - len(expired)
            if not remaining:
                return len(expired)
            exhausted = db.execute(
                """
                SELECT id, error_code FROM jobs
                 WHERE status = 'QUEUED' AND available_at <= %s AND attempt >= %s
                 ORDER BY available_at, created_at, id LIMIT %s FOR UPDATE SKIP LOCKED
                """,
                (now, max_attempts, remaining),
            ).fetchall()
            for row in exhausted:
                error = row["error_code"] or "attempt_budget_exhausted"
                _release(db, row["id"], "FAILED", now, now, error)
                _event(db, row["id"], "failed", now, status="FAILED", error_code=error)
            return len(expired) + len(exhausted)

    def renew(self, job_id, lease_token, lease_seconds):
        if lease_seconds <= 0:
            raise ValueError("Lease duration must be positive")
        with self.pool.connection() as db:
            row, now = _lease(db, job_id, lease_token)
            if row is None:
                return False
            db.execute(
                "UPDATE jobs SET lease_until = GREATEST(lease_until, %s) WHERE id = %s",
                (now + lease_seconds, job_id),
            )
            return True

    def release(self, job_id, lease_token):
        with self.pool.connection() as db:
            row, now = _lease(db, job_id, lease_token)
            if row is None:
                return False
            _release(db, job_id, "QUEUED", now, now)
            db.execute("UPDATE jobs SET attempt = attempt - 1 WHERE id = %s", (job_id,))
            _event(db, job_id, "drained", now, status="QUEUED", attempt=row["attempt"])
            return True

    def finish(self, job_id, lease_token, result, needs_review):
        encoded = _encode(result)
        with self.pool.connection() as db:
            row, now = _lease(db, job_id, lease_token)
            if row is None:
                return False
            status = "AWAITING_REVIEW" if needs_review else "COMPLETED"
            _release(db, job_id, status, now, now, result=encoded)
            _event(db, job_id, status.lower(), now, status=status, attempt=row["attempt"])
            return True

    def fail(self, job_id, lease_token, error_code, retryable, max_attempts, retry_delay):
        if max_attempts < 1 or retry_delay < 0:
            raise ValueError("Invalid retry policy")
        with self.pool.connection() as db:
            row, now = _lease(db, job_id, lease_token)
            if row is None:
                return False
            attempt = row["attempt"]
            retry = retryable and attempt < max_attempts
            status = "QUEUED" if retry else "FAILED"
            available = now + retry_delay if retry else now
            _release(db, job_id, status, now, available, error_code)
            kind = "retry_scheduled" if retry else "failed"
            _event(db, job_id, kind, now, status=status, attempt=attempt, error_code=error_code)
            return True

    def review(self, job_id, tenant, actor, decision, reason):
        if decision not in ("approve", "reject"):
            raise StoreError(422, "invalid_review_decision")
        with self.pool.connection() as db:
            row = db.execute(
                """
                SELECT actor, status, request_id, traceparent FROM jobs
                 WHERE id = %s AND tenant = %s FOR UPDATE
                """,
                (job_id, tenant),
            ).fetchone()
            if row is None:
                raise StoreError(404, "job_not_found")
            if row["actor"] == actor:
                raise StoreError(403, "self_review_forbidden")
            prior = db.execute(
                "SELECT actor, decision, reason FROM reviews WHERE job_id = %s", (job_id,),
            ).fetchone()
            if prior is not None:
                if (prior["actor"], prior["decision"], prior["reason"]) != (actor, decision, reason):
                    raise StoreError(409, "review_conflict")
                return _get(db, job_id, tenant, actor, True), True
            if row["status"] != "AWAITING_REVIEW":
                raise StoreError(409, "job_not_awaiting_review")
            now = _now(db)
            db.execute(
                "INSERT INTO reviews (job_id, actor, decision, reason, at) VALUES (%s, %s, %s, %s, %s)",
                (job_id, actor, decision, reason, now),
            )
            status = "APPROVED" if decision == "approve" else "REJECTED"
            if decision == "approve":
                ticket_id = str(uuid4())
                db.execute("INSERT INTO tickets (id, job_id) VALUES (%s, %s)", (ticket_id, job_id))
                payload = _encode({
                    "event_type": "ticket.created", "tenant": tenant, "job_id": job_id,
                    "ticket_id": ticket_id, "reviewer": actor,
                })
                db.execute(
                    """
                    INSERT INTO outbox_events (
                        id, job_id, tenant, kind, payload_json, status, created_at,
                        available_at, request_id, traceparent
                    ) VALUES (%s, %s, %s, 'ticket.created', %s, 'PENDING', %s, %s, %s, %s)
                    """,
                    (str(uuid4()), job_id, tenant, payload, now, now, row["request_id"], row["traceparent"]),
                )
            db.execute("UPDATE jobs SET status = %s, updated_at = %s WHERE id = %s", (status, now, job_id))
            _event(db, job_id, status.lower(), now, status=status, reviewer=actor)
            return _get(db, job_id, tenant, actor, True), False

    def claim_outbox(self, lease_seconds, max_attempts):
        if lease_seconds <= 0 or max_attempts < 1:
            raise ValueError("Invalid outbox lease policy")
        with self.pool.connection() as db:
            now = _now(db)
            row = db.execute(
                """
                SELECT id, payload_json, attempt, request_id, traceparent FROM outbox_events
                 WHERE status = 'PENDING' AND available_at <= %s AND attempt < %s
                 ORDER BY available_at, created_at, id LIMIT 1
                 FOR UPDATE SKIP LOCKED
                """,
                (now, max_attempts),
            ).fetchone()
            if row is None:
                return None
            now = _now(db)
            token = str(uuid4())
            attempt = row["attempt"] + 1
            db.execute(
                """
                UPDATE outbox_events
                   SET status = 'DELIVERING', attempt = %s, max_attempts = %s,
                       lease_token = %s, lease_until = %s
                 WHERE id = %s
                """,
                (attempt, max_attempts, token, now + lease_seconds, row["id"]),
            )
            return dict(
                event_id=row["id"], lease_token=token, attempt=attempt,
                payload=json.loads(row["payload_json"]), request_id=row["request_id"],
                traceparent=row["traceparent"],
            )

    @staticmethod
    def _outbox_dead(db, row, now, error):
        db.execute(
            """
            UPDATE outbox_events
               SET status = 'DEAD', error_code = %s, available_at = %s,
                   lease_token = NULL, lease_until = NULL
             WHERE id = %s
            """,
            (error, now, row["id"]),
        )
        db.execute(
            """
            INSERT INTO outbox_dlq (event_id, tenant, attempt, error_code, failed_at)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (row["id"], row["tenant"], row["attempt"], error, now),
        )

    @staticmethod
    def _outbox_retry(db, row, now, available, error):
        db.execute(
            """
            UPDATE outbox_events
               SET status = 'PENDING', error_code = %s, available_at = %s,
                   lease_token = NULL, lease_until = NULL
             WHERE id = %s
            """,
            (error, available, row["id"]),
        )
        _event(db, row["job_id"], "outbox_retry", now, event_id=row["id"], error_code=error)

    def settle_outbox(
        self, event_id, lease_token, *, delivered, error_code=None,
        retry_delay=0, max_attempts=5, permanent=False,
    ):
        if max_attempts < 1 or retry_delay < 0:
            raise ValueError("Invalid outbox retry policy")
        with self.pool.connection() as db:
            row = db.execute(
                """
                SELECT id, job_id, tenant, attempt, lease_until FROM outbox_events
                 WHERE id = %s AND status = 'DELIVERING' AND lease_token = %s FOR UPDATE
                """,
                (event_id, lease_token),
            ).fetchone()
            now = _now(db)
            if row is None or row["lease_until"] <= now:
                return False
            if delivered:
                db.execute(
                    """
                    UPDATE outbox_events
                       SET status = 'DELIVERED', delivered_at = %s, error_code = NULL,
                           lease_token = NULL, lease_until = NULL
                     WHERE id = %s
                    """,
                    (now, event_id),
                )
            elif permanent or row["attempt"] >= max_attempts:
                self._outbox_dead(db, row, now, error_code or "delivery_failed")
            else:
                self._outbox_retry(db, row, now, now + retry_delay, error_code or "delivery_failed")
            return True

    def sweep_outbox(self, max_attempts, limit=100):
        if not 1 <= limit <= 1000 or max_attempts < 1:
            raise ValueError("Invalid outbox sweep policy")
        with self.pool.connection() as db:
            now = _now(db)
            expired = db.execute(
                """
                SELECT id, job_id, tenant, attempt, max_attempts FROM outbox_events
                 WHERE status = 'DELIVERING' AND lease_until <= %s
                 ORDER BY lease_until, id LIMIT %s FOR UPDATE SKIP LOCKED
                """,
                (now, limit),
            ).fetchall()
            for row in expired:
                if row["attempt"] >= row["max_attempts"]:
                    self._outbox_dead(db, row, now, "delivery_lease_expired")
                else:
                    self._outbox_retry(db, row, now, now, "delivery_lease_expired")
            remaining = limit - len(expired)
            if not remaining:
                return len(expired)
            exhausted = db.execute(
                """
                SELECT id, job_id, tenant, attempt, error_code FROM outbox_events
                 WHERE status = 'PENDING' AND available_at <= %s AND attempt >= %s
                 ORDER BY available_at, created_at, id LIMIT %s FOR UPDATE SKIP LOCKED
                """,
                (now, max_attempts, remaining),
            ).fetchall()
            for row in exhausted:
                self._outbox_dead(db, row, now, row["error_code"] or "delivery_budget_exhausted")
            return len(expired) + len(exhausted)

    def list_dlq(self, tenant, limit=100):
        if not 1 <= limit <= 100:
            raise StoreError(422, "invalid_dlq_window")
        with self.pool.connection() as db:
            return db.execute(
                """
                SELECT d.event_id, e.job_id, d.attempt, d.error_code, d.failed_at AS dead_at
                  FROM outbox_dlq AS d JOIN outbox_events AS e ON e.id = d.event_id
                 WHERE d.tenant = %s AND d.replayed_at IS NULL
                 ORDER BY d.failed_at DESC, d.id DESC LIMIT %s
                """,
                (tenant, limit),
            ).fetchall()

    def replay_dlq(self, tenant, actor, event_id):
        with self.pool.connection() as db:
            row = db.execute(
                "SELECT job_id, status FROM outbox_events WHERE id = %s AND tenant = %s FOR UPDATE",
                (event_id, tenant),
            ).fetchone()
            if row is None:
                raise StoreError(404, "outbox_event_not_found")
            if row["status"] != "DEAD":
                raise StoreError(409, "outbox_event_not_dead")
            now = _now(db)
            db.execute(
                """
                UPDATE outbox_dlq SET replayed_at = %s, replayed_by = %s
                 WHERE event_id = %s AND replayed_at IS NULL
                """,
                (now, actor, event_id),
            )
            db.execute(
                """
                UPDATE outbox_events
                   SET status = 'PENDING', available_at = %s, attempt = 0, error_code = NULL
                 WHERE id = %s
                """,
                (now, event_id),
            )
            _event(db, row["job_id"], "outbox_replayed", now, event_id=event_id, actor=actor)
            return dict(event_id=event_id, state="PENDING")

    def listen(self, stop, callback):
        """Listen on one dedicated connection. Clients retain their durable cursor."""
        while not stop.is_set():
            try:
                with psycopg.connect(self.database_url, autocommit=True, connect_timeout=3) as db:
                    db.execute("LISTEN reconciliation_events")
                    while not stop.is_set():
                        for notice in db.notifies(timeout=0.5):
                            callback(notice.payload)
            except psycopg.Error as exc:
                if not stop.is_set():
                    LOGGER.warning("SSE listener reconnecting after %s", type(exc).__name__)
                    stop.wait(1)

    def counts(self):
        counts = dict.fromkeys(JOB_STATES, 0)
        with self.pool.connection() as db:
            rows = db.execute("SELECT status, COUNT(*) AS count FROM jobs GROUP BY status").fetchall()
        counts.update((row["status"], row["count"]) for row in rows)
        return counts

    def telemetry(self):
        names = {
            "lease_expired": "lease_expired",
            "retry_scheduled": "job_retries",
            "failed": "job_failed",
            "outbox_retry": "outbox_retries",
        }
        counters = dict.fromkeys(names.values(), 0)
        with self.pool.connection() as db:
            rows = db.execute(
                """
                SELECT type, COUNT(*) AS count FROM events
                 WHERE type IN ('lease_expired', 'retry_scheduled', 'failed', 'outbox_retry')
                 GROUP BY type
                """
            ).fetchall()
            for row in rows:
                counters[names[row["type"]]] = row["count"]
            counters["outbox_dead"] = db.execute(
                "SELECT COUNT(*) AS count FROM outbox_dlq"
            ).fetchone()["count"]
            queue = db.execute(
                """
                SELECT GREATEST(0, started_at - created_at) AS seconds FROM jobs
                 WHERE started_at IS NOT NULL ORDER BY started_at DESC LIMIT 1000
                """
            ).fetchall()
            outbox = db.execute(
                """
                SELECT GREATEST(0, delivered_at - created_at) AS seconds FROM outbox_events
                 WHERE delivered_at IS NOT NULL ORDER BY delivered_at DESC LIMIT 1000
                """
            ).fetchall()
        return {
            "counters": counters,
            "queue_seconds": [row["seconds"] for row in queue],
            "outbox_seconds": [row["seconds"] for row in outbox],
        }
