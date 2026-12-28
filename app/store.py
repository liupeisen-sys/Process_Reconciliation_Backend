"""SQLite state transitions for durable reconciliation jobs."""

import json
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import uuid4


JOB_STATES = (
    "QUEUED",
    "RUNNING",
    "COMPLETED",
    "AWAITING_REVIEW",
    "APPROVED",
    "REJECTED",
    "FAILED",
    "CANCELLED",
)
MAX_ACTIVE_JOBS_PER_TENANT = 100
DEFAULT_DB_PATH = Path("data/reconciliation.sqlite3")


def is_database_busy(exc: sqlite3.OperationalError) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    return code is not None and (code & 0xFF) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}

SCHEMA = """
CREATE TABLE IF NOT EXISTS policy_versions (
    version TEXT PRIMARY KEY,
    snapshot_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    actor TEXT NOT NULL,
    request_key TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'AWAITING_REVIEW',
                   'APPROVED', 'REJECTED', 'FAILED', 'CANCELLED')
    ),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    available_at REAL NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    lease_token TEXT,
    lease_owner TEXT,
    lease_until REAL,
    result_json TEXT,
    error_code TEXT,
    started_at REAL,
    request_id TEXT,
    traceparent TEXT,
    UNIQUE (tenant, actor, request_key),
    CHECK (
        (status = 'RUNNING' AND lease_token IS NOT NULL
            AND lease_owner IS NOT NULL AND lease_until IS NOT NULL)
        OR
        (status <> 'RUNNING' AND lease_token IS NULL
            AND lease_owner IS NULL AND lease_until IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS jobs_queue ON jobs (available_at, created_at, id)
    WHERE status = 'QUEUED';
CREATE INDEX IF NOT EXISTS jobs_expiry ON jobs (lease_until, id)
    WHERE status = 'RUNNING';
CREATE INDEX IF NOT EXISTS jobs_tenant_active ON jobs (tenant)
    WHERE status IN ('QUEUED', 'RUNNING');

CREATE TABLE IF NOT EXISTS reviews (
    job_id TEXT PRIMARY KEY REFERENCES jobs (id),
    actor TEXT NOT NULL,
    decision TEXT NOT NULL CHECK (decision IN ('approve', 'reject')),
    reason TEXT NOT NULL,
    at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS tickets (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs (id)
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL REFERENCES jobs (id),
    type TEXT NOT NULL,
    at REAL NOT NULL,
    data_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_feed ON events (job_id, id);

CREATE INDEX IF NOT EXISTS jobs_tenant_pagination ON jobs (tenant, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS jobs_actor_pagination ON jobs (tenant, actor, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS jobs_tenant_status ON jobs (tenant, status, created_at DESC, id DESC);
CREATE TABLE IF NOT EXISTS outbox_events (
    id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs (id),
    payload_json TEXT NOT NULL,
    request_id TEXT,
    traceparent TEXT,
    state TEXT NOT NULL CHECK (state IN ('PENDING','SENDING','DELIVERED','DEAD')),
    created_at REAL NOT NULL,
    available_at REAL NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    lease_token TEXT,
    lease_until REAL,
    error_code TEXT,
    delivered_at REAL,
    CHECK ((state = 'SENDING') = (lease_token IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox_events (available_at, id) WHERE state = 'PENDING';
CREATE INDEX IF NOT EXISTS outbox_expiry ON outbox_events (lease_until, id) WHERE state = 'SENDING';
CREATE TABLE IF NOT EXISTS outbox_dlq (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL REFERENCES outbox_events (id),
    tenant TEXT NOT NULL,
    error_code TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    dead_at REAL NOT NULL,
    replayed_at REAL,
    replayed_by TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS outbox_dlq_active ON outbox_dlq (event_id) WHERE replayed_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_dlq_tenant ON outbox_dlq (tenant, id DESC) WHERE replayed_at IS NULL;

"""

VIEW_JOIN = """
SELECT j.id, j.status, j.created_at, j.updated_at, j.attempt, j.result_json,
       j.error_code, t.id AS ticket_id, r.actor AS review_actor, r.decision,
       r.reason, r.at AS review_at, j.started_at, j.request_id, j.traceparent,
       COALESCE(json_extract(j.payload_json, '$.policy_version'), 'legacy_v1') AS policy_version
FROM jobs AS j
LEFT JOIN tickets AS t ON t.job_id = j.id
LEFT JOIN reviews AS r ON r.job_id = j.id
"""
VIEW_QUERY = VIEW_JOIN + " WHERE j.id = ? AND j.tenant = ? AND (j.actor = ? OR ?)"


class StoreError(Exception):
    """A domain failure an API can translate to an HTTP response."""

    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


def _encode(value: dict) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def same_request(previous, current):
    # Policy snapshots are server data. Implicit legacy submissions made by v1
    # are equivalent to the same explicit version submitted to v2.
    def client_payload(value):
        normalized = dict(value) if isinstance(value, dict) else json.loads(value)
        normalized.pop("policy_snapshot", None)
        normalized.setdefault("policy_version", "legacy_v1")
        return _encode(normalized)

    return client_payload(previous) == client_payload(current)


def _event(db, job_id, kind, now, **data):
    db.execute(
        "INSERT INTO events (job_id, type, at, data_json) VALUES (?, ?, ?, ?)",
        (job_id, kind, now, _encode(data)),
    )


def _view(db, job_id, tenant, actor, reviewer):
    row = db.execute(VIEW_QUERY, (job_id, tenant, actor, int(reviewer))).fetchone()
    if row is None:
        raise StoreError(404, "job_not_found")
    return _unpack_view(row)


def _unpack_view(row):
    view = dict(row)
    result = view.pop("result_json")
    view["result"] = json.loads(result) if result is not None else None
    review = {
        "actor": view.pop("review_actor"),
        "decision": view.pop("decision"),
        "reason": view.pop("reason"),
        "at": view.pop("review_at"),
    }
    view["review"] = review if review["decision"] is not None else None
    return view


def _release(db, job_id, status, now, available_at, error_code=None, result_json=None):
    db.execute(
        """
        UPDATE jobs
           SET status = ?, updated_at = ?, available_at = ?, error_code = ?, result_json = ?,
               lease_token = NULL, lease_owner = NULL, lease_until = NULL
         WHERE id = ?
        """,
        (status, now, available_at, error_code, result_json, job_id),
    )


def _active_attempt(db, job_id, lease_token, now):
    row = db.execute(
        """
        SELECT attempt FROM jobs
         WHERE id = ? AND status = 'RUNNING' AND lease_token = ? AND lease_until > ?
        """,
        (job_id, lease_token, now),
    ).fetchone()
    return row["attempt"] if row is not None else None


class Store:
    """Local persistent store, with one SQLite connection per operation."""

    def __init__(self, path: str | Path, clock=time.time):
        if str(path) == ":memory:":
            raise ValueError("Use a file-backed SQLite database")
        self.path = Path(path)
        self.clock = clock

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=5.0, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("PRAGMA synchronous = FULL")
        return db

    @contextmanager
    def _write(self):
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    def initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db:
            mode = db.execute("PRAGMA journal_mode = WAL").fetchone()[0]
            if mode.lower() != "wal":
                raise RuntimeError("SQLite could not enable WAL mode")
            if db.execute("PRAGMA user_version").fetchone()[0] == 2:
                return
            # Rebuild v1 jobs to extend its CHECK constraint without dropping
            # existing reviews, tickets, or events. All DDL is transactional.
            db.execute("PRAGMA foreign_keys = OFF")
            with db:
                db.execute("BEGIN IMMEDIATE")
                version = db.execute("PRAGMA user_version").fetchone()[0]
                if version not in (0, 1, 2):
                    raise RuntimeError(f"Unsupported database schema version: {version}")
                if version == 2:
                    return
                if version == 1:
                    db.execute("PRAGMA legacy_alter_table = ON")
                    db.execute("ALTER TABLE jobs RENAME TO jobs_v1")
                    for index in ("jobs_queue", "jobs_expiry", "jobs_tenant_active"):
                        db.execute(f"DROP INDEX IF EXISTS {index}")
                for statement in SCHEMA.split(";"):
                    if statement.strip():
                        db.execute(statement)
                if version == 1:
                    columns = ("id, tenant, actor, request_key, payload_json, status, "
                               "created_at, updated_at, available_at, attempt, lease_token, "
                               "lease_owner, lease_until, result_json, error_code")
                    db.execute(f"INSERT INTO jobs ({columns}) SELECT {columns} FROM jobs_v1")
                    db.execute("DROP TABLE jobs_v1")
                if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
                    raise RuntimeError("SQLite migration failed foreign key validation")
                db.execute("PRAGMA user_version = 2")

    def close(self):
        pass

    def ready(self) -> bool:
        if not self.path.is_file():
            return False
        try:
            with closing(self._connect()) as db:
                db.execute("SELECT 1 FROM jobs LIMIT 1").fetchone()
                return db.execute("PRAGMA user_version").fetchone()[0] == 2
        except sqlite3.Error:
            return False

    def submit(self, tenant: str, actor: str, request_key: str, payload: dict,
               request_id=None, traceparent=None):
        encoded = _encode(payload)
        with self._write() as db:
            existing = db.execute(
                "SELECT id, payload_json FROM jobs WHERE tenant = ? AND actor = ? AND request_key = ?",
                (tenant, actor, request_key),
            ).fetchone()
            if existing is not None:
                if not same_request(existing["payload_json"], payload):
                    raise StoreError(409, "idempotency_key_conflict")
                return _view(db, existing["id"], tenant, actor, False), True

            at_capacity = db.execute(
                """
                SELECT 1 FROM jobs WHERE tenant = ? AND status IN ('QUEUED', 'RUNNING')
                 LIMIT 1 OFFSET ?
                """,
                (tenant, MAX_ACTIVE_JOBS_PER_TENANT - 1),
            ).fetchone()
            if at_capacity is not None:
                raise StoreError(429, "tenant_queue_full")

            job_id = str(uuid4())
            now = self.clock()
            snapshot = payload.get("policy_snapshot")
            if snapshot is not None:
                version = payload["policy_version"]
                if snapshot.get("version") != version:
                    raise StoreError(422, "invalid_policy_snapshot")
                policy = _encode(snapshot)
                db.execute(
                    "INSERT OR IGNORE INTO policy_versions(version, snapshot_json, created_at) VALUES (?, ?, ?)",
                    (version, policy, now),
                )
                registered = db.execute(
                    "SELECT snapshot_json FROM policy_versions WHERE version = ?", (version,)
                ).fetchone()
                if registered["snapshot_json"] != policy:
                    raise StoreError(409, "policy_version_conflict")
            db.execute(
                """
                INSERT INTO jobs (
                    id, tenant, actor, request_key, payload_json, status,
                    created_at, updated_at, available_at, request_id, traceparent
                ) VALUES (?, ?, ?, ?, ?, 'QUEUED', ?, ?, ?, ?, ?)
                """,
                (job_id, tenant, actor, request_key, encoded, now, now, now, request_id, traceparent),
            )
            _event(db, job_id, "submitted", now, status="QUEUED")
            return _view(db, job_id, tenant, actor, False), False

    def get_job(self, job_id: str, tenant: str, actor: str, reviewer=False):
        with closing(self._connect()) as db:
            return _view(db, job_id, tenant, actor, reviewer)

    def list_jobs(self, tenant, actor, role, status=None, before=None, limit=20):
        reviewer = role == "reviewer"
        query = VIEW_JOIN + " WHERE j.tenant = ?"
        params = [tenant]
        if not reviewer:
            query += " AND j.actor = ?"
            params.append(actor)
        if status is not None:
            query += " AND j.status = ?"
            params.append(status)
        if before is not None:
            query += " AND (j.created_at, j.id) < (?, ?)"
            params.extend(before)
        query += " ORDER BY j.created_at DESC, j.id DESC LIMIT ?"
        with closing(self._connect()) as db:
            return [_unpack_view(row) for row in db.execute(query, (*params, limit))]

    def cancel(self, tenant, actor, job_id):
        with self._write() as db:
            job = _view(db, job_id, tenant, actor, False)
            if job["status"] == "CANCELLED":
                return job
            if job["status"] != "QUEUED":
                raise StoreError(409, "job_not_queued")
            now = self.clock()
            _release(db, job_id, "CANCELLED", now, now)
            _event(db, job_id, "cancelled", now, status="CANCELLED", actor=actor)
            return _view(db, job_id, tenant, actor, False)

    def retry(self, tenant, actor, role, job_id):
        reviewer = role == "reviewer"
        with self._write() as db:
            job = _view(db, job_id, tenant, actor, reviewer)
            if job["status"] != "FAILED":
                raise StoreError(409, "job_not_failed")
            active = db.execute(
                "SELECT COUNT(*) FROM jobs WHERE tenant = ? AND status IN ('QUEUED','RUNNING')",
                (tenant,),
            ).fetchone()[0]
            if active >= MAX_ACTIVE_JOBS_PER_TENANT:
                raise StoreError(429, "tenant_queue_full")
            now = self.clock()
            _release(db, job_id, "QUEUED", now, now)
            db.execute("UPDATE jobs SET attempt = 0 WHERE id = ?", (job_id,))
            _event(db, job_id, "manual_retry", now, status="QUEUED", actor=actor,
                   previous_error=job["error_code"])
            return _view(db, job_id, tenant, actor, reviewer)

    def event_snapshot(self, job_id, tenant, actor, reviewer=False, after=0, limit=50):
        if not 0 <= after <= 2**63 - 1 or not 1 <= limit <= 100:
            raise StoreError(422, "invalid_event_window")
        with closing(self._connect()) as db, db:
            db.execute("BEGIN")
            job = _view(db, job_id, tenant, actor, reviewer)
            rows = db.execute(
                """
                SELECT id, type, at, data_json FROM events
                 WHERE job_id = ? AND id > ? ORDER BY id LIMIT ?
                """,
                (job_id, after, limit),
            ).fetchall()
        return job, [
            dict(id=r["id"], type=r["type"], at=r["at"], data=json.loads(r["data_json"]))
            for r in rows
        ]

    def event_page(self, job_id, tenant, actor, reviewer=False, after=0, limit=50):
        return self.event_snapshot(job_id, tenant, actor, reviewer, after, limit)[1]

    def claim(self, worker_id, lease_seconds, max_attempts):
        if lease_seconds <= 0 or max_attempts < 1:
            raise ValueError("Lease duration and attempt budget must be positive")
        with self._write() as db:
            now = self.clock()
            row = db.execute(
                """
                SELECT id, payload_json, attempt, request_id, traceparent FROM jobs
                 WHERE status = 'QUEUED' AND available_at <= ? AND attempt < ?
                 ORDER BY available_at, created_at, id LIMIT 1
                """,
                (now, max_attempts),
            ).fetchone()
            if row is None:
                return None
            job_id = row["id"]
            attempt = row["attempt"] + 1
            lease_token = str(uuid4())
            db.execute(
                """
                UPDATE jobs
                   SET status = 'RUNNING', attempt = ?, updated_at = ?, error_code = NULL,
                       lease_owner = ?, lease_token = ?, lease_until = ?,
                       started_at = COALESCE(started_at, ?)
                 WHERE id = ?
                """,
                (attempt, now, worker_id, lease_token, now + lease_seconds, now, job_id),
            )
            _event(db, job_id, "started", now, status="RUNNING", attempt=attempt,
                   worker_id=worker_id)
            return dict(id=job_id, payload=json.loads(row["payload_json"]),
                        lease_token=lease_token, attempt=attempt,
                        request_id=row["request_id"], traceparent=row["traceparent"])

    def sweep(self, limit=100, max_attempts=3, retry_delay=0):
        if limit < 1 or max_attempts < 1 or retry_delay < 0:
            raise ValueError("Invalid sweep configuration")
        with self._write() as db:
            now = self.clock()
            rows = db.execute(
                """SELECT id, attempt FROM jobs WHERE status = 'RUNNING' AND lease_until <= ?
                    ORDER BY lease_until, id LIMIT ?""",
                (now, limit),
            ).fetchall()
            for row in rows:
                job_id = row["id"]
                _event(db, job_id, "lease_expired", now, attempt=row["attempt"])
                if row["attempt"] < max_attempts:
                    _release(db, job_id, "QUEUED", now, now + retry_delay, "lease_expired")
                else:
                    _release(db, job_id, "FAILED", now, now, "lease_expired")
                    _event(db, job_id, "failed", now, status="FAILED", error_code="lease_expired")
            remainder = limit - len(rows)
            exhausted = db.execute(
                """SELECT id, error_code FROM jobs
                    WHERE status = 'QUEUED' AND available_at <= ? AND attempt >= ?
                    ORDER BY available_at, created_at, id LIMIT ?""",
                (now, max_attempts, remainder),
            ).fetchall()
            for row in exhausted:
                code = row["error_code"] or "attempt_budget_exhausted"
                _release(db, row["id"], "FAILED", now, now, code)
                _event(db, row["id"], "failed", now, status="FAILED", error_code=code)
            return len(rows) + len(exhausted)

    def release(self, job_id, lease_token):
        with self._write() as db:
            now = self.clock()
            attempt = _active_attempt(db, job_id, lease_token, now)
            if attempt is None:
                return False
            _release(db, job_id, "QUEUED", now, now)
            db.execute("UPDATE jobs SET attempt = attempt - 1 WHERE id = ?", (job_id,))
            _event(db, job_id, "drained", now, status="QUEUED", attempt=attempt)
            return True

    def renew(self, job_id, lease_token, lease_seconds) -> bool:
        if lease_seconds <= 0:
            raise ValueError("Lease duration must be positive")
        with self._write() as db:
            now = self.clock()
            result = db.execute(
                """
                UPDATE jobs SET lease_until = MAX(lease_until, ?)
                 WHERE id = ? AND status = 'RUNNING' AND lease_token = ? AND lease_until > ?
                """,
                (now + lease_seconds, job_id, lease_token, now),
            )
            return result.rowcount == 1

    def finish(self, job_id, lease_token, result: dict, needs_review: bool) -> bool:
        encoded = _encode(result)
        with self._write() as db:
            now = self.clock()
            attempt = _active_attempt(db, job_id, lease_token, now)
            if attempt is None:
                return False
            status = "AWAITING_REVIEW" if needs_review else "COMPLETED"
            _release(db, job_id, status, now, now, result_json=encoded)
            _event(db, job_id, status.lower(), now, status=status, attempt=attempt)
            return True

    def fail(self, job_id, lease_token, error_code, retryable, max_attempts, retry_delay) -> bool:
        if max_attempts < 1 or retry_delay < 0:
            raise ValueError("Invalid retry policy")
        with self._write() as db:
            now = self.clock()
            attempt = _active_attempt(db, job_id, lease_token, now)
            if attempt is None:
                return False
            retry = retryable and attempt < max_attempts
            status = "QUEUED" if retry else "FAILED"
            available = now + retry_delay if retry else now
            _release(db, job_id, status, now, available, error_code=error_code)
            kind = "retry_scheduled" if retry else "failed"
            _event(db, job_id, kind, now, status=status, attempt=attempt, error_code=error_code)
            return True

    def review(self, job_id, tenant, actor, decision, reason):
        if decision not in ("approve", "reject"):
            raise StoreError(422, "invalid_review_decision")
        with self._write() as db:
            own = db.execute(
                "SELECT actor, status, request_id, traceparent FROM jobs WHERE id = ? AND tenant = ?", (job_id, tenant)
            ).fetchone()
            if own is None:
                raise StoreError(404, "job_not_found")
            if own["actor"] == actor:
                raise StoreError(403, "self_review_forbidden")

            existing = db.execute(
                "SELECT actor, decision, reason FROM reviews WHERE job_id = ?", (job_id,)
            ).fetchone()
            if existing is not None:
                if tuple(existing) != (actor, decision, reason):
                    raise StoreError(409, "review_conflict")
                return _view(db, job_id, tenant, actor, True), True

            if own["status"] != "AWAITING_REVIEW":
                raise StoreError(409, "job_not_awaiting_review")
            now = self.clock()
            db.execute(
                "INSERT INTO reviews (job_id, actor, decision, reason, at) VALUES (?, ?, ?, ?, ?)",
                (job_id, actor, decision, reason, now),
            )
            status = "APPROVED" if decision == "approve" else "REJECTED"
            if decision == "approve":
                ticket_id, event_id = str(uuid4()), str(uuid4())
                db.execute("INSERT INTO tickets (id, job_id) VALUES (?, ?)", (ticket_id, job_id))
                payload = dict(event_type="ticket.created", tenant=tenant, job_id=job_id,
                               ticket_id=ticket_id, reviewer=actor)
                db.execute(
                    """INSERT INTO outbox_events (
                           id, tenant, job_id, payload_json, request_id, traceparent,
                           state, created_at, available_at
                       ) VALUES (?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)""",
                    (event_id, tenant, job_id, _encode(payload), own["request_id"],
                     own["traceparent"], now, now),
                )
            db.execute(
                "UPDATE jobs SET status = ?, updated_at = ? WHERE id = ?", (status, now, job_id)
            )
            _event(db, job_id, status.lower(), now, status=status, reviewer=actor)
            return _view(db, job_id, tenant, actor, True), False

    def counts(self) -> dict[str, int]:
        counts = dict.fromkeys(JOB_STATES, 0)
        with closing(self._connect()) as db:
            for row in db.execute("SELECT status, COUNT(*) AS count FROM jobs GROUP BY status"):
                counts[row["status"]] = row["count"]
        return counts

    def claim_outbox(self, lease_seconds, max_attempts):
        if lease_seconds <= 0 or max_attempts < 1:
            raise ValueError("Invalid delivery budget")
        with self._write() as db:
            now = self.clock()
            row = db.execute(
                """SELECT id, payload_json, request_id, traceparent, attempt
                     FROM outbox_events
                    WHERE state = 'PENDING' AND available_at <= ? AND attempt < ?
                    ORDER BY available_at, id LIMIT 1""",
                (now, max_attempts),
            ).fetchone()
            if row is None:
                return None
            token = str(uuid4())
            db.execute(
                """UPDATE outbox_events SET state = 'SENDING', attempt = attempt + 1,
                       lease_token = ?, lease_until = ? WHERE id = ?""",
                (token, now + lease_seconds, row["id"]),
            )
            return dict(event_id=row["id"], lease_token=token, attempt=row["attempt"] + 1,
                        payload=json.loads(row["payload_json"]), request_id=row["request_id"],
                        traceparent=row["traceparent"])

    @staticmethod
    def _dead_outbox(db, row, now, code):
        db.execute(
            """UPDATE outbox_events SET state = 'DEAD', lease_token = NULL,
                   lease_until = NULL, error_code = ? WHERE id = ?""",
            (code, row["id"]),
        )
        db.execute(
            """INSERT INTO outbox_dlq(event_id, tenant, error_code, attempt, dead_at)
               VALUES (?, ?, ?, ?, ?)""",
            (row["id"], row["tenant"], code, row["attempt"], now),
        )

    def settle_outbox(self, event_id, lease_token, *, delivered, error_code=None,
                      retry_delay=0, max_attempts=5, permanent=False):
        if retry_delay < 0 or max_attempts < 1:
            raise ValueError("Invalid delivery retry policy")
        with self._write() as db:
            now = self.clock()
            row = db.execute(
                """SELECT id, tenant, attempt, job_id FROM outbox_events
                    WHERE id = ? AND state = 'SENDING' AND lease_token = ? AND lease_until > ?""",
                (event_id, lease_token, now),
            ).fetchone()
            if row is None:
                return False
            code = error_code or "delivery_failed"
            if delivered:
                db.execute(
                    """UPDATE outbox_events SET state = 'DELIVERED', delivered_at = ?, error_code = NULL,
                           lease_token = NULL, lease_until = NULL WHERE id = ?""",
                    (now, event_id),
                )
            elif permanent or row["attempt"] >= max_attempts:
                self._dead_outbox(db, row, now, code)
            else:
                db.execute(
                    """UPDATE outbox_events SET state = 'PENDING', available_at = ?, error_code = ?,
                           lease_token = NULL, lease_until = NULL WHERE id = ?""",
                    (now + retry_delay, code, event_id),
                )
                _event(db, row["job_id"], "outbox_retry", now, event_id=event_id, error_code=code)
            return True

    def sweep_outbox(self, max_attempts, limit=100):
        if max_attempts < 1 or limit < 1:
            raise ValueError("Invalid delivery sweep configuration")
        with self._write() as db:
            now = self.clock()
            rows = db.execute(
                """SELECT id, tenant, attempt, job_id FROM outbox_events
                    WHERE state = 'SENDING' AND lease_until <= ?
                    ORDER BY lease_until, id LIMIT ?""",
                (now, limit),
            ).fetchall()
            for row in rows:
                if row["attempt"] >= max_attempts:
                    self._dead_outbox(db, row, now, "delivery_lease_expired")
                else:
                    db.execute(
                        """UPDATE outbox_events SET state = 'PENDING', available_at = ?,
                               lease_token = NULL, lease_until = NULL, error_code = ?
                           WHERE id = ?""",
                        (now, "delivery_lease_expired", row["id"]),
                    )
                    _event(db, row["job_id"], "outbox_retry", now, event_id=row["id"],
                           error_code="delivery_lease_expired")
            queued = db.execute(
                """SELECT id, tenant, attempt, error_code FROM outbox_events
                    WHERE state = 'PENDING' AND available_at <= ? AND attempt >= ?
                    ORDER BY available_at, id LIMIT ?""",
                (now, max_attempts, limit - len(rows)),
            ).fetchall()
            for row in queued:
                self._dead_outbox(db, row, now, row["error_code"] or "delivery_budget_exhausted")
            return len(rows) + len(queued)

    def list_dlq(self, tenant, limit=100):
        with closing(self._connect()) as db:
            return [dict(row) for row in db.execute(
                """SELECT d.event_id, d.error_code, d.attempt, d.dead_at, o.job_id
                     FROM outbox_dlq d JOIN outbox_events o ON o.id = d.event_id
                    WHERE d.tenant = ? AND d.replayed_at IS NULL ORDER BY d.id DESC LIMIT ?""",
                (tenant, limit),
            )]

    def replay_dlq(self, tenant, actor, event_id):
        with self._write() as db:
            row = db.execute(
                """SELECT id, job_id, state FROM outbox_events WHERE id = ? AND tenant = ?""",
                (event_id, tenant),
            ).fetchone()
            if row is None:
                raise StoreError(404, "outbox_event_not_found")
            if row["state"] != "DEAD":
                raise StoreError(409, "outbox_event_not_dead")
            now = self.clock()
            db.execute(
                """UPDATE outbox_dlq SET replayed_at = ?, replayed_by = ?
                    WHERE event_id = ? AND replayed_at IS NULL""",
                (now, actor, event_id),
            )
            db.execute(
                """UPDATE outbox_events SET state = 'PENDING', available_at = ?, attempt = 0,
                       error_code = NULL WHERE id = ?""",
                (now, event_id),
            )
            _event(db, row["job_id"], "outbox_replayed", now, event_id=event_id, actor=actor)
            return {"event_id": event_id, "state": "PENDING"}

    def telemetry(self):
        with closing(self._connect()) as db:
            counts = dict(db.execute(
                """SELECT type, COUNT(*) FROM events WHERE type IN
                      ('lease_expired','retry_scheduled','failed','outbox_retry') GROUP BY type"""
            ).fetchall())
            counters = {
                "lease_expired": counts.get("lease_expired", 0),
                "job_retries": counts.get("retry_scheduled", 0),
                "job_failed": counts.get("failed", 0),
                "outbox_retries": counts.get("outbox_retry", 0),
                "outbox_dead": db.execute("SELECT COUNT(*) FROM outbox_dlq").fetchone()[0],
            }
            queue = [row[0] for row in db.execute(
                """SELECT started_at - created_at FROM jobs WHERE started_at IS NOT NULL
                    ORDER BY started_at DESC LIMIT 1000"""
            )]
            outbox = [row[0] for row in db.execute(
                """SELECT delivered_at - created_at FROM outbox_events WHERE delivered_at IS NOT NULL
                    ORDER BY delivered_at DESC LIMIT 1000"""
            )]
        return dict(counters=counters, queue_seconds=queue, outbox_seconds=outbox)
