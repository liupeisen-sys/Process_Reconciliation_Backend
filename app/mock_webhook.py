"""Local webhook receiver with signed requests and durable idempotency receipts."""

from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import time

from .relay import EVENT_ID_PATTERN, signature


MAX_BODY_BYTES = 64 * 1024
MAX_TIMESTAMP_SKEW = 300


class Receipts:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA journal_mode = WAL")
            db.execute("""
                CREATE TABLE IF NOT EXISTS webhook_receipts (
                    event_id TEXT PRIMARY KEY,
                    body_sha256 TEXT NOT NULL,
                    ticket_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    request_id TEXT,
                    traceparent TEXT,
                    attempts INTEGER NOT NULL DEFAULT 1
                )
            """)

    def receive(self, event_id: str, body: bytes, payload: dict,
                request_id: str | None, traceparent: str | None) -> str:
        body_sha256 = hashlib.sha256(body).hexdigest()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            prior = db.execute("SELECT body_sha256 FROM webhook_receipts WHERE event_id = ?",
                               (event_id,)).fetchone()
            if prior is None:
                db.execute("""
                    INSERT INTO webhook_receipts
                        (event_id, body_sha256, ticket_id, job_id, request_id, traceparent)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (event_id, body_sha256, payload["ticket_id"], payload["job_id"], request_id, traceparent))
                return "new"
            if prior[0] != body_sha256:
                return "conflict"
            db.execute("UPDATE webhook_receipts SET attempts = attempts + 1 WHERE event_id = ?", (event_id,))
            return "duplicate"

    def read(self, *, limit: int = 20_000) -> list[dict]:
        with closing(sqlite3.connect(self.path)) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute("""
                SELECT event_id, ticket_id, job_id, request_id, traceparent, attempts
                FROM webhook_receipts ORDER BY event_id LIMIT ?
            """, (limit,))]


def receiver(address: tuple[str, int], path: Path, secret: bytes,
             fail_after_commit_once: bool = False) -> ThreadingHTTPServer:
    receipts = Receipts(path)

    class Handler(BaseHTTPRequestHandler):
        def respond(self, status: int, result: dict) -> None:
            body = json.dumps(result, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/health":
                self.respond(200, {"status": "ready"})
            elif self.path == "/receipts":
                self.respond(200, {"items": receipts.read()})
            else:
                self.respond(404, {"error": "not_found"})

        def do_POST(self) -> None:
            if self.path != "/webhook":
                self.respond(404, {"error": "not_found"})
                return
            raw_timestamp = self.headers.get("X-Webhook-Timestamp", "")
            raw_length = self.headers.get("Content-Length", "")
            event_id = self.headers.get("Idempotency-Key", "")
            if not (raw_timestamp.isascii() and raw_timestamp.isdecimal() and len(raw_timestamp) <= 12
                    and EVENT_ID_PATTERN.fullmatch(event_id)):
                self.respond(401, {"error": "invalid_signature"})
                return
            timestamp = int(raw_timestamp)
            if abs(int(time.time()) - timestamp) > MAX_TIMESTAMP_SKEW:
                self.respond(401, {"error": "invalid_signature"})
                return
            if not raw_length.isascii() or not raw_length.isdecimal() or len(raw_length) > 5:
                self.respond(400, {"error": "invalid_content_length"})
                return
            length = int(raw_length)
            if not 1 <= length <= MAX_BODY_BYTES:
                self.respond(413, {"error": "payload_too_large"})
                return
            self.connection.settimeout(5.0)
            try:
                body = self.rfile.read(length)
            except TimeoutError:
                self.respond(408, {"error": "body_timeout"})
                return
            received_signature = self.headers.get("X-Webhook-Signature", "")
            if len(body) != length or not hmac.compare_digest(
                received_signature.encode("utf-8"), signature(secret, timestamp, event_id, body).encode("ascii")
            ):
                self.respond(401, {"error": "invalid_signature"})
                return
            try:
                payload = json.loads(body)
            except (ValueError, UnicodeDecodeError, RecursionError):
                self.respond(422, {"error": "invalid_body"})
                return
            if (not isinstance(payload, dict) or payload.get("event_type") != "ticket.created"
                    or any(not isinstance(payload.get(key), str) or not payload[key]
                           for key in ("job_id", "ticket_id", "tenant"))):
                self.respond(422, {"error": "invalid_body"})
                return
            try:
                result = receipts.receive(event_id, body, payload, self.headers.get("X-Request-ID"),
                                          self.headers.get("traceparent"))
            except sqlite3.OperationalError:
                self.respond(503, {"error": "temporary_receipt_unavailable"})
                return
            if result == "conflict":
                self.respond(409, {"error": "idempotency_conflict"})
            elif result == "new" and fail_after_commit_once:
                self.respond(503, {"error": "simulated_acknowledgement_loss"})
            else:
                self.respond(200, {"status": result})

        def log_message(self, *_args) -> None:
            pass

    return ThreadingHTTPServer(address, Handler)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8770)
    parser.add_argument("--db", type=Path, default=Path("data/webhook-receipts.sqlite3"))
    parser.add_argument("--fail-after-commit-once", action="store_true")
    args = parser.parse_args()
    secret = os.getenv("RECON_WEBHOOK_SECRET", "").encode("utf-8")
    if len(secret) < 16:
        parser.error("RECON_WEBHOOK_SECRET must be at least 16 bytes")
    with receiver((args.host, args.port), args.db, secret, args.fail_after_commit_once) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
