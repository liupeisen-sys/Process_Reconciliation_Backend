"""Claim transactional outbox records and deliver signed webhook requests."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import hmac
import json
import logging
import math
import os
import random
import re
import signal
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


LOG = logging.getLogger(__name__)
EVENT_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,128}")


def signature(secret: bytes, timestamp: int, event_id: str, body: bytes) -> str:
    message = f"{timestamp}.{event_id}.".encode("ascii") + body
    return "sha256=" + hmac.new(secret, message, hashlib.sha256).hexdigest()


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class Delivery:
    success: bool
    error_code: str | None = None
    permanent: bool = False


def send_webhook(record: dict, *, url: str, secret: bytes, timeout: float) -> Delivery:
    body = json.dumps(record["payload"], sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")
    timestamp = int(time.time())
    event_id = record["event_id"]
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": event_id,
        "X-Webhook-Timestamp": str(timestamp),
        "X-Webhook-Signature": signature(secret, timestamp, event_id, body),
    }
    if record.get("request_id"):
        headers["X-Request-ID"] = record["request_id"]
    if record.get("traceparent"):
        headers["traceparent"] = record["traceparent"]
    opener = build_opener(ProxyHandler({}), NoRedirect())
    request = Request(url, data=body, headers=headers, method="POST")
    try:
        with opener.open(request, timeout=timeout) as response:
            status = response.status
    except HTTPError as exc:
        status = exc.code
        exc.close()
    except (TimeoutError, URLError, OSError):
        return Delivery(False, "WEBHOOK_TRANSPORT_ERROR")
    if 200 <= status < 300:
        return Delivery(True)
    retryable = status in {408, 425, 429} or 500 <= status <= 599
    return Delivery(False, f"WEBHOOK_HTTP_{status}", permanent=not retryable)


def retry_delay(attempt: int, *, base: float, cap: float) -> float:
    exponential = base * (2 ** max(0, attempt - 1))
    ceiling = min(cap, exponential * 1.5)
    floor = min(exponential, ceiling / 1.5)
    return random.uniform(floor, ceiling)


def relay_once(store, *, url: str, secret: bytes, timeout: float, lease_seconds: float,
               max_attempts: int, retry_base: float = 1.0, retry_cap: float = 60.0) -> bool:
    record = store.claim_outbox(lease_seconds, max_attempts)
    if record is None:
        return False
    result = send_webhook(record, url=url, secret=secret, timeout=timeout)
    delay = retry_delay(record["attempt"], base=retry_base, cap=retry_cap)
    applied = store.settle_outbox(
        record["event_id"], record["lease_token"], delivered=result.success,
        error_code=result.error_code, retry_delay=delay, max_attempts=max_attempts,
        permanent=result.permanent,
    )
    LOG.log(logging.INFO if result.success else logging.WARNING,
            "event_id=%s request_id=%s traceparent=%s attempt=%s delivered=%s recorded=%s error=%s",
            record["event_id"], record.get("request_id"), record.get("traceparent"),
            record["attempt"], result.success, applied, result.error_code)
    return True


def positive(value: str) -> float:
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("expected a finite positive number")
    return number


def main() -> None:
    from .storage import open_store
    from .store import is_database_busy
    import sqlite3

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=os.getenv("RECON_DB"))
    parser.add_argument("--database-url", default=os.getenv("RECON_DATABASE_URL"))
    parser.add_argument("--url", default=os.getenv("RECON_WEBHOOK_URL"))
    parser.add_argument("--timeout", type=positive, default=3.0)
    parser.add_argument("--lease-seconds", type=positive, default=20.0)
    parser.add_argument("--poll-interval", type=positive, default=0.25)
    parser.add_argument("--max-attempts", type=int, choices=range(1, 11), default=5)
    parser.add_argument("--retry-base", type=positive, default=1.0)
    parser.add_argument("--retry-cap", type=positive, default=60.0)
    args = parser.parse_args()
    try:
        location = urlsplit(args.url or "")
        # Reading the port checks syntax inside urllib's configured HTTP origin.
        _ = location.port
    except ValueError:
        parser.error("invalid RECON_WEBHOOK_URL")
    if location.scheme not in {"https", "http"} or not location.hostname or location.username is not None or location.fragment:
        parser.error("RECON_WEBHOOK_URL must be an http(s) endpoint without credentials or fragment")
    secret = os.getenv("RECON_WEBHOOK_SECRET", "").encode("utf-8")
    if len(secret) < 16:
        parser.error("RECON_WEBHOOK_SECRET must be at least 16 bytes; use a random value for deployment")
    if args.timeout >= args.lease_seconds:
        parser.error("webhook timeout must be shorter than the delivery lease")

    storage_errors = (sqlite3.OperationalError,)
    if args.database_url:
        from psycopg import OperationalError
        from psycopg_pool import PoolTimeout

        storage_errors = (OperationalError, PoolTimeout)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stopped = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stopped.set())
    store = open_store(args.db, database_url=args.database_url)
    store.initialize()
    next_sweep = 0.0
    try:
        while not stopped.is_set():
            try:
                if time.monotonic() >= next_sweep:
                    store.sweep_outbox(args.max_attempts)
                    next_sweep = time.monotonic() + 1.0
                found = relay_once(store, url=args.url, secret=secret, timeout=args.timeout,
                                   lease_seconds=args.lease_seconds, max_attempts=args.max_attempts,
                                   retry_base=args.retry_base, retry_cap=args.retry_cap)
            except storage_errors as exc:
                if isinstance(exc, sqlite3.OperationalError) and not is_database_busy(exc):
                    raise
                LOG.warning("temporary storage failure; unrecorded deliveries remain recoverable")
                found = False
            if not found:
                stopped.wait(args.poll_interval)
    finally:
        close = getattr(store, "close", None)
        if close is not None:
            close()


if __name__ == "__main__":
    main()
