"""Exercise multi-worker jobs, concurrent approval, and signed delivery under lost acknowledgements."""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
import json
import math
import os
from pathlib import Path
import platform
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

from demo import ALICE, APPROVAL, REVIEWER, ROOT, choose_port, require


def request(url, method="GET", *, body=None, token=None, headers=None, expected=(200,)):
    headers = dict(headers or {})
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    req = Request(url, data=data, headers=headers, method=method)
    try:
        response = build_opener(ProxyHandler({})).open(req, timeout=8)
    except HTTPError as error:
        response = error
    with response:
        payload = json.load(response)
        require(response.status in expected, f"{method} {url}: HTTP {response.status} {payload}")
        return response.status, payload


def until(function, limit, description):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        result = function()
        if result:
            return result
        time.sleep(0.08)
    raise TimeoutError(f"Timed out waiting for {description}")


@contextmanager
def component(module, logfile, env, *args):
    with logfile.open("wb") as output:
        process = subprocess.Popen([sys.executable, "-m", module, *args], cwd=ROOT, env=env,
                                   stderr=subprocess.STDOUT, stdout=output, stdin=subprocess.DEVNULL)
        try:
            yield process
        except BaseException:
            sys.stderr.write(f"\n--- {logfile.name} ---\n")
            sys.stderr.write(logfile.read_text(encoding="utf-8", errors="replace")[-8000:])
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def check_ready(url, process):
    require(process.poll() is None, f"process exited while starting {url}: {process.returncode}")
    try:
        return request(url, expected=(200, 503))[0] == 200
    except (URLError, TimeoutError):
        return False


@contextmanager
def isolated_postgres(database_url):
    """Use a dedicated schema and remove only the one this run created."""
    import psycopg
    from alembic import command
    from alembic.config import Config
    from psycopg import sql
    from psycopg.conninfo import make_conninfo
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool

    schema = "recon_load_" + uuid4().hex
    with psycopg.connect(database_url, autocommit=True, connect_timeout=5) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            dsn = make_conninfo(database_url, options=f"-c search_path={schema}",
                                application_name=schema)
            engine = create_engine("postgresql+psycopg://", poolclass=NullPool,
                                   creator=lambda: psycopg.connect(dsn, connect_timeout=5))
            try:
                migration = Config(str(ROOT / "alembic.ini"))
                with engine.begin() as connection:
                    migration.attributes["connection"] = connection
                    command.upgrade(migration, "head")
            finally:
                engine.dispose()
            yield dsn
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def local_services(stack, directory, options, database_url=None):
    db = directory / "reconciliation.sqlite3"
    storage_options = () if database_url else ("--db", str(db))
    env = {key: value for key, value in os.environ.items()
           if key not in {"RECON_DATABASE_URL", "RECON_IDENTITY_FILE", "RECON_DB"}}
    if database_url:
        env["RECON_DATABASE_URL"] = database_url
    env["RECON_WEBHOOK_SECRET"] = uuid4().hex
    api_port, mock_port = choose_port(), choose_port()
    while mock_port == api_port:
        mock_port = choose_port()
    api_url, mock_url = f"http://127.0.0.1:{api_port}", f"http://127.0.0.1:{mock_port}"
    env["RECON_WEBHOOK_URL"] = mock_url + "/webhook"
    api = stack.enter_context(component("app", directory / "api.log", env,
                                        *storage_options, "--port", str(api_port)))
    mock = stack.enter_context(component("app.mock_webhook", directory / "mock.log", env, "--port", str(mock_port),
                                         "--db", str(directory / "mock.sqlite3"), "--fail-after-commit-once"))
    until(lambda: check_ready(api_url + "/health/ready", api), 20, "local API")
    until(lambda: check_ready(mock_url + "/health", mock), 20, "local Mock Webhook")
    processes = [api, mock]
    for i in range(options.workers):
        processes.append(stack.enter_context(component(
            "app.worker", directory / f"worker-{i}.log", env, *storage_options,
            "--worker-id", f"load-worker-{i}", "--concurrency", str(options.worker_concurrency),
            "--poll-interval", "0.03",
        )))
    processes.append(stack.enter_context(component("app.relay", directory / "relay.log", env, *storage_options,
                                                   "--poll-interval", "0.03", "--retry-base", "0.08")))
    return api_url, mock_url, db if not database_url else None, processes


def duration_quantiles(samples):
    sorted_ms = sorted(elapsed * 1000 for elapsed in samples)
    return {f"p{p}": round(sorted_ms[math.ceil(p * len(sorted_ms) / 100) - 1], 3) for p in (50, 95, 99)}


def persisted_rows(job_ids, sqlite_path, database_url):
    if sqlite_path is not None:
        connection = sqlite3.connect(sqlite_path)
        marker = "?"
        state_field = "state"
    else:
        import psycopg

        connection = psycopg.connect(database_url, connect_timeout=5)
        marker = "%s"
        state_field = "status"
    placeholders = ",".join(marker for _ in job_ids)
    with closing(connection) as db:
        tickets = db.execute(f"SELECT id, job_id FROM tickets WHERE job_id IN ({placeholders})", job_ids).fetchall()
        events = db.execute(f"SELECT id, job_id, {state_field} FROM outbox_events WHERE job_id IN ({placeholders})",
                            job_ids).fetchall()
    return tickets, events


def database_version(sqlite_path, database_url):
    if sqlite_path is not None:
        return sqlite3.sqlite_version
    import psycopg

    with psycopg.connect(database_url, connect_timeout=5) as db:
        return db.execute("SHOW server_version").fetchone()[0]


def worker_process_counts(worker_counts):
    processes = Counter()
    for worker_id, count in worker_counts.items():
        process_id, _, slot = worker_id.rpartition(":")
        processes[process_id if process_id and slot.isdecimal() else worker_id] += count
    return processes


def load(api_url, mock_url, sqlite_path, database_url, options, processes):
    version = database_version(sqlite_path, database_url)
    run_id = uuid4().hex
    payloads, correlation = {}, {}
    for i in range(options.jobs):
        left = ["CREATED", "VALIDATED", "APPROVED", "POSTED"] * (options.trace_repeats + i % 3)
        payloads[i] = {"left": left, "right": [left[0], *left[2:]], "review_threshold": 1}
        correlation[i] = {
            "X-Request-ID": f"load-{run_id}-{i}",
            "traceparent": f"00-{uuid4().hex}-{uuid4().hex[:16]}-01",
        }

    jobs_url = api_url.rstrip("/") + "/v1/jobs"
    receipt_url = mock_url.rstrip("/") + "/receipts"

    def submit(index):
        before = time.perf_counter()
        status, body = request(jobs_url, "POST", body=payloads[index], token=options.submitter,
                               headers={"Idempotency-Key": f"{run_id}-{index}", **correlation[index]},
                               expected=(200, 202))
        return index, status, body["id"], time.perf_counter() - before

    def review(job_id):
        _, body = request(f"{jobs_url}/{job_id}/review", "POST", body=APPROVAL, token=options.reviewer)
        require(body["status"] == "APPROVED", f"Approval did not persist for {job_id}")
        return job_id, body["ticket_id"]

    with ThreadPoolExecutor(max_workers=options.clients) as pool:
        begin = time.perf_counter()
        # Adjacent calls contend for both the same idempotency key and tenant queue admission.
        submissions = list(pool.map(submit, [i for i in range(options.jobs) for _ in range(3)]))
        submit_elapsed = time.perf_counter() - begin
        submitted = {}
        for index, status, job_id, _ in submissions:
            first = submitted.setdefault(index, job_id)
            require(first == job_id, f"Different job IDs for one key: {first} and {job_id}")
        require(len(set(submitted.values())) == options.jobs, "Distinct keys must produce distinct jobs")
        require(sum(code == 202 for _, code, _, _ in submissions) == options.jobs,
                "Expected one newly accepted response per key")
        job_ids = tuple(submitted.values())

        pending = set(job_ids)

        def await_reviews():
            for process in processes:
                require(process.poll() is None, f"a local component exited: {process.returncode}")
            wave = tuple(pending)
            all_status = pool.map(lambda job: request(f"{jobs_url}/{job}", token=options.submitter)[1]["status"], wave)
            for job, status in zip(wave, all_status):
                require(status in {"QUEUED", "RUNNING", "AWAITING_REVIEW"}, f"Unexpected {job} status {status}")
                if status == "AWAITING_REVIEW":
                    pending.remove(job)
            return not pending

        until(await_reviews, 60, "jobs in AWAITING_REVIEW")
        elapsed_to_review = time.perf_counter() - begin
        approval_started = time.perf_counter()
        decisions = list(pool.map(review, [job for job in job_ids for _ in range(2)]))
        approved = dict(decisions)
        require(len(set(approved.values())) == options.jobs and None not in approved.values(),
                "Each job must produce one distinct ticket ID")
        require(all(approved[job] == ticket for job, ticket in decisions), "Approval replay minted another ticket")

        def delivery_evidence():
            _, body = request(receipt_url)
            receipts = [item for item in body["items"] if item["job_id"] in approved]
            if len(receipts) < options.jobs:
                return None
            tickets, outbox = persisted_rows(job_ids, sqlite_path, database_url)
            if sum(state == "DELIVERED" for _, _, state in outbox) < options.jobs:
                return None
            return receipts, tickets, outbox

        receipts, tickets, outbox = until(delivery_evidence, 90, "durable deliveries after the simulated lost ACK")
        delivered_elapsed = time.perf_counter() - approval_started

        def job_history(job):
            _, history = request(f"{jobs_url}/{job}/events", token=options.reviewer)
            return history["items"]

        worker_counts: Counter[str] = Counter()
        extra_started = extra_approved = 0
        for history in pool.map(job_history, job_ids):
            transitions = Counter(event["type"] for event in history)
            require(transitions["started"] >= 1 and transitions["approved"] >= 1, "Missing audit transitions")
            extra_started += transitions["started"] - 1
            extra_approved += transitions["approved"] - 1
            for event in history:
                if event["type"] == "started":
                    worker = event.get("data", {}).get("worker_id")
                    if worker:
                        worker_counts[worker] += 1

    event_for_job = {outbox_job_id: event_id for event_id, outbox_job_id, _ in outbox}
    index_by_job = {job_id: index for index, job_id in submitted.items()}
    require(len(outbox) == options.jobs and len(event_for_job) == options.jobs, "Duplicate outbox records")
    require(len(tickets) == options.jobs and dict((job, ticket) for ticket, job in tickets) == approved,
            "Persisted tickets disagree with API results")
    require(len(receipts) == options.jobs and len({item["event_id"] for item in receipts}) == options.jobs,
            "Duplicate webhook side effects")
    for item in receipts:
        job = item["job_id"]
        require(item["ticket_id"] == approved[job] and item["event_id"] == event_for_job[job],
                f"Downstream IDs disagree with persisted result for job {job}")
        expected_correlation = correlation[index_by_job[job]]
        require(item["request_id"] == expected_correlation["X-Request-ID"], "request_id did not reach Webhook")
        require(item["traceparent"] == expected_correlation["traceparent"], "traceparent did not reach Webhook")
        require(item["attempts"] >= 2, "Mock must run with --fail-after-commit-once")
    require(extra_started == extra_approved == 0, "Contention produced extra queue starts or approvals")
    process_counts = worker_process_counts(worker_counts)
    require(len(process_counts) >= options.min_worker_processes,
            f"Observed only {len(process_counts)} worker processes, expected at least "
            f"{options.min_worker_processes}: {dict(process_counts)}")
    left_lengths = [len(payload["left"]) for payload in payloads.values()]
    right_lengths = [len(payload["right"]) for payload in payloads.values()]

    return {
        "result": "PASS",
        "environment": {"platform": platform.system(), "python": platform.python_version(),
                        "database": "sqlite" if sqlite_path is not None else "postgresql",
                        "database_version": version,
                        "execution": "external-services" if options.api_url else "native-processes"},
        "workload": {"distinct_jobs": options.jobs, "http_clients": options.clients,
                     "configured_worker_processes": options.workers,
                     "configured_slots_per_worker": options.worker_concurrency,
                     "observed_worker_processes": len(process_counts),
                     "worker_processes_observed": dict(process_counts),
                     "workers_observed": dict(worker_counts),
                     "trace_events": {"left_min": min(left_lengths), "left_max": max(left_lengths),
                                      "right_min": min(right_lengths), "right_max": max(right_lengths)}},
        "submission": {"responses": len(submissions), "responses_per_second": round(len(submissions) / submit_elapsed, 2),
                       "latency_ms": duration_quantiles([item[-1] for item in submissions])},
        "job_processing": {"seconds_from_first_submit_to_last_review_ready": round(elapsed_to_review, 3),
                           "distinct_jobs_per_second_including_admission": round(options.jobs / elapsed_to_review, 2)},
        "delivery": {"seconds_from_first_approval_to_last_delivery": round(delivered_elapsed, 3),
                     "signed_attempts_seen": sum(item["attempts"] for item in receipts),
                     "outbox_records": len(outbox), "unique_downstream_receipts": len(receipts),
                     "trace_correlated_receipts": len(receipts)},
        "correctness": {"extra_start_events": extra_started, "extra_approval_events": extra_approved,
                        "extra_tickets": len(tickets) - options.jobs, "unique_tickets": len(tickets)},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=32, choices=range(1, 101), metavar="[1,100]")
    parser.add_argument("--clients", type=int, default=12, choices=range(1, 65), metavar="[1,64]")
    parser.add_argument("--workers", type=int, choices=range(1, 9), metavar="[1,8]",
                        help="Worker processes to start, or declared external process count")
    parser.add_argument("--worker-concurrency", type=int, choices=range(1, 9), metavar="[1,8]",
                        help="Slots per process to start, or declared external slots")
    parser.add_argument("--min-worker-processes", type=int, choices=range(1, 9), metavar="[1,8]",
                        help="Fail unless at least this many processes have persisted start events")
    parser.add_argument("--trace-repeats", type=int, choices=range(1, 301), metavar="[1,300]",
                        help="Base repetitions of the four process events (default: SQLite 8, PostgreSQL 96)")
    parser.add_argument("--api-url", help="Base URL of an isolated external stack")
    parser.add_argument("--mock-url", help="Base URL of its fault-injecting Mock Webhook")
    parser.add_argument("--database-url", default=os.getenv("RECON_LOAD_POSTGRES_URL"),
                        help="PostgreSQL DSN. With no service URLs, run in a new temporary schema")
    parser.add_argument("--submitter", default=ALICE)
    parser.add_argument("--reviewer", default=REVIEWER)
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    if (options.api_url or options.mock_url) and not all((options.api_url, options.mock_url,
                                                          options.database_url)):
        parser.error("external mode requires --api-url, --mock-url and a PostgreSQL DSN")
    if not options.api_url:
        options.workers = options.workers or 2
        options.worker_concurrency = options.worker_concurrency or 2
    if options.min_worker_processes is None:
        options.min_worker_processes = 2 if options.database_url and options.workers != 1 else 1
    if options.jobs < options.min_worker_processes:
        parser.error("--jobs must cover the minimum number of observed Worker processes")
    if options.workers is not None and options.min_worker_processes > options.workers:
        parser.error("--min-worker-processes cannot exceed --workers")
    options.trace_repeats = options.trace_repeats or (96 if options.database_url else 8)
    if options.api_url:
        report = load(options.api_url, options.mock_url, None, options.database_url, options, [])
    else:
        with tempfile.TemporaryDirectory(prefix="reconciliation-load-") as temp, ExitStack() as stack:
            database_url = None
            if options.database_url:
                database_url = stack.enter_context(isolated_postgres(options.database_url))
            api_url, mock_url, db, processes = local_services(stack, Path(temp), options, database_url)
            report = load(api_url, mock_url, db, database_url, options, processes)
    content = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if options.output is not None:
        options.output.write_text(content, encoding="utf-8")
    print(content, end="")


if __name__ == "__main__":
    main()
