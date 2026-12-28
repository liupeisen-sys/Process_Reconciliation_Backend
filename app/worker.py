"""Claim and fence durable jobs, with one warm isolated solver per worker slot."""

import argparse
import logging
import math
import multiprocessing
import os
import random
import signal
import sqlite3
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from uuid import uuid4

from .alignment import InvalidPayload, align_payload
from .store import DEFAULT_DB_PATH, is_database_busy

LOG = logging.getLogger(__name__)


class LeaseLost(Exception):
    """Discard a result whose lease was lost."""


class WorkerStopping(Exception):
    """The grace period has elapsed and the lease should be released."""


class SolveFailure(Exception):
    def __init__(self, code: str, retryable: bool):
        super().__init__(code)
        self.code = code
        self.retryable = retryable


def _limit_process(memory_mib, cpu_seconds):
    if sys.platform != "linux":
        return None
    import resource

    def cap(kind, requested):
        hard = resource.getrlimit(kind)[1]
        value = min(hard, requested) if hard != resource.RLIM_INFINITY else requested
        resource.setrlimit(kind, (value, value))
        return value

    cap(resource.RLIMIT_AS, memory_mib * 1024 * 1024)
    hard = resource.getrlimit(resource.RLIMIT_CPU)[1]
    cpu_seconds = min(cpu_seconds, hard) if hard != resource.RLIM_INFINITY else cpu_seconds
    # Allow SIGXCPU first. The kernel enforces a hard stop one second later.
    resource.setrlimit(resource.RLIMIT_CPU, (max(1, cpu_seconds - 1), cpu_seconds))
    return cpu_seconds


def _cpu_near_limit(cpu_seconds):
    if cpu_seconds is None:
        return False
    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime >= max(0.5, 0.7 * (cpu_seconds - 1))


def _child_log(metadata):
    LOG.info(
        "solving job_id=%s request_id=%s traceparent=%s solver_pid=%s",
        metadata["job_id"], metadata.get("request_id"), metadata.get("traceparent"), os.getpid(),
    )


def _solver_child(pipe, memory_mib, cpu_seconds):
    # Multiprocessing's spawn starts a clean interpreter. Configure limits and
    # signals in the child, with no preexec hook in the multithreaded parent.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        try:
            cpu_limit = _limit_process(memory_mib, cpu_seconds)
        except (OSError, ValueError):
            pipe.send(("ALIGNMENT_LIMITS_FAILED", False, True))
            return
        pipe.send(("ready", None, False))
        while True:
            try:
                payload, metadata = pipe.recv()
            except EOFError:
                return
            try:
                _child_log(metadata)
                result = align_payload(payload)
            except InvalidPayload:
                pipe.send(("INVALID_ALIGNMENT_PAYLOAD", False, True))
                return
            except MemoryError:
                pipe.send(("ALIGNMENT_MEMORY_LIMIT", False, True))
                return
            except Exception:
                LOG.exception("invalid solver outcome job_id=%s", metadata["job_id"])
                pipe.send(("ALIGNMENT_PROCESS_FAILED", True, True))
                return

            retire = _cpu_near_limit(cpu_limit)
            pipe.send(("ok", result, retire))
            if retire:
                return
    except (BrokenPipeError, ConnectionResetError):
        return
    finally:
        pipe.close()


class WarmSolver:
    """A private pipe and child for a slot, recycled on a count or resource limit."""

    def __init__(self, *, memory_mib=384, cpu_seconds=120, recycle_tasks=200):
        self.memory_mib = memory_mib
        self.cpu_seconds = cpu_seconds
        self.recycle_tasks = recycle_tasks
        self.context = multiprocessing.get_context("spawn")
        self.process = None
        self.pipe = None
        self.completed = 0

    def close(self):
        if self.pipe is not None:
            self.pipe.close()
            self.pipe = None
        if self.process is not None:
            self.process.join(0.05)
            if self.process.is_alive():
                self.process.terminate()
                self.process.join(0.1)
            if self.process.is_alive():
                self.process.kill()
                self.process.join()
            self.process.close()
            self.process = None
        self.completed = 0

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _start(self):
        self.close()
        parent, child = self.context.Pipe()
        process = self.context.Process(
            target=_solver_child, args=(child, self.memory_mib, self.cpu_seconds), daemon=True,
        )
        try:
            process.start()
        except BaseException:
            parent.close()
            raise
        finally:
            child.close()
        self.pipe, self.process = parent, process

    def solve(self, payload, *, timeout, lease_seconds, renew, stopping, metadata):
        deadline = time.monotonic() + timeout
        interval = lease_seconds / 3
        renewal_at = time.monotonic() + interval

        def receive():
            nonlocal renewal_at
            while True:
                if stopping():
                    raise WorkerStopping
                now = time.monotonic()
                if now >= deadline:
                    raise SolveFailure("ALIGNMENT_TIMEOUT", retryable=True)
                if now >= renewal_at:
                    if not renew():
                        raise LeaseLost
                    renewal_at = time.monotonic() + interval
                wait_seconds = max(0.0, min(0.05, deadline - now, renewal_at - now))
                if self.pipe.poll(wait_seconds):
                    return self.pipe.recv()

        succeeded = False
        try:
            if self.process is None or not self.process.is_alive():
                self._start()
                status, retryable, _ = receive()
                if status != "ready":
                    raise SolveFailure(status, retryable)
            self.pipe.send((payload, metadata))
            status, result, retire = receive()
            if stopping():
                raise WorkerStopping
            if status != "ok":
                raise SolveFailure(status, result)
            if not isinstance(result, dict) or type(result.get("cost")) is not int:
                raise SolveFailure("ALIGNMENT_INVALID_RESULT", retryable=False)
            self.completed += 1
            if retire or self.completed >= self.recycle_tasks:
                self.close()
            succeeded = True
            return result
        except (EOFError, ConnectionError) as exc:
            if self.process is not None:
                self.process.join(0.05)
            if self.process is not None and self.process.exitcode == -getattr(signal, "SIGXCPU", 24):
                raise SolveFailure("ALIGNMENT_CPU_LIMIT", retryable=False) from exc
            raise SolveFailure("ALIGNMENT_PROCESS_FAILED", retryable=True) from exc
        except OSError as exc:
            raise SolveFailure("ALIGNMENT_START_FAILED", retryable=True) from exc
        finally:
            if not succeeded:
                self.close()


def backoff(attempt, base=1.0, cap=30.0, random_draw=random.random):
    upper = min(cap, base * (2 ** min(max(0, attempt - 1), 20)))
    return upper + random_draw() * min(upper * 0.25, cap - upper)


def work_once(
    store, worker_id, *, lease_seconds=15.0, timeout=20.0, max_attempts=3,
    retry_delay=1.0, stopping=lambda: False, accepting=lambda: True, solver=None,
):
    """Claim a job and allow just its active attempt to commit or release it."""
    if solver is None:
        with WarmSolver() as child:
            return work_once(
                store, worker_id, lease_seconds=lease_seconds, timeout=timeout,
                max_attempts=max_attempts, retry_delay=retry_delay, stopping=stopping,
                accepting=accepting, solver=child,
            )
    if stopping() or not accepting():
        return False
    lease = store.claim(worker_id, lease_seconds, max_attempts)
    if lease is None:
        return False
    job_id, token, payload = lease["id"], lease["lease_token"], lease["payload"]
    attempt = lease["attempt"]
    metadata = {"job_id": job_id}
    for key in ("request_id", "traceparent"):
        metadata[key] = lease.get(key)
    LOG.info(
        "claimed job_id=%s request_id=%s traceparent=%s worker_id=%s attempt=%s",
        job_id, metadata["request_id"], metadata["traceparent"], worker_id, attempt,
    )
    try:
        if not accepting():
            raise WorkerStopping
        threshold = payload.get("review_threshold") if isinstance(payload, dict) else None
        if type(threshold) is not int or threshold < 1:
            raise SolveFailure("INVALID_ALIGNMENT_PAYLOAD", retryable=False)
        result = solver.solve(
            payload, timeout=timeout, lease_seconds=lease_seconds,
            renew=lambda: store.renew(job_id, token, lease_seconds),
            stopping=stopping, metadata=metadata,
        )
        accepted = store.finish(job_id, token, result, result["cost"] >= threshold)
        LOG.info("solver outcome job_id=%s attempt=%s accepted=%s", job_id, attempt, accepted)
    except WorkerStopping:
        released = store.release(job_id, token)
        LOG.info("drained job_id=%s lease_released=%s", job_id, released)
    except LeaseLost:
        LOG.info("discarded stale claim job_id=%s", job_id)
    except SolveFailure as failure:
        store.fail(job_id, token, failure.code, failure.retryable, max_attempts, backoff(attempt, retry_delay))
        LOG.warning(
            "failed job_id=%s attempt=%s code=%s retryable=%s",
            job_id, attempt, failure.code, failure.retryable,
        )
    return True


def positive_float(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("expected a finite positive number")
    return number


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def _temporary_storage_error(exc):
    if isinstance(exc, sqlite3.OperationalError):
        return is_database_busy(exc)
    code = getattr(exc, "sqlstate", None)
    if code:
        return code.startswith("08") or code in {"40001", "40P01", "55P03", "57P01"}
    module = exc.__class__.__module__.split(".")[0]
    return (module == "psycopg_pool" and type(exc).__name__ == "PoolTimeout"
            or module == "psycopg" and type(exc).__name__ == "OperationalError")


def main(argv: list[str] | None = None) -> int:
    from .storage import open_store

    parser = argparse.ArgumentParser(description="Run the reconciliation job worker")
    parser.add_argument("--db", type=Path, default=Path(os.getenv("RECON_DB", str(DEFAULT_DB_PATH))))
    parser.add_argument("--database-url", default=os.getenv("RECON_DATABASE_URL"))
    parser.add_argument("--worker-id", default=f"worker-{uuid4().hex[:12]}")
    parser.add_argument("--lease-seconds", type=positive_float, default=15.0)
    parser.add_argument("--timeout", type=positive_float, default=20.0)
    parser.add_argument("--max-attempts", type=int, choices=range(1, 4), default=3)
    parser.add_argument("--retry-base", type=positive_float, default=1.0)
    parser.add_argument("--poll-interval", type=positive_float, default=0.25)
    parser.add_argument("--sweep-interval", type=positive_float, default=1.0)
    parser.add_argument("--concurrency", type=int, choices=range(1, 33), default=1, metavar="1..32")
    parser.add_argument("--memory-mib", type=positive_int, default=384)
    parser.add_argument("--cpu-seconds", type=positive_int, default=120)
    parser.add_argument("--recycle-tasks", type=positive_int, default=200)
    parser.add_argument("--grace", type=positive_float, default=3.0)
    parser.add_argument("--once", action="store_true", help="Try one job and exit")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stopped = threading.Event()
    drain_until = math.inf

    def stop(*_):
        nonlocal drain_until
        # Assignment is idempotent across repeated signals, and occurs before
        # notifying slots that no new work should be claimed.
        drain_until = min(drain_until, time.monotonic() + args.grace)
        stopped.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, stop)
    store = open_store(args.db, database_url=args.database_url)
    store.initialize()

    def deadline_elapsed():
        return time.monotonic() >= drain_until

    def sweep():
        try:
            store.sweep(limit=100, max_attempts=args.max_attempts, retry_delay=args.retry_base)
        except Exception as exc:
            if not _temporary_storage_error(exc):
                raise
            LOG.warning("temporary storage error scanning expired leases")

    def slot(index, once=False):
        worker_id = f"{args.worker_id}:{index}"
        with WarmSolver(
            memory_mib=args.memory_mib, cpu_seconds=args.cpu_seconds, recycle_tasks=args.recycle_tasks,
        ) as child:
            while not stopped.is_set():
                try:
                    claimed = work_once(
                        store, worker_id, solver=child, lease_seconds=args.lease_seconds,
                        timeout=args.timeout, max_attempts=args.max_attempts,
                        retry_delay=args.retry_base, stopping=deadline_elapsed,
                        accepting=lambda: not stopped.is_set(),
                    )
                except Exception as exc:
                    if not _temporary_storage_error(exc):
                        raise
                    LOG.warning("temporary storage error worker_id=%s", worker_id)
                    if once:
                        return 1
                    claimed = False
                if once:
                    return 0
                if not claimed:
                    stopped.wait(args.poll_interval)
        return 0

    try:
        if args.once:
            sweep()
            return slot(1, once=True)
        with ThreadPoolExecutor(max_workers=args.concurrency, thread_name_prefix="solver-slot") as pool:
            slots = [pool.submit(slot, i + 1) for i in range(args.concurrency)]
            try:
                while not stopped.is_set():
                    sweep()
                    done, _ = wait(slots, timeout=args.sweep_interval, return_when=FIRST_COMPLETED)
                    for future in done:
                        future.result()
            finally:
                stop()
            for future in slots:
                future.result()
    finally:
        close = getattr(store, "close", None)
        if close is not None:
            close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
