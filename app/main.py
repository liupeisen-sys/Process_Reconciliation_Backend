import json
import os
import logging
import re
import sqlite3
import time
from asyncio import Event, get_running_loop, wait_for
from threading import Event as ThreadEvent, Thread
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from secrets import compare_digest
from typing import Annotated, Literal, TypeVar
from uuid import UUID, uuid4
from secrets import token_hex

from fastapi import Depends, FastAPI, Header, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import ClientDisconnect

from .alignment import MAX_BASIC_CELLS, MAX_CELLS, MAX_EVENTS
from .knowledge import get_rule, search
from .observability import HttpMetrics, store_metrics
from .policies import DEFAULT_POLICY, PolicyError, get_policy_snapshot, validate_traces
from .review_brief import build_brief
from .storage import open_store
from .store import DEFAULT_DB_PATH, StoreError, is_database_busy


logger = logging.getLogger("uvicorn.error")
bearer = HTTPBearer(auto_error=False)
MAX_JSON_BYTES = 224 * 1024
MAX_CURSOR = 2**63 - 1
TERMINAL = {"COMPLETED", "APPROVED", "REJECTED", "FAILED", "CANCELLED"}
KEY_RE = re.compile(r"[A-Za-z0-9_.:-]{1,96}\Z")
REQUEST_ID_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}\Z")
TRACE_RE = re.compile(r"00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}\Z")
JobStatus = Literal["QUEUED", "RUNNING", "COMPLETED", "AWAITING_REVIEW",
                    "APPROVED", "REJECTED", "FAILED", "CANCELLED"]
EventType = Annotated[str, Field(min_length=1, max_length=40)]
Role = Literal["submitter", "reviewer", "ops"]
Model = TypeVar("Model", bound=BaseModel)


class JobBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    left: list[EventType] = Field(max_length=MAX_EVENTS)
    right: list[EventType] = Field(max_length=MAX_EVENTS)
    engine: Literal["auto", "basic", "efficient"] = "auto"
    review_threshold: int = Field(default=30, ge=1, le=60_000_001)
    policy_version: str = Field(default=DEFAULT_POLICY, min_length=1, max_length=64)


class ReviewBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    decision: Literal["approve", "reject"]
    reason: str = Field(max_length=500)

    @field_validator("reason")
    @classmethod
    def clean_reason(cls, raw: str) -> str:
        value = raw.strip()
        if not value:
            raise ValueError("a nonempty reason is required")
        return value


class Identity(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    tenant: str = Field(pattern=r"^[A-Za-z0-9_-]{1,48}$")
    actor: str = Field(pattern=r"^[A-Za-z0-9_-]{1,48}$")
    role: Role
    token: str = Field(min_length=24, max_length=256, pattern=r"^[A-Za-z0-9_.~-]+$")


@dataclass(frozen=True)
class Principal:
    tenant: str
    actor: str
    role: Role

    @property
    def reviewer(self) -> bool:
        return self.role == "reviewer"


LOCAL_IDENTITIES = (
    ("demo-alice", Principal("tenant-a", "alice", "submitter")),
    ("demo-carol", Principal("tenant-a", "carol", "submitter")),
    ("demo-reviewer", Principal("tenant-a", "riley", "reviewer")),
    ("demo-bob", Principal("tenant-b", "bob", "submitter")),
    ("demo-bob-reviewer", Principal("tenant-b", "rowan", "reviewer")),
    ("demo-ops", Principal("internal", "ops", "ops")),
)


class ApiError(Exception):
    def __init__(self, status: int, code: str, details: list[dict] | None = None):
        super().__init__(code)
        self.status = status
        self.code = code
        self.details = details


def load_identities(path: Path | None) -> tuple[tuple[str, Principal], ...]:
    if path is None:
        return LOCAL_IDENTITIES
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list) or not 1 <= len(raw) <= 200:
        raise ValueError("identity file must contain at least 1 and at most 200 records")
    records = [Identity.model_validate(item) for item in raw]
    if len({record.token for record in records}) != len(records):
        raise ValueError("identity tokens must be unique")
    if len({(record.tenant, record.actor) for record in records}) != len(records):
        raise ValueError("actor names within each tenant must be unique")
    return tuple(
        (record.token, Principal(record.tenant, record.actor, record.role))
        for record in records
    )


def body_schema(model: type[BaseModel]) -> dict:
    return {
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": model.model_json_schema()}},
        }
    }


def validation_details(exc: ValidationError | RequestValidationError) -> list[dict]:
    return [
        {"field": ".".join(str(part) for part in item.get("loc", ())),
         "code": item["type"]}
        for item in exc.errors()
    ]


async def parse_body(request: Request, model: type[Model]) -> Model:
    content_type = request.headers.get("content-type", "").split(";", 1)[0]
    if content_type.strip().lower() != "application/json":
        raise ApiError(415, "json_required")
    length = request.headers.get("content-length")
    if length is not None:
        if not length.isascii() or not length.isdecimal() or len(length) > 16:
            raise ApiError(400, "invalid_content_length")
        if int(length) > MAX_JSON_BYTES:
            raise ApiError(413, "body_too_large")
    data = bytearray()
    try:
        async for chunk in request.stream():
            if len(data) + len(chunk) > MAX_JSON_BYTES:
                raise ApiError(413, "body_too_large")
            data.extend(chunk)
    except ClientDisconnect as exc:
        raise ApiError(400, "body_incomplete") from exc
    try:
        return model.model_validate_json(data)
    except ValidationError as exc:
        details = validation_details(exc)
        bad_json = any(item["code"] == "json_invalid" for item in details)
        raise ApiError(400 if bad_json else 422, "invalid_json" if bad_json else "invalid_input", details) from exc


def check_job_size(body: JobBody) -> None:
    cells = len(body.left) * len(body.right)
    limit = MAX_BASIC_CELLS if body.engine == "basic" else MAX_CELLS
    if cells > limit:
        raise ApiError(422, "alignment_budget_exceeded", [{"field": "left/right", "max_cells": limit}])


def _traceparent(proposed):
    if TRACE_RE.fullmatch(proposed) and proposed[3:35] != "0" * 32 and proposed[36:52] != "0" * 16:
        return proposed
    return f"00-{uuid4().hex}-{token_hex(8)}-01"


def _before(cursor):
    try:
        timestamp, key = cursor.split("/", 1)
        value = float(timestamp)
        if not 0 <= value <= 253_402_300_799 or str(UUID(key)) != key:
            raise ValueError("invalid cursor")
        return value, key
    except (ValueError, OverflowError) as exc:
        raise ApiError(400, "invalid_job_cursor") from exc


def create_app(
    db_path: str | Path = DEFAULT_DB_PATH,
    identity_file: str | Path | None = None,
    database_url: str | None = None,
) -> FastAPI:
    identities = load_identities(Path(identity_file) if identity_file else None)
    store = open_store(db_path, database_url=database_url)
    listen = getattr(store, "listen", None)
    watchers: dict[str, set[Event]] = {}
    http_metrics = HttpMetrics()
    brief_enabled = os.getenv("RECON_REVIEW_BRIEF") == "1"

    def wake(job_id):
        for waiter in watchers.get(str(job_id), ()):
            waiter.set()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await run_in_threadpool(store.initialize)
        stopped = ThreadEvent()
        listener = None
        if listen is not None:
            loop = get_running_loop()
            listener = Thread(target=listen, args=(stopped, lambda key: loop.call_soon_threadsafe(wake, key)),
                              name="reconciliation-notify", daemon=True)
            listener.start()
        try:
            yield
        finally:
            stopped.set()
            if listener is not None:
                await run_in_threadpool(listener.join, 4)
            await run_in_threadpool(store.close)

    app = FastAPI(
        title="流程记录差异核验平台",
        version="2.0.0",
        lifespan=lifespan,
        description="受理核验任务、查询变更、复核差异、追踪事件，并按版本查阅判定规则。",
    )

    def identity(
        credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
    ) -> Principal:
        if credentials is None:
            raise ApiError(401, "missing_credentials")
        presented = credentials.credentials.encode("utf-8")
        for token, principal in identities:
            if compare_digest(presented, token.encode("utf-8")):
                return principal
        raise ApiError(401, "invalid_credentials")

    def business_user(p: Annotated[Principal, Depends(identity)]) -> Principal:
        if p.role == "ops":
            raise ApiError(403, "business_access_required")
        return p

    def only_reviewer(p: Annotated[Principal, Depends(identity)]) -> Principal:
        if not p.reviewer:
            raise ApiError(403, "reviewer_required")
        return p

    def ops_user(p: Annotated[Principal, Depends(identity)]) -> Principal:
        if p.role != "ops":
            raise ApiError(403, "ops_access_required")
        return p

    def public_error(request: Request, status: int, code: str, details=None) -> JSONResponse:
        headers = {}
        if status == 401:
            headers["WWW-Authenticate"] = "Bearer"
        if status in {429, 503}:
            headers["Retry-After"] = "1"
        data = {"error": {"code": code}, "request_id": request.state.request_id}
        if details:
            data["error"]["details"] = details
        return JSONResponse(data, status_code=status, headers=headers)

    @app.middleware("http")
    async def request_log(request: Request, call_next):
        proposed = request.headers.get("x-request-id", "")
        request_id = proposed if REQUEST_ID_RE.fullmatch(proposed) else uuid4().hex
        request.state.request_id = request_id
        request.state.traceparent = _traceparent(request.headers.get("traceparent", ""))
        start = time.perf_counter()
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        response.headers["traceparent"] = request.state.traceparent
        route = request.scope.get("route")
        route_name = route.path if route is not None else "<unmatched>"
        elapsed = time.perf_counter() - start
        http_metrics.observe(request.method, route_name, response.status_code, elapsed)
        logger.info("%s", json.dumps({
            "request_id": request_id,
            "traceparent": request.state.traceparent,
            "method": request.method,
            "route": route_name,
            "status": response.status_code,
            "response_headers_ms": round(elapsed * 1000, 2),
        }))
        return response

    @app.exception_handler(ApiError)
    async def api_error(request: Request, exc: ApiError):
        return public_error(request, exc.status, exc.code, exc.details)

    @app.exception_handler(StoreError)
    async def store_error(request: Request, exc: StoreError):
        return public_error(request, exc.status, exc.code)

    @app.exception_handler(RequestValidationError)
    async def bad_query(request: Request, exc: RequestValidationError):
        return public_error(request, 422, "invalid_input", validation_details(exc))

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException):
        code = {404: "route_not_found", 405: "method_not_allowed"}.get(exc.status_code, "http_error")
        res = public_error(request, exc.status_code, code)
        for header, value in (exc.headers or {}).items():
            res.headers[header] = value
        return res

    @app.exception_handler(sqlite3.OperationalError)
    async def db_error(request: Request, exc: sqlite3.OperationalError):
        sqlite_code = getattr(exc, "sqlite_errorcode", None)
        if is_database_busy(exc):
            return public_error(request, 503, "storage_busy")
        logger.error("storage failure request_id=%s code=%s", request.state.request_id, sqlite_code)
        return public_error(request, 500, "storage_error")

    if listen is not None:
        from psycopg import OperationalError
        from psycopg_pool import PoolTimeout

        async def connection_error(request: Request, exc: Exception):
            logger.warning("storage unavailable request_id=%s kind=%s",
                           request.state.request_id, type(exc).__name__)
            return public_error(request, 503, "storage_unavailable")

        app.add_exception_handler(OperationalError, connection_error)
        app.add_exception_handler(PoolTimeout, connection_error)

    @app.get("/health/live", tags=["运行检查"])
    def live():
        return {"status": "live"}

    @app.get("/health/ready", tags=["运行检查"])
    def ready():
        if not store.ready():
            raise ApiError(503, "storage_unavailable")
        return {"status": "ready"}

    @app.get("/metrics", response_class=PlainTextResponse, tags=["运行检查"])
    def metrics(p: Annotated[Principal, Depends(ops_user)]):
        return PlainTextResponse("\n".join(store_metrics(store) + http_metrics.render()) + "\n",
                                 media_type="text/plain; version=0.0.4")

    @app.get("/v1/jobs", tags=["核验任务"])
    def jobs(
        p: Annotated[Principal, Depends(business_user)],
        status: JobStatus | None = None,
        cursor: Annotated[str | None, Query(max_length=100)] = None,
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
    ):
        rows = store.list_jobs(p.tenant, p.actor, p.role, status, _before(cursor) if cursor else None,
                               limit + 1)
        has_more = len(rows) > limit
        rows = rows[:limit]
        next_cursor = f"{rows[-1]['created_at']}/{rows[-1]['id']}" if has_more else None
        return {"items": rows, "next_cursor": next_cursor}

    @app.get("/v1/outbox/dlq", tags=["投递运维"])
    def outbox_dlq(
        p: Annotated[Principal, Depends(ops_user)],
        tenant: Annotated[str, Query(pattern=r"^[A-Za-z0-9_-]{1,48}$")],
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
    ):
        return {"items": store.list_dlq(tenant, limit)}

    @app.post("/v1/outbox/dlq/{event_id}/replay", status_code=202, tags=["投递运维"])
    def replay_outbox(
        event_id: UUID, p: Annotated[Principal, Depends(ops_user)],
        tenant: Annotated[str, Query(pattern=r"^[A-Za-z0-9_-]{1,48}$")],
    ):
        return store.replay_dlq(tenant, p.actor, str(event_id))

    @app.post("/v1/jobs", status_code=202, openapi_extra=body_schema(JobBody), tags=["核验任务"])
    async def submit(
        request: Request,
        response: Response,
        p: Annotated[Principal, Depends(business_user)],
        request_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ):
        if p.role != "submitter":
            raise ApiError(403, "submitter_required")
        if request_key is None or not KEY_RE.fullmatch(request_key):
            raise ApiError(400, "invalid_idempotency_key")
        body = await parse_body(request, JobBody)
        check_job_size(body)
        try:
            snapshot = await run_in_threadpool(get_policy_snapshot, body.policy_version)
            validate_traces(snapshot, body.left, body.right)
        except PolicyError as exc:
            raise ApiError(422, "invalid_policy_input", [{"field": "policy_version/left/right",
                                                          "code": str(exc)}]) from exc
        payload = body.model_dump(mode="json", exclude={"policy_version"})
        payload.update(policy_version=snapshot["version"], policy_snapshot=snapshot)
        job, replay = await run_in_threadpool(
            store.submit, p.tenant, p.actor, request_key, payload,
            request.state.request_id, request.state.traceparent,
        )
        wake(job["id"])
        response.status_code = 200 if replay else 202
        response.headers["Location"] = f"/v1/jobs/{job['id']}"
        response.headers["Idempotency-Replayed"] = str(replay).lower()
        return job

    @app.get("/v1/jobs/{job_id}", tags=["核验任务"])
    def show_job(job_id: UUID, p: Annotated[Principal, Depends(business_user)]):
        return store.get_job(str(job_id), p.tenant, p.actor, p.reviewer)

    @app.post("/v1/jobs/{job_id}/cancel", tags=["核验任务"])
    async def cancel(job_id: UUID, p: Annotated[Principal, Depends(business_user)]):
        if p.role != "submitter":
            raise ApiError(403, "submitter_required")
        job = await run_in_threadpool(store.cancel, p.tenant, p.actor, str(job_id))
        wake(job["id"])
        return job

    @app.post("/v1/jobs/{job_id}/retry", status_code=202, tags=["核验任务"])
    async def retry(job_id: UUID, p: Annotated[Principal, Depends(business_user)]):
        job = await run_in_threadpool(store.retry, p.tenant, p.actor, p.role, str(job_id))
        wake(job["id"])
        return job

    @app.get("/v1/jobs/{job_id}/brief", tags=["人工复核"])
    def review_brief(job_id: UUID, p: Annotated[Principal, Depends(only_reviewer)]):
        if not brief_enabled:
            raise ApiError(404, "brief_disabled")
        job = store.get_job(str(job_id), p.tenant, p.actor, True)
        if job["status"] != "AWAITING_REVIEW":
            raise ApiError(409, "job_not_awaiting_review")
        return build_brief(job, p.tenant)

    @app.post("/v1/jobs/{job_id}/review", openapi_extra=body_schema(ReviewBody), tags=["人工复核"])
    async def review(
        job_id: UUID, request: Request, response: Response,
        p: Annotated[Principal, Depends(only_reviewer)],
    ):
        body = await parse_body(request, ReviewBody)
        job, replay = await run_in_threadpool(
            store.review, str(job_id), p.tenant, p.actor, body.decision, body.reason
        )
        wake(job["id"])
        response.headers["Idempotency-Replayed"] = str(replay).lower()
        return job

    @app.get("/v1/jobs/{job_id}/events", tags=["审计事件"])
    def events(
        job_id: UUID,
        p: Annotated[Principal, Depends(business_user)],
        after: Annotated[int, Query(ge=0, le=MAX_CURSOR)] = 0,
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
    ):
        rows = store.event_page(str(job_id), p.tenant, p.actor, p.reviewer, after, limit)
        return {"items": rows, "next_after": rows[-1]["id"] if rows else after}

    @app.get("/v1/jobs/{job_id}/event-stream", tags=["审计事件"])
    async def event_stream(
        request: Request, job_id: UUID,
        p: Annotated[Principal, Depends(business_user)],
        after: Annotated[int, Query(ge=0, le=MAX_CURSOR)] = 0,
        last_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ):
        if last_id is not None:
            if not last_id.isascii() or not last_id.isdecimal() or len(last_id) > 19:
                raise ApiError(400, "invalid_event_cursor")
            after = int(last_id)
            if after > MAX_CURSOR:
                raise ApiError(400, "invalid_event_cursor")
        key = str(job_id)
        await run_in_threadpool(store.get_job, key, p.tenant, p.actor, p.reviewer)

        async def stream():
            cursor = after
            stop_at = time.monotonic() + 25
            heartbeat = time.monotonic() + 8
            fallback = 12 if listen is not None else 1.5
            waiter = Event()
            watchers.setdefault(key, set()).add(waiter)
            read_at = time.monotonic()
            try:
                while time.monotonic() < stop_at and not await request.is_disconnected():
                    now = time.monotonic()
                    if waiter.is_set() or now >= read_at:
                        # Clear before reading, so a commit concurrent with the
                        # snapshot retains its wake-up for the next iteration.
                        waiter.clear()
                        job, rows = await run_in_threadpool(
                            store.event_snapshot, key, p.tenant, p.actor, p.reviewer, cursor, 50,
                        )
                        for event in rows:
                            cursor = event["id"]
                            data = json.dumps(event, ensure_ascii=False)
                            yield f"id: {cursor}\nevent: {event['type']}\ndata: {data}\n\n"
                            heartbeat = time.monotonic() + 8
                        if len(rows) == 50:
                            read_at = time.monotonic()
                            continue
                        if job["status"] in TERMINAL:
                            return
                        read_at = time.monotonic() + fallback
                    if time.monotonic() >= heartbeat:
                        yield ": keepalive\n\n"
                        heartbeat = time.monotonic() + 8
                    delay = max(0, min(stop_at, read_at, heartbeat) - time.monotonic())
                    try:
                        await wait_for(waiter.wait(), timeout=delay)
                    except TimeoutError:
                        pass
            finally:
                watchers[key].discard(waiter)
                if not watchers[key]:
                    del watchers[key]

        return StreamingResponse(stream(), media_type="text/event-stream", headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        })

    @app.get("/v1/rules", tags=["核验规则"])
    def rules(
        p: Annotated[Principal, Depends(business_user)],
        q: Annotated[str, Query(min_length=1, max_length=100)],
        limit: Annotated[int, Query(ge=1, le=20)] = 5,
    ):
        if not q.strip():
            raise ApiError(422, "invalid_query")
        return {"items": search(p.tenant, q, limit)}

    @app.get("/v1/rules/{rule_id}", tags=["核验规则"])
    def rule(rule_id: str, p: Annotated[Principal, Depends(business_user)]):
        item = get_rule(p.tenant, rule_id)
        if item is None:
            raise ApiError(404, "rule_not_found")
        return item

    return app
