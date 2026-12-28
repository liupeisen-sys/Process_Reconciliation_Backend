"""Run a reproducible reconciliation demo against real local API and worker processes."""

import argparse
import contextlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
ALICE = "demo-alice"
REVIEWER = "demo-reviewer"
BOB = "demo-bob"
BOB_REVIEWER = "demo-bob-reviewer"
LEFT = ["CREATED", "VALIDATED", "APPROVED", "POSTED"]
MISSING = {
    "left": LEFT,
    "right": ["CREATED", "APPROVED", "POSTED"],
    "engine": "auto",
    "review_threshold": 1,
}
IDENTICAL = {**MISSING, "right": LEFT}
APPROVAL = {"decision": "approve", "reason": "Verified the missing step."}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


class Client:
    def __init__(self, port):
        self.base_url = f"http://127.0.0.1:{port}"

    def request(self, method, path, *, token=ALICE, payload=None, key=None):
        headers = {"Accept": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        if key is not None:
            headers["Idempotency-Key"] = key
        body = None
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = Request(self.base_url + path, data=body, headers=headers, method=method)
        opener = build_opener(ProxyHandler({}))
        try:
            response = opener.open(req, timeout=4)
        except HTTPError as error:
            response = error
        with response:
            return response.getcode(), json.load(response)

    def expect(self, status, method, path, **kwargs):
        actual, body = self.request(method, path, **kwargs)
        require(actual == status, f"{method} {path}: expected {status}, got {actual}: {body}")
        return body

    def wait_for(self, path, status, token=ALICE, timeout=20):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self.expect(200, "GET", path, token=token)
            if last["status"] == status:
                return last
            require(last["status"] not in {"FAILED", "APPROVED", "REJECTED", "COMPLETED"},
                    f"{path}: expected {status}, got terminal state {last}")
            time.sleep(0.10)
        raise TimeoutError(f"{path}: did not reach {status}; last view {last}")


def choose_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def component(module, db, log_path, *flags):
    with log_path.open("wb") as log:
        env = {key: value for key, value in os.environ.items()
               if key not in {"RECON_DATABASE_URL", "RECON_IDENTITY_FILE", "RECON_POLICIES_FILE",
                              "RECON_BRIEF_PROVIDER_URL", "RECON_BRIEF_PROVIDER_TOKEN"}}
        env["RECON_REVIEW_BRIEF"] = "1"
        proc = subprocess.Popen(
            [sys.executable, "-m", module, "--db", str(db), *flags],
            cwd=ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            yield proc
        except BaseException:
            sys.stderr.write(f"\n--- {log_path.name} ---\n")
            sys.stderr.write(log_path.read_text(encoding="utf-8", errors="replace"))
            raise
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def wait_for_ready(client, process, timeout=15):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        require(process.poll() is None, f"API exited with code {process.returncode}")
        try:
            status, body = client.request("GET", "/health/ready", token=None)
            if status == 200 and body.get("status") == "ready":
                return
            last = (status, body)
        except (URLError, OSError) as error:
            last = str(error)
        time.sleep(0.10)
    raise TimeoutError(f"API did not report ready: {last}")


def events(client, path, token=ALICE, after=0, limit=50):
    query = urlencode({"after": after, "limit": limit})
    return client.expect(200, "GET", f"{path}/events?{query}", token=token)


def idempotent_submission(client, key):
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(
            lambda _: client.request("POST", "/v1/jobs", payload=MISSING, key=key),
            range(8),
        ))
    codes = sorted(code for code, _ in responses)
    require(codes == [200] * 7 + [202], f"Expected one accepted and seven replays: {responses}")
    ids = {job["id"] for _, job in responses}
    require(len(ids) == 1, f"Concurrent submissions returned different IDs: {ids}")
    require(all(job["status"] == "QUEUED" for _, job in responses), "Worker started too early")
    client.expect(409, "POST", "/v1/jobs", payload=IDENTICAL, key=key)
    return "/v1/jobs/" + ids.pop()


def verify_result_and_rules(client, path):
    reviewed = client.wait_for(path, "AWAITING_REVIEW", token=REVIEWER)
    result = reviewed["result"]
    require(result["cost"] == 30, f"Expected gap penalty 30, got {result}")
    require(result["counts"]["delete"] == 1, f"Expected one deletion, got {result}")
    require({"alignment-cost-v1", "missing-event-v1"} <= set(result["rule_refs"]),
            f"Expected cost and missing-event citations: {result}")
    require(any(change["kind"] == "delete" and change["left"] == "VALIDATED"
                and change["left_index"] == 1 and change["right"] is None
                for change in result["changes"]),
            f"Expected a missing VALIDATED event at index 1: {result}")
    evidence = client.expect(200, "GET", "/v1/rules/missing-event-v1")
    require(evidence["id"] == "missing-event-v1" and evidence["version"],
            f"Expected a versioned rule: {evidence}")
    query = urlencode({"q": "缺失", "limit": 5})
    catalog = client.expect(200, "GET", f"/v1/rules?{query}")
    require(any(item["id"] == evidence["id"] for item in catalog["items"]),
            f"Rule search did not find the cited rule: {catalog}")
    private_rule = client.expect(200, "GET", "/v1/rules/tenant-a-approval-v1", token=REVIEWER)
    require(private_rule["id"] == "tenant-a-approval-v1", "Tenant A rule disappeared")
    client.expect(404, "GET", "/v1/rules/tenant-a-approval-v1", token=BOB_REVIEWER)
    private_query = urlencode({"q": "审批补证", "limit": 20})
    other_catalog = client.expect(200, "GET", f"/v1/rules?{private_query}", token=BOB)
    require(all(item["id"] != private_rule["id"] for item in other_catalog["items"]),
            f"Private rule was searchable across tenants: {other_catalog}")


def verify_approvals(client, path):
    endpoint = path + "/review"
    client.expect(403, "POST", endpoint, payload=APPROVAL)
    client.expect(404, "POST", endpoint, token=BOB_REVIEWER, payload=APPROVAL)
    with ThreadPoolExecutor(max_workers=4) as pool:
        approvals = list(pool.map(
            lambda _: client.expect(200, "POST", endpoint, token=REVIEWER, payload=APPROVAL),
            range(4),
        ))
    tickets = {job["ticket_id"] for job in approvals}
    require(len(tickets) == 1 and None not in tickets and "" not in tickets,
            f"Concurrent approvals returned inconsistent tickets: {tickets}")
    require(all(job["status"] == "APPROVED" for job in approvals), "Approval did not persist")
    client.expect(409, "POST", endpoint, token=REVIEWER,
                  payload={"decision": "reject", "reason": "Changed decision."})
    return tickets.pop()


def verify_event_cursor(client, path):
    first = events(client, path, limit=2)
    require(len(first["items"]) == 2, f"Expected two events on first page: {first}")
    require(first["next_after"] == first["items"][-1]["id"],
            f"Cursor should point to last delivered event: {first}")
    second = events(client, path, after=first["next_after"])
    all_events = first["items"] + second["items"]
    ids = [event["id"] for event in all_events]
    types = [event["type"] for event in all_events]
    require(ids == sorted(set(ids)), f"Cursor replay contained unordered or duplicate IDs: {ids}")
    require(types.count("submitted") == 1 and types.count("approved") == 1,
            f"Replays created duplicate state transitions: {types}")
    require("awaiting_review" in types, f"Review evidence event is missing: {types}")
    require(not events(client, path, after=ids[-1])["items"], "Final cursor returned old events")
    client.expect(404, "GET", path + "/events", token=BOB)
    return all_events


def verify_stream_resume(client, path, historical):
    req = Request(client.base_url + path + "/event-stream?after=0", headers={
        "Authorization": f"Bearer {ALICE}",
        "Accept": "text/event-stream",
        "Last-Event-ID": str(historical[0]["id"]),
    })
    with build_opener(ProxyHandler({})).open(req, timeout=8) as response:
        require(response.headers.get_content_type() == "text/event-stream",
                f"Expected an event stream: {response.headers.get('Content-Type')}")
        stream = response.read().decode("utf-8")
    recovered = []
    for chunk in stream.strip().split("\n\n"):
        if not chunk or chunk.startswith(":"):
            continue
        fields = dict(line.split(": ", 1) for line in chunk.splitlines())
        payload = json.loads(fields["data"])
        require(fields["id"] == str(payload["id"]) and fields["event"] == payload["type"],
                f"SSE frame and persisted event disagree: {fields}")
        recovered.append(payload)
    require(recovered == historical[1:], f"SSE cursor did not replay the correct tail: {recovered}")
    return len(recovered)


def run_demo(db, logs, port):
    client = Client(port)
    key = uuid4().hex
    api_flags = ("--port", str(port))
    with component("app", db, logs / "api.log", *api_flags) as api:
        wait_for_ready(client, api)
        client.expect(401, "POST", "/v1/jobs", token=None, payload=MISSING, key=key)
        oversized = {**MISSING, "left": ["CREATED"] * 350, "right": ["CREATED"] * 350,
                     "engine": "basic"}
        invalid = client.expect(422, "POST", "/v1/jobs", payload=oversized, key=uuid4().hex)
        require(invalid["error"]["code"] == "alignment_budget_exceeded",
                f"Expected a rejected computation budget: {invalid}")
        path = idempotent_submission(client, key)
        client.expect(404, "GET", path, token=BOB)
        client.expect(404, "GET", path, token=BOB_REVIEWER)
        client.expect(409, "POST", path + "/review", token=REVIEWER, payload=APPROVAL)

        bob = client.expect(202, "POST", "/v1/jobs", token=BOB, payload=IDENTICAL, key=key)
        bob_path = "/v1/jobs/" + bob["id"]
        require(bob_path != path, "Idempotency keys crossed tenant boundaries")
        client.expect(404, "GET", bob_path, token=REVIEWER)
        cancellable = client.expect(202, "POST", "/v1/jobs", payload=MISSING, key=uuid4().hex)
        cancel_path = "/v1/jobs/" + cancellable["id"]
        client.expect(404, "POST", cancel_path + "/cancel", token=BOB)
        client.expect(403, "POST", cancel_path + "/cancel", token=REVIEWER)
        cancelled = client.expect(200, "POST", cancel_path + "/cancel")
        require(cancelled["status"] == "CANCELLED", f"Expected cancellation: {cancelled}")
        client.expect(200, "POST", cancel_path + "/cancel")
        client.expect(409, "POST", cancel_path + "/retry")
        client.expect(403, "GET", "/v1/outbox/dlq?tenant=tenant-a")
        client.expect(200, "GET", "/v1/outbox/dlq?tenant=tenant-a", token="demo-ops")

        workflow = {"left": ["CREATED"], "right": ["VALIDATED"], "policy_version": "workflow-v2",
                    "review_threshold": 1}
        comparison = client.expect(202, "POST", "/v1/jobs", payload=workflow, key=uuid4().hex)
        comparison_path = "/v1/jobs/" + comparison["id"]
        first_page = client.expect(200, "GET", "/v1/jobs?status=QUEUED&limit=1", token=REVIEWER)
        require(len(first_page["items"]) == 1 and first_page["next_cursor"], f"Keyset page missing: {first_page}")
        second_page = client.expect(200, "GET", "/v1/jobs?" + urlencode(
            {"status": "QUEUED", "limit": 1, "cursor": first_page["next_cursor"]}), token=REVIEWER)
        visible = {job["id"] for job in first_page["items"] + second_page["items"]}
        require(visible == {path.rsplit("/", 1)[-1], comparison["id"]} and second_page["next_cursor"] is None,
                f"Pagination included duplicates or out-of-scope rows: {visible}")
        client.expect(400, "GET", "/v1/jobs?cursor=broken")
        with component("app.worker", db, logs / "worker.log"):

            directional = client.wait_for(comparison_path, "AWAITING_REVIEW")
            require(directional["result"]["cost"] == 12
                    and directional["result"]["policy_version"] == "workflow-v2",
                    f"Versioned pricing failed: {directional}")
            brief = client.expect(200, "GET", comparison_path + "/brief", token=REVIEWER)
            require(brief["source"] == "template" and brief["items"][0]["rule_ref"] == "event-change-v1",
                    f"Review brief did not cite its change: {brief}")
            client.expect(404, "GET", comparison_path + "/brief", token=BOB_REVIEWER)
            client.expect(403, "GET", comparison_path + "/brief")

            verify_result_and_rules(client, path)
            clean = client.wait_for(bob_path, "COMPLETED", token=BOB)
            require(clean["result"]["cost"] == 0 and not clean["result"]["changes"],
                    f"Identical event sequences should have no differences: {clean}")
            ticket = verify_approvals(client, path)
            history = verify_event_cursor(client, path)
            stream_count = verify_stream_resume(client, path, history)

        queued = client.expect(202, "POST", "/v1/jobs", payload=MISSING, key=uuid4().hex)
        require(queued["status"] == "QUEUED", f"Expected persisted queued job: {queued}")
        queued_path = "/v1/jobs/" + queued["id"]

    restart_port = choose_port()
    client = Client(restart_port)
    with component("app", db, logs / "api-restarted.log", "--port", str(restart_port)) as api:
        wait_for_ready(client, api)
        saved = client.expect(200, "GET", path)
        require(saved["status"] == "APPROVED" and saved["ticket_id"] == ticket,
                f"Approval did not survive restart: {saved}")
        persisted = client.expect(200, "GET", queued_path)
        require(persisted["status"] == "QUEUED", f"Queue did not survive restart: {persisted}")
        with component("app.worker", db, logs / "worker-restarted.log"):
            resumed = client.wait_for(queued_path, "AWAITING_REVIEW")
            require(resumed["result"]["cost"] == 30, f"Restart changed the result: {resumed}")
            rejected = client.expect(200, "POST", queued_path + "/review", token=REVIEWER,
                                     payload={"decision": "reject", "reason": "Needs source correction."})
            require(rejected["status"] == "REJECTED" and rejected["ticket_id"] is None,
                    f"Rejected jobs must have no approval ticket: {rejected}")

    with contextlib.closing(sqlite3.connect(db)) as conn:
        require(conn.execute("PRAGMA quick_check").fetchone() == ("ok",), "SQLite quick_check failed")
    return {
        "result": "PASS",
        "concurrent_submissions": 8,
        "unique_job_ids_for_same_request": 1,
        "concurrent_approvals": 4,
        "unique_approval_tickets": 1,
        "persisted_events_replayed": len(history),
        "sse_events_resumed": stream_count,
        "verified_examples": ["tenant_isolation", "workload_budget", "zero_cost",
                              "versioned_rule_citation", "private_rule_isolation",
                              "event_cursor", "sse_resume", "review_rejection",
                              "restart_and_resume", "cancel_and_keyset", "outbox_ops_scope",
                              "versioned_directional_cost", "read_only_review_brief"],
        "sqlite_quick_check": "ok",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=0, help="First local API port. Default: choose a free port.")
    options = parser.parse_args()
    if not 0 <= options.port <= 65535:
        parser.error("--port must be between 0 and 65535")
    with tempfile.TemporaryDirectory(prefix="reconciliation-demo-") as temp:
        logs = Path(temp)
        results = run_demo(logs / "demo.sqlite3", logs, options.port or choose_port())
        print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
