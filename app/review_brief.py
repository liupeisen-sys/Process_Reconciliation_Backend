"""Optional read-only review drafts grounded in persisted evidence."""

import json
import os
from http.client import HTTPException
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .knowledge import get_rule
from .policies import CHANGE_TO_RULE

MAX_CHANGES = 24
MAX_RESPONSE_BYTES = 32 * 1024


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _provider_notes(rows):
    endpoint = os.environ.get("RECON_BRIEF_PROVIDER_URL")
    if not endpoint or not rows:
        return None
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    token = os.environ.get("RECON_BRIEF_PROVIDER_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        url = urlsplit(endpoint)
        if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.password:
            return None
        body = json.dumps({"items": rows}, ensure_ascii=False).encode()
        outbound = Request(endpoint, data=body, headers=headers, method="POST")
        with build_opener(NoRedirect()).open(outbound, timeout=2) as response:
            raw = response.read(MAX_RESPONSE_BYTES + 1)
        if len(raw) > MAX_RESPONSE_BYTES:
            return None
        draft = json.loads(raw)["items"]
        if not isinstance(draft, list) or len(draft) != len(rows):
            return None
        notes = []
        for item, expected in zip(draft, rows):
            if (set(item) != {"index", "rule_ref", "note"}
                    or type(item["index"]) is not int or item["index"] != expected["index"]
                    or item["rule_ref"] != expected["rule_ref"]
                    or not isinstance(item["note"], str) or not 1 <= len(item["note"].strip()) <= 400):
                return None
            notes.append(item["note"].strip())
        return notes
    except (ValueError, TypeError, KeyError, URLError, OSError, HTTPException):
        return None


def build_brief(job, tenant):
    result = job.get("result") or {}
    snapshots = {rule["id"]: rule for rule in result.get("rule_snapshots", [])}
    changes = result.get("changes", [])
    rows = []
    for index, change in enumerate(changes[:MAX_CHANGES]):
        ref = change.get("rule_ref") or CHANGE_TO_RULE.get(change.get("kind"))
        visible = get_rule(tenant, ref)
        evidence = snapshots.get(ref, visible)
        if visible is None or evidence is None or evidence["version"] != visible["version"]:
            continue
        rows.append({"index": index, "rule_ref": ref, "evidence": evidence,
                     "change": change, "note": evidence["guidance"]})
    notes = _provider_notes([{key: value for key, value in row.items() if key != "note"} for row in rows])
    if notes is not None:
        for row, note in zip(rows, notes):
            row["note"] = note
    return {"job_id": job["id"], "policy_version": result.get("policy_version", "legacy_v1"),
            "source": "provider" if notes is not None else "template", "status": "draft",
            "total_changes": len(changes), "omitted_changes": len(changes) - len(rows), "items": rows}
