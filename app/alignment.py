"""Calculate a reproducible weighted alignment from a persisted policy snapshot."""

import json
import sys
import time

from .course import basic, efficient
from .policies import (
    CHANGE_TO_RULE, DEFAULT_POLICY, EVENT_TO_CODE, PolicyError, digest,
    get_policy_snapshot, validate_snapshot, validate_traces,
)

CODE_TO_EVENT = {code: event for event, code in EVENT_TO_CODE.items()}
MAX_EVENTS = 3_000
MAX_CELLS = 2_000_000
MAX_BASIC_CELLS = 120_000
MAX_PAYLOAD_BYTES = 512 * 1024
BASE_CASE_CELLS = 10_000


class InvalidPayload(ValueError):
    """The request exceeds solver limits or contains unknown event types."""


def _full(left, right, inserts, deletes, substitute):
    """Full NW table. Break ties by diagonal, deletion, insertion."""
    width = len(right)
    table = [[0] * (width + 1) for _ in range(len(left) + 1)]
    insert_costs = [inserts[event] for event in right]
    delete_costs = [deletes[event] for event in left]
    for j, charge in enumerate(insert_costs, 1):
        table[0][j] = table[0][j - 1] + charge
    for i, (event, delete_cost) in enumerate(zip(left, delete_costs), 1):
        prior, current = table[i - 1], table[i]
        current[0] = prior[0] + delete_cost
        prices = substitute[event]
        for j, other in enumerate(right, 1):
            current[j] = min(
                prior[j - 1] + prices[other],
                prior[j] + delete_cost,
                current[j - 1] + insert_costs[j - 1],
            )
    columns = []
    i, j = len(left), width
    while i or j:
        event = left[i - 1] if i else None
        other = right[j - 1] if j else None
        if i and j and table[i][j] == table[i - 1][j - 1] + substitute[event][other]:
            columns.append((event, other))
            i -= 1
            j -= 1
        elif i and table[i][j] == table[i - 1][j] + delete_costs[i - 1]:
            columns.append((event, None))
            i -= 1
        else:
            columns.append((None, other))
            j -= 1
    columns.reverse()
    return table[-1][-1], columns


def _last_row(left, right, inserts, deletes, substitute):
    """Cost each prefix using a pair of rolling rows."""
    charges = [inserts[event] for event in right]
    prior = [0]
    for charge in charges:
        prior.append(prior[-1] + charge)
    for event in left:
        delete = deletes[event]
        prices = substitute[event]
        current = [prior[0] + delete]
        for j, other in enumerate(right, 1):
            current.append(min(
                prior[j - 1] + prices[other], prior[j] + delete, current[-1] + charges[j - 1],
            ))
        prior = current
    return prior


def _linear(left, right, inserts, deletes, substitute, threshold=BASE_CASE_CELLS):
    """Hirschberg with directional-safe transpose when splitting the longer axis."""
    if not left:
        return sum(inserts[event] for event in right), [(None, event) for event in right]
    if not right:
        return sum(deletes[event] for event in left), [(event, None) for event in left]
    if min(len(left), len(right)) == 1 or len(left) * len(right) <= threshold:
        return _full(left, right, inserts, deletes, substitute)

    if len(left) < len(right):
        transpose = {y: {x: row[y] for x, row in substitute.items()} for y in substitute}
        cost, columns = _linear(right, left, deletes, inserts, transpose, threshold)
        return cost, [(y, x) for x, y in columns]

    mid = len(left) // 2
    forward = _last_row(left[:mid], right, inserts, deletes, substitute)
    reverse = _last_row(left[mid:][::-1], right[::-1], inserts, deletes, substitute)
    size = len(right)
    split = min(range(size + 1), key=lambda j: forward[j] + reverse[size - j])
    del forward, reverse
    first_cost, first = _linear(left[:mid], right[:split], inserts, deletes, substitute, threshold)
    second_cost, second = _linear(left[mid:], right[split:], inserts, deletes, substitute, threshold)
    first.extend(second)
    return first_cost + second_cost, first


def solve_alignment(left, right, snapshot, engine):
    if snapshot["version"] == DEFAULT_POLICY:
        solver = basic.basic_alignment if engine == "basic" else efficient.efficient_alignment
        cost, a, b = solver("".join(map(EVENT_TO_CODE.__getitem__, left)),
                            "".join(map(EVENT_TO_CODE.__getitem__, right)))
        return cost, [
            (CODE_TO_EVENT.get(x), CODE_TO_EVENT.get(y)) for x, y in zip(a, b, strict=True)
        ]
    solver = _full if engine == "basic" else _linear
    return solver(left, right, snapshot["insert"], snapshot["delete"], snapshot["substitute"])


def align_payload(payload: dict) -> dict:
    version = payload.get("policy_version", DEFAULT_POLICY)
    try:
        snapshot = payload.get("policy_snapshot")
        if snapshot is None and version == DEFAULT_POLICY:
            snapshot = get_policy_snapshot()
        else:
            snapshot = validate_snapshot(snapshot)
            if (snapshot["version"] != version
                    or version == DEFAULT_POLICY and snapshot != get_policy_snapshot()):
                raise PolicyError("policy version and snapshot do not match")
        left, right = payload.get("left"), payload.get("right")
        validate_traces(snapshot, left, right)
    except PolicyError as exc:
        raise InvalidPayload(str(exc)) from exc
    if len(left) > MAX_EVENTS or len(right) > MAX_EVENTS:
        raise InvalidPayload("each trace must have at most 3000 events")
    cells = len(left) * len(right)
    if cells > MAX_CELLS:
        raise InvalidPayload("alignment exceeds the 2000000-cell limit")
    engine = payload.get("engine")
    if engine == "auto":
        engine = "basic" if cells <= BASE_CASE_CELLS else "efficient"
    if engine not in ("basic", "efficient"):
        raise InvalidPayload("engine must be auto, basic or efficient")
    if engine == "basic" and cells > MAX_BASIC_CELLS:
        raise InvalidPayload("basic alignment exceeds the 120000-cell limit")

    started = time.perf_counter()
    cost, columns = solve_alignment(left, right, snapshot, engine)
    elapsed = (time.perf_counter() - started) * 1000
    if ([x for x, _ in columns if x is not None] != left
            or [y for _, y in columns if y is not None] != right):
        raise RuntimeError("solver returned invalid trace reconstruction")

    counts = {"match": 0, "replacement": 0, "insert": 0, "delete": 0}
    changes = []
    rule_refs = dict.fromkeys([snapshot["rules"][0]["id"]])
    left_index, right_index = 0, 0
    detail_cost = 0
    for source, observed in columns:
        if source is None and observed is None:
            raise RuntimeError("solver returned a double-gap column")
        lindex = left_index if source is not None else None
        rindex = right_index if observed is not None else None
        left_index += source is not None
        right_index += observed is not None
        if source == observed:
            counts["match"] += 1
            continue
        if source is None:
            kind, price = "insert", snapshot["insert"][observed]
        elif observed is None:
            kind, price = "delete", snapshot["delete"][source]
        else:
            kind, price = "replacement", snapshot["substitute"][source][observed]
        counts[kind] += 1
        detail_cost += price
        rule_ref = CHANGE_TO_RULE[kind]
        rule_refs[rule_ref] = None
        changes.append({
            "kind": kind, "left_index": lindex, "right_index": rindex,
            "left": source, "right": observed, "cost": price, "rule_ref": rule_ref,
        })
    if detail_cost != cost:
        raise RuntimeError("solver cost does not match the reported differences")
    return {
        "engine": engine, "cost": cost, "counts": counts, "changes": changes,
        "rule_refs": list(rule_refs), "elapsed_ms": round(elapsed, 3),
        "policy_version": version, "policy_digest": digest(snapshot),
        "solver_revision": "legacy-v1" if version == DEFAULT_POLICY else "directional-v1",
        "rule_snapshots": [rule for rule in snapshot["rules"] if rule["id"] in rule_refs],
    }


def main() -> int:
    try:
        raw = sys.stdin.buffer.read(MAX_PAYLOAD_BYTES + 1)
        if len(raw) > MAX_PAYLOAD_BYTES:
            raise InvalidPayload("worker input exceeds the byte limit")
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            raise InvalidPayload("worker input must be a JSON object")
        result = align_payload(payload)
    except (InvalidPayload, UnicodeError, json.JSONDecodeError):
        print("invalid alignment payload", file=sys.stderr)
        return 2
    print(json.dumps(result, separators=(",", ":"), allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
