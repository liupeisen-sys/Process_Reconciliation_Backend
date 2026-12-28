"""Immutable, validated copies of business vocabularies and alignment rules."""

import json
import os
import re
from copy import deepcopy
from hashlib import sha256
from pathlib import Path

from .course.basic import GAP_COST, MISMATCH_COST
from .knowledge import get_rule

DEFAULT_POLICY = "legacy_v1"
EVENT_TO_CODE = {"CREATED": "A", "VALIDATED": "C", "APPROVED": "G", "POSTED": "T"}
VERSION = re.compile(r"[A-Za-z0-9_.-]{1,64}\Z")
EVENT = re.compile(r"[A-Z][A-Z0-9_]{0,31}\Z")
MAX_COST = 10_000
MAX_POLICY_BYTES = 1024 * 1024
CHANGE_TO_RULE = {
    "replacement": "event-change-v1",
    "insert": "extra-event-v1",
    "delete": "missing-event-v1",
}


class PolicyError(ValueError):
    """The policy file or the selected vocabulary is invalid."""


def _builtin(version, events, insert, delete, fallback, directional=()):
    substitute = {left: {right: 0 if left == right else fallback for right in events} for left in events}
    for left, right, cost in directional:
        substitute[left][right] = cost
    if version == DEFAULT_POLICY:
        substitute = {
            left: {right: MISMATCH_COST[lcode][rcode] for right, rcode in EVENT_TO_CODE.items()}
            for left, lcode in EVENT_TO_CODE.items()
        }
        cost_rule = get_rule("", "alignment-cost-v1")
    else:
        cost_rule = {
            "id": f"{version}.cost",
            "version": 1,
            "title": "定向流程核验与人工复核阈值",
            "excerpt": "从参考事件到观察事件计价，采用该任务保存的事件集、插入、删除和替换价格。",
            "guidance": "核对差异列与当时保存的策略版本。代价达到任务阈值时交给人工复核。",
        }
    return {
        "version": version,
        "events": list(events),
        "insert": dict.fromkeys(events, insert),
        "delete": dict.fromkeys(events, delete),
        "substitute": substitute,
        "rules": [cost_rule, *(get_rule("", key) for key in CHANGE_TO_RULE.values())],
    }


_BUILTINS = {
    DEFAULT_POLICY: _builtin(DEFAULT_POLICY, tuple(EVENT_TO_CODE), GAP_COST, GAP_COST, 0),
    "workflow-v2": _builtin(
        "workflow-v2", tuple(EVENT_TO_CODE), 18, 24, 34,
        (("CREATED", "VALIDATED", 12), ("VALIDATED", "CREATED", 24),
         ("VALIDATED", "APPROVED", 14), ("APPROVED", "VALIDATED", 36)),
    ),
    "orders-v1": _builtin(
        "orders-v1", ("ORDER_CREATED", "PAID", "SHIPPED", "REFUNDED", "CANCELLED"),
        20, 29, 45, (("PAID", "REFUNDED", 58), ("REFUNDED", "PAID", 33)),
    ),
}


def _valid_cost(cost):
    return type(cost) is int and 0 <= cost <= MAX_COST


def _price_map(prices, events):
    if _valid_cost(prices):
        return dict.fromkeys(events, prices)
    if not isinstance(prices, dict) or set(prices) != set(events):
        raise PolicyError("specify a valid cost for every event")
    if any(not _valid_cost(cost) for cost in prices.values()):
        raise PolicyError("cost must be an integer between 0 and 10000")
    return dict(prices)


def _validate_rules(rules):
    if not isinstance(rules, list) or not 4 <= len(rules) <= 12:
        raise PolicyError("a strategy needs a cost rule and the three operation rules")
    refs = set()
    for rule in rules:
        if not isinstance(rule, dict) or set(rule) != {"id", "version", "title", "excerpt", "guidance"}:
            raise PolicyError("invalid rule snapshot")
        rule_id, version = rule["id"], rule["version"]
        if (not isinstance(rule_id, str) or not VERSION.fullmatch(rule_id)
                or rule_id in refs or type(version) is not int or version < 1):
            raise PolicyError("invalid or duplicate rule identifier")
        if any(not isinstance(rule[k], str) or not 1 <= len(rule[k]) <= 500
               for k in ("title", "excerpt", "guidance")):
            raise PolicyError("invalid rule description")
        refs.add(rule_id)
    change_refs = set(CHANGE_TO_RULE.values())
    if rules[0]["id"] in change_refs or not change_refs.issubset(refs):
        raise PolicyError("the first rule is the cost rule and operation rules must be present")
    return deepcopy(rules)


def validate_snapshot(policy):
    """Normalize a configured policy or a durable snapshot without consulting live rules."""
    if not isinstance(policy, dict) or set(policy) != {"version", "events", "insert", "delete", "substitute", "rules"}:
        raise PolicyError("invalid policy snapshot fields")
    version, events = policy["version"], policy["events"]
    if not isinstance(version, str) or not VERSION.fullmatch(version):
        raise PolicyError("invalid policy version")
    if (not isinstance(events, list) or not 1 <= len(events) <= 32
            or any(not isinstance(event, str) or not EVENT.fullmatch(event) for event in events)
            or len(set(events)) != len(events)):
        raise PolicyError("specify 1–32 distinct event names")
    costs = policy["substitute"]
    if not isinstance(costs, dict) or set(costs) != set(events):
        raise PolicyError("substitute needs one row per reference event")
    substitute = {event: _price_map(row, events) for event, row in costs.items()}
    if any(substitute[event][event] != 0 for event in events):
        raise PolicyError("matching events must have zero cost")
    return {
        "version": version,
        "events": list(events),
        "insert": _price_map(policy["insert"], events),
        "delete": _price_map(policy["delete"], events),
        "substitute": substitute,
        "rules": _validate_rules(policy["rules"]),
    }


def get_policy_snapshot(version: str = DEFAULT_POLICY) -> dict:
    if version in _BUILTINS:
        return deepcopy(_BUILTINS[version])
    configured = os.getenv("RECON_POLICIES_FILE")
    if not configured:
        raise PolicyError("unknown policy version")
    try:
        with Path(configured).open("rb") as stream:
            raw = stream.read(MAX_POLICY_BYTES + 1)
        if len(raw) > MAX_POLICY_BYTES:
            raise PolicyError("policy file exceeds the size limit")
        configs = json.loads(raw)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise PolicyError("invalid policy file") from exc
    if not isinstance(configs, list) or len(configs) > 100:
        raise PolicyError("policy file must contain a list of at most 100 policies")
    policies = {}
    for item in configs:
        policy = validate_snapshot(item)
        name = policy["version"]
        if name in policies or name in _BUILTINS:
            raise PolicyError("policy version repeated or reserved")
        policies[name] = policy
    if version not in policies:
        raise PolicyError("unknown policy version")
    return policies[version]


def validate_traces(snapshot: dict, left, right) -> None:
    vocabulary = set(snapshot["events"])
    for trace in (left, right):
        if not isinstance(trace, list) or any(
                not isinstance(event, str) or event not in vocabulary for event in trace):
            raise PolicyError("a trace contains an unsupported event type")


def digest(snapshot: dict) -> str:
    canonical = json.dumps(snapshot, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(canonical.encode("utf-8")).hexdigest()
