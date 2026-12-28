"""Check adapter limits, directional costs and old rule snapshots."""

import json
import os
import random
import tempfile
import unittest
from functools import lru_cache
from pathlib import Path
from unittest.mock import patch

from app.alignment import InvalidPayload, _full, _linear, align_payload
from app.policies import PolicyError, get_policy_snapshot, validate_snapshot


class PolicyTests(unittest.TestCase):
    def test_policy_adapters_and_directional_cost(self):
        workflow = get_policy_snapshot("workflow-v2")
        request = {"engine": "basic", "policy_version": "workflow-v2", "policy_snapshot": workflow}
        forward = align_payload(dict(request, left=["CREATED"], right=["VALIDATED"]))
        backward = align_payload(dict(request, left=["VALIDATED"], right=["CREATED"]))
        self.assertEqual((forward["cost"], backward["cost"]), (12, 24))
        self.assertEqual(forward["policy_digest"], backward["policy_digest"])
        self.assertEqual(forward["changes"][0]["rule_ref"], "event-change-v1")
        self.assertEqual({rule["id"] for rule in forward["rule_snapshots"]}, set(forward["rule_refs"]))
        with self.assertRaises(InvalidPayload):
            align_payload(dict(request, left=["PAID"], right=[]))

        legacy = align_payload({"left": ["VALIDATED"], "right": [], "engine": "auto"})
        self.assertEqual((legacy["cost"], legacy["policy_version"]), (30, "legacy_v1"))
        self.assertIn("alignment-cost-v1", legacy["rule_refs"])

    def test_saved_snapshot_can_outlive_policy_config(self):
        snapshot = get_policy_snapshot("orders-v1")
        snapshot["version"] = "payments-v3"
        snapshot["insert"]["REFUNDED"] = 95
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "policies.json"
            path.write_text(json.dumps([snapshot]), encoding="utf-8")
            with patch.dict(os.environ, {"RECON_POLICIES_FILE": str(path)}):
                stored = get_policy_snapshot("payments-v3")
            path.unlink()
            payload = {
                "left": [], "right": ["REFUNDED"], "engine": "basic",
                "policy_version": "payments-v3", "policy_snapshot": stored,
            }
            self.assertEqual(align_payload(payload)["cost"], 95)
            with self.assertRaises(InvalidPayload):
                align_payload(dict(payload, policy_snapshot=None))
            with self.assertRaises(InvalidPayload):
                align_payload(dict(payload, policy_version="payments-v4"))
            with self.assertRaises(PolicyError):
                validate_snapshot(dict(snapshot, insert=-1))

    def test_divide_and_conquer_matches_oracle_with_asymmetric_gaps_and_swaps(self):
        rng = random.Random(570)
        policy = get_policy_snapshot("orders-v1")
        events = policy["events"]
        inserts = {event: rng.randint(1, 20) for event in events}
        deletes = {event: rng.randint(1, 20) for event in events}
        subs = {x: {y: 0 if x == y else rng.randint(1, 25) for y in events} for x in events}
        for _ in range(150):
            left, right = [rng.choices(events, k=rng.randint(0, 14)) for _ in range(2)]

            @lru_cache(None)
            def oracle(i, j):
                if i == len(left):
                    return sum(inserts[event] for event in right[j:])
                if j == len(right):
                    return sum(deletes[event] for event in left[i:])
                return min(
                    deletes[left[i]] + oracle(i + 1, j),
                    inserts[right[j]] + oracle(i, j + 1),
                    subs[left[i]][right[j]] + oracle(i + 1, j + 1),
                )

            expected = oracle(0, 0)
            for solver in (_full, lambda *args: _linear(*args, threshold=2)):
                cost, columns = solver(left, right, inserts, deletes, subs)
                self.assertEqual([a for a, _ in columns if a is not None], left)
                self.assertEqual([b for _, b in columns if b is not None], right)
                observed_cost = sum(
                    inserts[b] if a is None else deletes[a] if b is None else subs[a][b]
                    for a, b in columns
                )
                self.assertEqual((cost, observed_cost), (expected, expected))


if __name__ == "__main__":
    unittest.main()
