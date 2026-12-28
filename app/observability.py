"""Process-local HTTP observations and recent durable latency samples."""

from collections import defaultdict
from math import ceil
from threading import Lock

BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
HTTP_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}


class HttpMetrics:
    def __init__(self):
        self.lock = Lock()
        self.samples = defaultdict(lambda: [0] * (len(BUCKETS) + 2))

    def observe(self, method, route, status, elapsed):
        key = (method if method in HTTP_METHODS else "OTHER", route, str(status))
        with self.lock:
            sample = self.samples[key]
            for i, bucket in enumerate(BUCKETS):
                sample[i] += elapsed <= bucket
            sample[-2] += 1
            sample[-1] += elapsed

    def render(self):
        metric = "reconciliation_http_response_headers_seconds"
        with self.lock:
            samples = [(key, tuple(values)) for key, values in self.samples.items()]
        lines = [
            f"# HELP {metric} Time from API entry until response headers.",
            f"# TYPE {metric} histogram",
        ]
        for (method, route, status), values in sorted(samples):
            labels = f'method="{method}",route="{route}",status="{status}"'
            for bucket, count in zip((*BUCKETS, "+Inf"), values[:-1]):
                lines.append(f'{metric}_bucket{{{labels},le="{bucket}"}} {count}')
            lines.append(f"{metric}_count{{{labels}}} {values[-2]}")
            lines.append(f"{metric}_sum{{{labels}}} {values[-1]:.9f}")
        return lines


def store_metrics(store):
    data = store.telemetry()
    lines = ["# HELP reconciliation_jobs Persisted jobs by current state.",
             "# TYPE reconciliation_jobs gauge"]
    for state, count in sorted(store.counts().items()):
        lines.append(f'reconciliation_jobs{{state="{state}"}} {count}')
    for event, count in sorted(data["counters"].items()):
        name = f"reconciliation_{event}_total"
        lines.extend((f"# TYPE {name} counter", f"{name} {count}"))
    for source in ("queue_seconds", "outbox_seconds"):
        samples = sorted(max(0.0, float(value)) for value in data[source])
        metric = f"reconciliation_{source}"
        lines.extend((f"# HELP {metric} Quantiles of up to 1000 latest persisted samples.",
                      f"# TYPE {metric} gauge"))
        for q in (0.5, 0.95, 0.99):
            if samples:
                lines.append(f'{metric}{{quantile="{q}"}} {samples[ceil(q * len(samples)) - 1]}')
        lines.extend((f"# TYPE {metric}_samples gauge", f"{metric}_samples {len(samples)}"))
    return lines
