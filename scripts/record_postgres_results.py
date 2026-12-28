"""Render a measured PostgreSQL load report into project docs and package the source."""

import argparse
import json
import math
import os
import re
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[1]
BEGIN = "<!-- postgres-evidence:start -->"
END = "<!-- postgres-evidence:end -->"
VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9 .+()_-]{0,119}")
GITHUB_RUN = re.compile(r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/actions/runs/[0-9]+")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def integer(value, minimum=1):
    require(type(value) is int and value >= minimum, "Invalid integer in load report")
    return value


def measurement(value):
    require(type(value) in (int, float) and math.isfinite(value) and value > 0,
            "Invalid measured duration or throughput")
    return value


def version_string(value):
    require(isinstance(value, str) and VERSION.fullmatch(value), "Invalid version in evidence")
    return value


def read_measurements(report):
    environment = report["environment"]
    require(report["result"] == "PASS" and environment["database"] == "postgresql",
            "Evidence must come from a successful PostgreSQL load")
    require(environment["execution"] in {"native-processes", "external-services"},
            "Execution mode is missing")
    workload = report["workload"]
    processes = integer(workload["observed_worker_processes"], 2)
    counts = workload["worker_processes_observed"]
    require(isinstance(counts, dict) and len(counts) == processes,
            "Audit records must substantiate the observed process count")
    jobs = integer(workload["distinct_jobs"], 2)
    require(sum(integer(count) for count in counts.values()) == jobs,
            "Audited process counts must add up to the unique job count")
    workers = integer(workload["configured_worker_processes"], 2)
    slots = integer(workload["configured_slots_per_worker"])
    require(processes <= workers, "Observed process count exceeds the declared topology")
    clients = integer(workload["http_clients"], 2)
    submit = report["submission"]
    require(integer(submit["responses"]) == 3 * jobs,
            "Incomplete three-way idempotent submission check")
    percentiles = [measurement(submit["latency_ms"][name]) for name in ("p50", "p95", "p99")]
    require(percentiles == sorted(percentiles), "Latency percentiles are out of order")
    delivery = report["delivery"]
    require(all(type(delivery[key]) is int and delivery[key] == jobs for key in (
        "outbox_records", "unique_downstream_receipts", "trace_correlated_receipts",
    )), "Outbox count, unique receipts, or trace correlation is incomplete")
    attempts = integer(delivery["signed_attempts_seen"], 2 * jobs)
    correctness = report["correctness"]
    require(all(type(correctness[key]) is int and correctness[key] == 0 for key in (
        "extra_start_events", "extra_approval_events", "extra_tickets",
    )) and correctness["unique_tickets"] == jobs, "Duplicate or missing job effects")
    trace = workload["trace_events"]
    left = [integer(trace["left_min"]), integer(trace["left_max"])]
    right = [integer(trace["right_min"]), integer(trace["right_max"])]
    require(left == sorted(left) and right == sorted(right), "Trace lengths are out of order")
    return {
        "engine": version_string(environment["database_version"]),
        "mode": environment["execution"],
        "processes": processes, "workers": workers, "slots": slots, "jobs": jobs, "clients": clients,
        "responses": submit["responses"], "attempts": attempts,
        "p50": percentiles[0], "p95": percentiles[1], "p99": percentiles[2],
        "submissions_per_second": measurement(submit["responses_per_second"]),
        "jobs_per_second": measurement(report["job_processing"]["distinct_jobs_per_second_including_admission"]),
        "left_min": left[0], "left_max": left[1], "right_min": right[0], "right_max": right[1],
    }


def run_provenance(options, data):
    details = {"source": "local PostgreSQL", "compose_version": options.compose_version}
    if options.compose_version:
        version_string(options.compose_version)
        require(data["mode"] == "external-services", "Compose metadata requires external-service execution")
    if options.github_actions:
        run = "/".join((os.environ["GITHUB_SERVER_URL"], os.environ["GITHUB_REPOSITORY"],
                        "actions/runs", os.environ["GITHUB_RUN_ID"]))
        require(GITHUB_RUN.fullmatch(run), "Invalid GitHub Actions run URL")
        commit = os.environ["GITHUB_SHA"]
        require(re.fullmatch("[0-9a-f]{40}", commit), "Invalid tested Git commit")
        require(options.compose_version is not None, "Compose version is required for Actions evidence")
        attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
        details.update(source="GitHub Actions", run_url=run, run_attempt=integer(attempt), commit=commit)
    return details


def markdown_sections(data, provenance):
    commit = provenance.get("commit")
    title = "### PostgreSQL 多 Worker 实测"
    environment = f"PostgreSQL {data['engine']}。"
    if provenance["compose_version"]:
        environment += f" Docker Compose {provenance['compose_version']}。"
    if commit:
        environment += f" GitHub Actions 测试提交 `{commit[:12]}`，第 {provenance['run_attempt']} 次运行。 [Actions 运行记录]({provenance['run_url']})"
    setup = (f"{data['clients']} 个并发客户端，配置 {data['workers']} 个 Worker 进程、每进程 {data['slots']} 个槽位。"
             f"审计事件记录到 {data['processes']} 个进程实际领取任务。"
             f"合成参考序列长 {data['left_min']}–{data['left_max']}，观察序列长 {data['right_min']}–{data['right_max']}。")
    resume = (f"在 PostgreSQL {data['engine']} 上验证多 Worker 调度与工单幂等。"
              f"{data['clients']} 并发客户端提交 {data['responses']} 次，归并为 {data['jobs']} 个任务。"
              f"{data['attempts']} 次带故障注入的签名投递最终产生 {data['jobs']} 条唯一收据与 {data['jobs']} 张工单。"
              f"该轮审计记录到 {data['processes']} 个独立 Worker 进程，提交 P95 为 {data['p95']:.3f} ms。")
    body = f"""{title}

{environment}

{setup}

| 指标 | 实测值 |
| --- | ---: |
| 提交响应／唯一任务 | {data['responses']}／{data['jobs']} |
| 提交响应吞吐 | {data['submissions_per_second']:.2f} 响应/秒 |
| 提交 P50／P95／P99 | {data['p50']:.3f}／{data['p95']:.3f}／{data['p99']:.3f} ms |
| 受理至全部可复核的吞吐 | {data['jobs_per_second']:.2f} 独立任务/秒 |
| 签名投递／唯一收据／唯一工单 | {data['attempts']}／{data['jobs']}／{data['jobs']} |
| 额外领取事件／额外批准事件／额外工单 | 0／0／0 |

吞吐和延迟描述这次合成短时负载。提交吞吐包含幂等回读，处理吞吐包含受理与计算。压测逐项核对任务、工单、Outbox 及带请求关联标识的 Mock 收据。
"""
    readme = body + "\n[PostgreSQL 原始压测记录](docs/load-postgres.json)"
    resume_evidence = body + "\n**简历可用表述**\n\n> " + resume
    return readme, resume_evidence


def replace_evidence(path, body):
    original = path.read_text(encoding="utf-8")
    require(original.count(BEGIN) == original.count(END) == 1, f"Evidence markers invalid in {path.name}")
    start, marker, tail = original.partition(BEGIN)
    require(marker and END in tail, f"Evidence markers are out of order in {path.name}")
    _, _, rest = tail.partition(END)
    return f"{start}{BEGIN}\n\n{body.rstrip()}\n\n{END}{rest}"


def write_project_zip(destination):
    destination = destination.resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    entries = [ROOT / name for name in (
        "README.md", "Dockerfile", "docker-compose.yml", "alembic.ini", ".gitignore",
        ".dockerignore", "requirements.txt", "requirements-postgres.txt",
    )]
    for folder in (".github/workflows", "app", "config", "docs", "migrations", "scripts", "tests"):
        for path in (ROOT / folder).rglob("*"):
            if path.name == "identities.local.json" or path == ROOT / "docs/INTERVIEW.md":
                continue
            if path.is_file() and path.suffix in {".py", ".json", ".md", ".yml", ".yaml", ".mako"}:
                entries.append(path)
    with zipfile.ZipFile(destination, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(entries):
            require(path.is_file() and not path.is_symlink(), f"Missing or unsafe package entry {path.name}")
            relative = path.relative_to(ROOT)
            require(not any(part.startswith(".") and part != ".github" for part in relative.parts[1:]),
                    f"Unexpected hidden package file: {relative}")
            archive.write(path, f"process-reconciliation/{relative.as_posix()}")
    with zipfile.ZipFile(destination) as archive:
        require(archive.testzip() is None, "Archive failed checksum validation")
        require("process-reconciliation/docs/load-postgres.json" in archive.namelist(),
                "PostgreSQL result missing from archive")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--compose-version")
    parser.add_argument("--github-actions", action="store_true")
    parser.add_argument("--zip", dest="archive", type=Path)
    parser.add_argument("--resume-output", type=Path, help="Write standalone measured résumé evidence")
    parser.add_argument("--resume-file", type=Path, help="Refresh the evidence section in a standalone guide")
    options = parser.parse_args()
    try:
        raw = options.report.read_bytes()
        require(len(raw) <= 256_000, "Load report is too large")
        report = json.loads(raw)
        data = read_measurements(report)
        provenance = run_provenance(options, data)
        sidecars = [path.resolve() for path in (options.resume_output, options.resume_file) if path is not None]
        require(all(not path.is_relative_to(ROOT) for path in sidecars),
                "Keep standalone résumé files outside the project root")
        destinations = sidecars + ([options.archive.resolve()] if options.archive is not None else [])
        require(len(set(destinations)) == len(destinations), "Output paths must be distinct")
        readme_body, resume_evidence = markdown_sections(data, provenance)
        readme = ROOT / "README.md"
        rendered = {readme: replace_evidence(readme, readme_body)}
        if options.resume_file is not None:
            rendered[options.resume_file] = replace_evidence(options.resume_file, resume_evidence)
        if options.resume_output is not None:
            rendered[options.resume_output] = f"# 流程差异核验平台｜PostgreSQL 简历实测\n\n{resume_evidence}\n"
        report["verification"] = provenance
    except (KeyError, TypeError, ValueError, OSError) as exc:
        parser.exit(2, f"PostgreSQL result rejected: {exc}\n")
    (ROOT / "docs/load-postgres.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                                                  encoding="utf-8")
    for path, text in rendered.items():
        path.write_text(text, encoding="utf-8")
    if options.archive is not None:
        write_project_zip(options.archive)
    print("PostgreSQL measurements added to README.md and docs/load-postgres.json")


if __name__ == "__main__":
    main()
