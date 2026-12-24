"""区分 Agent 技术执行、业务产出和黄金事件覆盖告警。"""

from __future__ import annotations

from typing import Any


def derive_agent_status(run_status: str, verified_event_count: int, coverage_audit_status: str) -> dict[str, str]:
    """保留兼容 status，同时给出不能被 success_empty 掩盖的业务状态。"""
    run_status = str(run_status or "failed")
    if run_status in {"success", "success_empty"}:
        technical_status = "success"
    elif run_status in {"partial_budget", "degraded"}:
        technical_status = "degraded"
    else:
        technical_status = "failed"

    if int(verified_event_count) > 0:
        business_status = "success"
    elif coverage_audit_status == "completed":
        business_status = "empty_audited"
    else:
        business_status = "empty_uncovered"
    return {
        "technical_status": technical_status,
        "business_status": business_status,
        "coverage_audit_status": str(coverage_audit_status),
    }


def evaluate_common_miss_alert(event_id: str, route_results: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """用独立黄金事件/Sentinel 判断单路 warning 与多路共同漏报 critical。"""
    missing_routes = sorted(route for route, result in route_results.items() if not bool(result.get("kept")))
    if len(missing_routes) >= 2:
        severity = "critical"
    elif len(missing_routes) == 1:
        severity = "warning"
    else:
        severity = "none"
    return {
        "event_id": str(event_id),
        "severity": severity,
        "missing_routes": missing_routes,
        "missing_route_count": len(missing_routes),
        "coverage_audit_status": "completed",
    }


def verify_run_status(*, run: dict, repository: str, jobs: list[dict], agent_root, report_path,
                      health: dict, markdown: str) -> bool | None:
    """只核查同批产物是否一致。调用者另行验证正式工作流、合并版本和归档身份。"""
    from datetime import date
    import hashlib
    import json
    from .handoff import validate_manifest
    from app.health_evidence import matches_production
    from app.self_check import SEVERITY_ORDER, render_health_markdown

    try:
        if run["event"] != "schedule" or run["head_branch"] != "main":
            return None
        raw = report_path.read_bytes()
        if not matches_production(health, run, repository, hashlib.sha256(raw).hexdigest()):
            return None
        report = json.loads(raw)
        day = health["date_bj"]
        if date.fromisoformat(day).isoformat() != day or day != report["collection_date"] or not validate_manifest(
                agent_root, day, run["head_sha"], str(run["id"]))[0]:
            return None
        agent = json.loads((agent_root / day / "agent_run_report.json").read_text())
        proof, info = report["agent_status_evidence"], health["run"]
        for key in ("github_run_id", "github_run_attempt", "commit_sha"):
            if proof[key] != info[key]:
                return None
        if proof["run_date"] != day or not agent["agent_run_id"] or any(
                proof[k] != agent[k] for k in ("agent_run_id", "technical_status", "business_status",
                                              "coverage_audit_status", "verified_event_count")):
            return None
        if (str(agent["workflow_run_id"]) != str(run["id"]) or agent["commit"] != run["head_sha"]
                or agent.get("github_run_attempt", info["github_run_attempt"]) != info["github_run_attempt"]):
            return None
        expected = ["build", "deploy", "notify"]
        status = {}
        for name in expected:
            rows = [j for j in jobs if j.get("name") == name]
            if len(rows) != 1 or rows[0]["status"] != "completed":
                return None
            job = rows[0]
            if (job["run_id"], job["run_attempt"], job["head_sha"]) != (run["id"], run["run_attempt"], run["head_sha"]):
                return None
            status[name + ("_job_status" if name == "notify" else "_status")] = job["conclusion"]
            if name == "build":
                tests = [s["conclusion"] for s in job["steps"] if s.get("name") == "Run tests"]
                if len(tests) != 1:
                    return None
                status["test_status"] = tests[0]
        if info["notify_expected"] is not True:
            return None
        for channel in ("feishu", "wecom"):
            value = report[channel + "_push_status"]["final_status"]
            if value not in {"success", "already_sent", "failed"}:
                return None
            status[channel + "_status"] = value
        if any(info[k] != v for k, v in status.items()):
            return False
        if not all(status[k] in {"success", "failure", "cancelled", "timed_out", "skipped"}
                   for k in ("build_status", "test_status", "deploy_status", "notify_job_status")):
            return None
        delivery = "success" if all(v in {"success", "already_sent"} for v in status.values()) else "failed"
        severity = max((f["severity"] for f in health["findings"]), key=SEVERITY_ORDER.__getitem__, default="healthy")
        business = agent["business_status"]
        count = agent["verified_event_count"]
        if type(count) is not int or count < 0 or business not in {
            "empty_covered", "empty_audited", "empty_uncovered", "failed", "success"
        } or (business == "success") != (count > 0):
            return None
        rows = (agent_root / day / "agent_events.jsonl").read_text(encoding="utf-8").splitlines()
        events = [json.loads(row) for row in rows if row.strip()]
        if count != len(events) or any(
                not isinstance(event, dict) or event.get("agent_run_id") != agent["agent_run_id"]
                or event.get("verification_status") not in {"verified_primary", "verified_two_media"}
                for event in events):
            return None
        if business == "success" and agent["technical_status"] not in {"success", "degraded", "partial_budget"}:
            return None
        if business in {"empty_covered", "empty_audited"}:
            if agent["coverage_audit_status"] != "completed" or agent["technical_status"] not in {"success", "success_empty"}:
                return None
            business = "empty_audited"
        return (health["health_status"] == health["overall_status"] == severity
                and health["business_status"] == business and health["delivery_status"] == delivery
                and health["coverage_audit_status"] == agent["coverage_audit_status"]
                and health["agent_technical_status"] == agent["technical_status"]
                and markdown == render_health_markdown(health))
    except (OSError, KeyError, TypeError, AttributeError, ValueError):
        return None
