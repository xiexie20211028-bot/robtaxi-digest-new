"""Codex 故障修复的确定性健康状态机。

本模块不访问 GitHub，也不执行修复。它只把可信的运行产物与上一次
正式状态归一为可审计的行动清单，由 Codex 按项目治理规则执行。
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

from .common import read_json, write_json
from .development_policy import digest
from .health_evidence import FETCH_COUNT_SOURCES, fetched_items, usable_health_report
from .health_issue import build_incidents
from .health_history import canonical_history, counts, make_observation, required_recovery_runs


SCHEMA_VERSION = "robtaxi-health-loop-v1"
EXTERNAL_REASON_CODES = {
    "access_forbidden",
    "captcha_required",
    "dns_error",
    "rate_limited",
    "ssl_error",
    "timeout",
    "connection_error",
    "service_unavailable",
    "site_unavailable",
    "http_429",
}
RESERVED_REASONS = {
    "search_api_missing_key", "missing_api_key", "invalid_api_key", "missing_secret",
    "authentication_failed", "permission_denied", "insufficient_permissions", "account_disabled",
    "token_expired", "production_route_change", "route_switch", "domestic_industry_agent_rollback",
    "quota_exceeded", "payment_required",
}


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[dict[str, Any]]:
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def incident_key(*, source_id: str, reason_code: str, check_id: str) -> str:
    """返回可读且稳定的闭环事件主键。"""
    source = source_id.strip().lower()
    reason = reason_code.strip().lower() or "unknown"
    if source:
        return f"source:{source}:{reason}"
    return f"check:{check_id.strip().lower() or 'health'}:{reason}"


def _risk_for(source_id: str, reason_code: str) -> str:
    if not source_id:
        return "High"
    if reason_code in EXTERNAL_REASON_CODES:
        return "Low"
    return "Medium"


def _source_participated(run_report: dict[str, Any], source_id: str) -> bool:
    if not source_id:
        return False
    for row in _as_list(run_report.get("source_stats")):
        if str(row.get("source_id", "")) != source_id:
            continue
        # source_stats 中出现该来源代表本轮已尝试；空白状态不能作为证据。
        status = str(row.get("status", "")).strip()
        return bool(status) and status not in {"skipped", "not_run", "unavailable"}
    return False


def _valid_recovery_run(health: dict[str, Any], run_report: dict[str, Any], record: dict[str, Any]) -> bool:
    run = _as_dict(health.get("run"))
    source_report = _as_dict(health.get("source_report"))
    if str(run.get("event_name", "")) != "schedule":
        return False
    if not bool(source_report.get("available", False)):
        return False
    if not bool(record.get("merged_commit_reachable", False)):
        return False
    return _source_participated(run_report, str(record.get("source_id", "")))


def _review_events(review: dict[str, Any]) -> list[dict[str, Any]]:
    """仅把明确业务异常转为 High 风险事件，避免未达转正门槛制造噪声。"""
    daily = _as_dict(review.get("daily"))
    gate = _as_dict(review.get("gate"))
    metrics = _as_dict(gate.get("metrics"))
    checks = _as_dict(gate.get("automatic_checks"))
    events: list[dict[str, Any]] = []
    if str(daily.get("business_status", "")) == "empty_uncovered":
        events.append(
            {
                "incident_key": "review:business_empty_uncovered",
                "category": "recall",
                "subject": "Agent-first",
                "reason_code": "business_empty_uncovered",
                "severity": "critical",
                "risk": "High",
                "summary": "Agent 技术运行成功但业务覆盖审计未通过",
            }
        )
    if int(metrics.get("truth_important", 0) or 0) > 0 and not bool(checks.get("important_recall", True)):
        events.append(
            {
                "incident_key": "review:important_recall_below_threshold",
                "category": "recall",
                "subject": "multi-route",
                "reason_code": "important_recall_below_threshold",
                "severity": "critical",
                "risk": "High",
                "summary": "独立复盘显示重要事件召回率未达门槛",
            }
        )
    return events


def _action_signature(row: dict[str, Any]) -> tuple[Any, ...]:
    """只比较需要通知或人工动作的状态，忽略每次运行都会变化的计数。"""
    return (
        row.get("incident_key"),
        row.get("action"),
        row.get("severity"),
        row.get("engineering_issue"),
        row.get("reopen", False),
        row.get("recovery_count", 0),
        row.get("risk"),
    )


def action_fingerprint(row: dict[str, Any]) -> str:
    """生成不受摘要等外部文本影响的幂等动作指纹。"""
    payload = {
        "incident_key": str(row.get("incident_key", "")),
        "action": str(row.get("action", "")),
        "severity": str(row.get("severity", "")),
        "engineering_issue": row.get("engineering_issue"),
        "reopen": bool(row.get("reopen", False)),
        "recovery_count": int(row.get("recovery_count", 0) or 0),
        "last_run_id": str(row.get("last_run_id", "")),
    }
    encoded = json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:20]


def evaluate_health_loop(
    health: dict[str, Any],
    *,
    previous_state: dict[str, Any] | None = None,
    run_report: dict[str, Any] | None = None,
    review: dict[str, Any] | None = None,
    review_binding: dict[str, Any] | None = None,
    state_origin: str = "local_cache",
) -> dict[str, Any]:
    """把一次运行及历史状态转换为无副作用的行动清单。"""
    previous = _as_dict(previous_state or {})
    independent = previous.get("fault_lane") is True
    previous_incidents = _as_dict(previous.get("incidents"))
    previous_actions = {
        str(row.get("incident_key", "")): row
        for row in _as_list(previous.get("actions"))
        if row.get("incident_key")
    }
    report = _as_dict(run_report or {})
    run = _as_dict(health.get("run"))
    run_id = str(run.get("github_run_id", ""))
    run_evidence = {
        "run_id": run_id,
        "attempt": int(run.get("github_run_attempt", 1)),
        "event_name": str(run.get("event_name", "")),
        "commit_sha": str(run.get("commit_sha", "")),
        "health_report_available": bool(_as_dict(health.get("source_report")).get("available", False)),
        "health_report_valid": usable_health_report(health),
        "review_available": bool(review),
    }
    active: dict[str, dict[str, Any]] = {}
    actions: list[dict[str, Any]] = []
    observations: list[dict[str, Any]] = []

    for incident in build_incidents(health):
        source_id = str(incident.get("source_id", ""))
        reason_code = str(incident.get("reason_code", ""))
        check_id = str(incident.get("check_id", ""))
        key = incident_key(source_id=source_id, reason_code=reason_code, check_id=check_id)
        old = _as_dict(previous_incidents.get(key))
        severity = str(incident.get("severity", "warning"))
        participated = bool(source_id) and (run_report is None or _source_participated(report, source_id))
        observation = make_observation(health, key=key, source=source_id, reason=reason_code,
                                       result="failed", severity=severity, participated=participated)
        if FETCH_COUNT_SOURCES.get(old.get("engineering_issue")) == source_id:
            observation["fetched_items"] = fetched_items(report, source_id)
        history = canonical_history([*_as_list(old.get("observations")), observation], as_of_run=run_id)
        calculated = counts(history)
        occurrence_count = calculated["occurrence_count"]
        if not old.get("observations") and old.get("occurrence_count"):
            # 兼容旧缓存；正式历史存在后只从逐run证据重算，不用累计值倒填历史。
            occurrence_count = int(old["occurrence_count"]) + int(old.get("last_run_id") != run_id and observation["valid"])
        observations.append(observation)
        external = reason_code.lower() in EXTERNAL_REASON_CODES
        engineering_issue = old.get("engineering_issue")
        needs_task = severity in {"critical", "error"} or calculated["consecutive_failures"] >= 2
        reopen = bool(engineering_issue) and str(old.get("lifecycle", "")) in {"observing", "closed"}
        if (not observation["valid"] or reason_code.lower() in RESERVED_REASONS
                or check_id.lower() in RESERVED_REASONS):
            action = "needs_approval"
        elif external:
            action = "no_code_change"
        elif needs_task and engineering_issue and reopen:
            # 合并后的观察期再次出现同一异常：复用原工程任务并回到开发。
            action = "create_task"
        elif needs_task and engineering_issue:
            # 工程任务已经在处理，继续保存证据但不要每天重复创建/通知。
            action = "observe"
        elif needs_task:
            action = "create_task"
        else:
            action = "observe"
        observing_delivery = (engineering_issue in FETCH_COUNT_SOURCES or independent) and old.get("lifecycle") == "observing"
        if observing_delivery and action not in {"needs_approval", "no_code_change"}:
            # 原始生产报告与合并版本由研发验收核验，再决定是否退修。
            action, reopen = "observe", False
        active[key] = {
            "incident_key": key,
            "category": "source" if source_id else "delivery",
            "source_id": source_id,
            "subject": source_id or check_id,
            "reason_code": reason_code,
            "check_id": check_id,
            "severity": severity,
            "risk": _risk_for(source_id, reason_code),
            "occurrence_count": occurrence_count,
            "consecutive_failures": calculated["consecutive_failures"],
            "observations": history,
            "last_run_id": run_id,
            "engineering_issue": engineering_issue,
            "merged_commit": old.get("merged_commit", ""),
            "merged_commit_reachable": bool(old.get("merged_commit_reachable", False)),
            "merge_evidence": _as_dict(old.get("merge_evidence")),
            "source_run_evidence": {
                **run_evidence,
                "source_participated": _source_participated(report, source_id),
            },
            "lifecycle": "observing" if observing_delivery else "open",
            "recovery_count": 0,
            "autofix_eligible": False,
            "autofix_block_reason": "阶段A只登记和验证，不自动修复代码",
        }
        actions.append(
            {
                "action": action,
                **active[key],
                "reopen": reopen,
                "summary": str(incident.get("summary", "")),
            }
        )

    # 只有没有同一事件、且运行证据完整时，才计算合并后的恢复次数。
    for key, value in previous_incidents.items():
        if key in active:
            continue
        old = _as_dict(value)
        active[str(key)] = dict(old)
        source = str(old.get("source_id", ""))
        if (independent and key.startswith("check:") and not old.get("engineering_issue")
                and old.get("consecutive_failures") and health.get("overall_status") == "healthy"):
            # 明确健康的一轮可打断普通告警连发，但不能用来关闭已开工的修复单。
            observation = make_observation(health, key=key, source="", reason=old.get("reason_code", ""),
                                           result="healthy", severity="healthy")
            observations.append(observation)
            history = canonical_history([*_as_list(old.get("observations")), observation], as_of_run=run_id)
            active[key].update({**counts(history), "observations": history, "last_run_id": run_id})
            continue
        if not source or not _source_participated(report, source):
            continue
        source_stat = next((r for r in _as_list(report.get("source_stats")) if r.get("source_id") == source), {})
        healthy = source_stat.get("status") in {"ok", "success", "healthy"}
        observation = make_observation(health, key=str(key), source=source, reason=str(old.get("reason_code", "")),
                                       result="healthy" if healthy else "unknown", severity="healthy", participated=True)
        if old.get("engineering_issue") in FETCH_COUNT_SOURCES or (independent and old.get("engineering_issue")):
            # 巡检只保存本轮事实；生产验收会核对交付身份和连续两份原始报告。
            observation["fetched_items"] = fetched_items(report, source)
            observations.append(observation)
            active[str(key)].update(last_run_id=run_id, recovery_count=0,
                                   observations=canonical_history([*_as_list(old.get("observations")), observation], as_of_run=run_id))
            continue
        recovery_eligible = observation["valid"] and healthy and bool(old.get("engineering_issue")) and _valid_recovery_run(health, report, old)
        if recovery_eligible:
            observation["recovery_merge_sha"] = str(old.get("merged_commit", ""))
        observations.append(observation)
        history = canonical_history([*_as_list(old.get("observations")), observation], as_of_run=run_id)
        active[str(key)].update({**counts(history), "observations": history, "last_run_id": run_id})
        if old.get("lifecycle") == "closed":
            # 已验收且未复发只记录观察；不能每天再次关闭并卡住正式同步。
            active[str(key)]["recovery_count"] = int(old.get("recovery_count", 0))
            continue
        if not recovery_eligible:
            active[str(key)]["recovery_count"] = int(old.get("recovery_count", 0))
            continue
        if old.get("observations"):
            recovery_count = counts([r for r in history if r.get("recovery_merge_sha") == str(old.get("merged_commit", ""))
                                     or r["result"] == "failed"])["recovery_count"]
        else:
            recovery_count = int(old.get("recovery_count", 0) or 0) + int(str(old.get("last_run_id")) != run_id)
        required = required_recovery_runs(old.get("engineering_issue"), minimum=int(old.get("required_recovery_runs", 2)))
        next_record = {
            **old,
            "category": "source",
            "observations": history,
            "required_recovery_runs": required,
            "recovery_count": recovery_count,
            "last_run_id": run_id,
            "lifecycle": "observing" if recovery_count < required else "closed",
            "source_run_evidence": {
                **run_evidence,
                "source_participated": _source_participated(report, str(old.get("source_id", ""))),
            },
        }
        active[str(key)] = next_record
        actions.append(
            {
                "action": "close" if recovery_count >= required else "verify",
                **next_record,
                "summary": "合并后正常定时运行未再发现该事件",
            }
        )

    binding = _as_dict(review_binding)
    if review and binding:
        if (binding.get("status") not in {"matched", "invalid"}
                or binding.get("production_run_id") != run_id
                or binding.get("production_attempt") != run_evidence["attempt"]
                or binding.get("production_sha") != run_evidence["commit_sha"]
                or binding.get("date") != health.get("date_bj")
                or binding.get("date") != _as_dict(review.get("daily")).get("date")
                or not str(binding.get("review_run_id", "")).isdigit()
                or type(binding.get("attempt")) is not int or binding["attempt"] < 1
                or (binding.get("status") == "matched") != (_as_dict(review.get("daily")).get("valid_statistical_day") is True)
                or binding.get("sha256") != digest(review)):
            raise ValueError("复盘身份与本次生产或评审产物不一致")
    review_events = {e["incident_key"]: e for e in _review_events(_as_dict(review or {}))}
    withdrawn = set()
    if binding:
        for key, old in previous_incidents.items():
            if not key.startswith("review:") or key in review_events:
                continue
            same_run = [r for r in _as_list(old.get("observations")) if r.get("run_id") == run_id
                        and r.get("review_run_id")]
            if same_run:
                # 新评审未再报告旧结论。没有明确的成功证明，记修订为未知，不能计恢复。
                # 撤回本身没有严重级别。沿用 schema 的未知提示级别，避免受较新修订的级别影响。
                review_events[key] = {"incident_key": key, "reason_code": key.removeprefix("review:"),
                                      "severity": "warning"}
                withdrawn.add(key)
    for key, event in review_events.items():
        old = _as_dict(previous_incidents.get(key))
        observation = make_observation(health, key=key, source="", reason=str(event["reason_code"]),
                                       result="unknown" if key in withdrawn else "failed", severity=str(event["severity"]))
        if binding:
            observation.update(review_run_id=binding["review_run_id"], review_sha256=binding["sha256"],
                               review_attempt=binding["attempt"])
        observation["valid"] = bool(key not in withdrawn and observation["valid"] and binding.get("status") == "matched"
                                    and _as_dict(review.get("daily")).get("valid_statistical_day") is True)
        observations.append(observation)
        history = canonical_history([*_as_list(old.get("observations")), observation], as_of_run=run_id)
        selected = next(row for row in history if row["run_id"] == run_id)
        if selected != observation:
            # 旧复盘迟到或原记录有更完整绑定，继续使用正式历史中的较新结论。
            active[key] = old
            continue
        occurrence_count = counts(history)["occurrence_count"]
        if key in withdrawn:
            active[key] = {**old, **counts(history), "observations": history, "last_run_id": run_id}
            continue
        record = {
            **event,
            "occurrence_count": occurrence_count,
            "observations": history,
            "last_run_id": run_id,
            "engineering_issue": old.get("engineering_issue"),
            "recovery_count": 0,
            "autofix_eligible": False,
            "autofix_block_reason": "业务质量问题必须人工批准",
        }
        active[key] = record
        actions.append({"action": "needs_approval", **record})

    for row in actions:
        row["action_fingerprint"] = action_fingerprint(row)
        key = str(row.get("incident_key", ""))
        if key in active:
            active[key]["action_fingerprint"] = row["action_fingerprint"]

    changed_actions = [
        row
        for row in actions
        if _action_signature(row) != _action_signature(_as_dict(previous_actions.get(str(row.get("incident_key", "")))))
    ]
    return {
        "schema_version": SCHEMA_VERSION,
        "fault_lane": independent,
        "run_id": run_id,
        "date_bj": str(health.get("date_bj", "")),
        "state_origin": state_origin,
        "run_evidence": run_evidence,
        "observations": observations,
        "incidents": active,
        "actions": actions,
        "changed_actions": changed_actions,
        "changed": bool(changed_actions),
    }


def render_daily_report(state: dict[str, Any]) -> str:
    action_rows = _as_list(state.get("changed_actions"))
    groups = {
        "新发现": [row for row in action_rows if row["action"] == "create_task"],
        "跟踪中": [row for row in action_rows if row["action"] == "observe"],
        "已上线但等待验证": [row for row in action_rows if row["action"] == "verify"],
        "已恢复": [row for row in action_rows if row["action"] == "close"],
        "需要你批准": [row for row in action_rows if row["action"] == "needs_approval"],
        "无需代码修复": [row for row in action_rows if row["action"] == "no_code_change"],
    }
    lines = ["# Robotaxi 每日盯梢", "", f"- 统计日期：{state['date_bj']}"]
    lines.append("- 今日结论：" + ("存在需要处理的状态变化" if state["changed"] else "无状态变化"))
    for heading, rows in groups.items():
        if not rows:
            continue
        lines.extend(["", f"## {heading}", ""])
        for row in rows:
            lines.append(f"- {row.get('subject', '')} · {row.get('reason_code', '')}：{row.get('summary', '')}")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="生成 WorkBuddy 健康闭环行动清单")
    parser.add_argument("--health-report", required=True)
    parser.add_argument("--state", default="")
    parser.add_argument("--run-report", default="")
    parser.add_argument("--review-report", default="")
    parser.add_argument(
        "--state-origin",
        choices=("local_cache", "github_reconstructed"),
        default="local_cache",
    )
    parser.add_argument("--state-out", required=True)
    parser.add_argument("--report-out", required=True)
    args = parser.parse_args()
    health = read_json(Path(args.health_report))
    previous = read_json(Path(args.state)) if args.state and Path(args.state).exists() else {}
    run_report = read_json(Path(args.run_report)) if args.run_report and Path(args.run_report).exists() else {}
    review = read_json(Path(args.review_report)) if args.review_report and Path(args.review_report).exists() else {}
    state = evaluate_health_loop(
        health,
        previous_state=previous,
        run_report=run_report,
        review=review,
        state_origin=args.state_origin,
    )
    write_json(Path(args.state_out), state)
    Path(args.report_out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.report_out).write_text(render_daily_report(state), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
