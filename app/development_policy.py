"""无人值守研发的纯函数边界；模型输出不是授权，也不是验收证据。"""
from __future__ import annotations

import fnmatch
import hashlib
import json
import re
from datetime import datetime, timedelta
from pathlib import PurePosixPath
from zoneinfo import ZoneInfo

from .health_evidence import FETCH_COUNT_SOURCES

BJ = ZoneInfo("Asia/Shanghai")
SCHEMA = "robtaxi-execution-v1"
RISK_LEVELS = ("Low", "Medium", "High")


class DevelopmentError(RuntimeError):
    pass


def require(condition: bool, message: str) -> None:
    if not condition:
        raise DevelopmentError(message)


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def timestamp(value: str) -> datetime:
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(result.tzinfo is not None, "时间必须包含时区")
    return result


def periods(now: datetime) -> tuple[str, str]:
    require(now.tzinfo is not None, "当前时间必须包含时区")
    local = now.astimezone(BJ)
    return local.date().isoformat(), local.strftime("%Y-%m")


def validate_policy(policy: dict, legacy: dict | None = None) -> None:
    version = policy.get("schema_version")
    require(version in {"robtaxi-autonomy-policy-v2", "robtaxi-autonomy-policy-v3"}, "策略版本不支持")
    require(policy.get("executor") == "codex_scheduled", "研发执行器必须是 Codex 定时任务")
    require(policy.get("mode") in {"off", "shadow", "pilot", "active"}, "运行模式无效")
    require(not (legacy or {}).get("enabled") or policy["mode"] == "off", "旧单信源自动修复与新调度不能同时启用")
    require(type(policy.get("cloud_merge", False)) is bool, "交付开关必须是布尔值")
    if policy.get("cloud_merge"):
        require(version.endswith("v3") and policy.get("split_dispatch") is True, "云端交付必须采用分班预算")
    ceilings = {"monthly_extra_fen": 10000, "task_lease_seconds": 5400, "max_repair_attempts": 2}
    if version.endswith("v2"):
        ceilings.update(daily_tasks=1, daily_merges=1)
    else:
        require(policy.get("throughput") == "budgeted" and policy.get("daily_runtime_seconds") == 5400,
                "v3必须使用每日累计90分钟预算")
        require(policy.get("daily_tasks") is None and policy.get("daily_merges") is None,
                "v3不能混用固定数量配额")
        require(type(policy.get("automatic_source_verifiers", False)) is bool, "来源验收绑定开关无效")
    for key, ceiling in ceilings.items():
        require(type(policy.get(key)) is int and 0 < policy[key] <= ceiling, f"{key} 超过已授权上限")
    require(policy.get("scheduled_model") == "gpt-5.6-sol", "定时任务模型与已批准方案不一致")
    require(policy.get("scheduled_reasoning_effort") == "medium", "定时任务推理强度与已批准方案不一致")
    require(policy.get("branch_prefix") == "codex/development-", "自动研发分支前缀无效")
    require(policy.get("pull_request_label") == "codex-development", "自动研发 PR 标签无效")
    stops = set(policy.get("stop_conditions", []))
    budget_stop = "daily_budget_exhausted" if version.endswith("v3") else "daily_quota_exhausted"
    require({"network_unavailable", "authentication_failed", "task_lease_expired", budget_stop,
             "subscription_quota_exhausted", "reserved_decision", "release_freeze"}.issubset(stops),
            "停止条件不完整")
    # 首版没有额外付费通道的计量/预留提供者，不能仅改开关启用。
    require(policy.get("paid_channels_enabled") is False, "额外付费入口尚无可验证计量，必须关闭")
    for key, default, ceiling in (("network_recovery_seconds", 600, 600), ("ci_wait_seconds", 900, 900),
                                  ("ci_poll_seconds", 30, 60)):
        value = policy.get(key, default)
        require(type(value) is int and 0 < value <= ceiling, f"{key} 无效或超过上限")
    require(policy.get("network_recovery_delays", [30, 90, 180]) == [30, 90, 180], "恢复间隔与批准方案不一致")
    require(policy.get("queue_order", "priority_then_stage") == ("critical_then_priority_then_stage" if version.endswith("v3") else "priority_then_stage"), "任务排序不符合可信策略")
    registry = policy.get("production_verifiers", {})
    require(isinstance(registry, dict), "生产验收注册表无效")
    for number, registration in registry.items():
        require(str(number).isdigit() and isinstance(registration, dict), "生产验收注册项无效")
        require((registration.get("name") == "report_compat_v1" and str(number) == "69" and registration.get("kind") == "task")
                or (registration.get("name") == "source_health_v1" and registration.get("kind") == "source" and bool(registration.get("source_id"))),
                "未知或不完整的可信生产验收器")
        if "required_runs" in registration:
            require(type(registration["required_runs"]) is int and registration["required_runs"] >= (3 if str(number) in {"49", "52", "57", "58"} else 2),
                    "来源验收次数不能低于原标准")
    if policy["mode"] in {"pilot", "active"}:
        evidence = policy.get("activation_evidence", {})
        evidence_prefix = f"https://github.com/{policy.get('repository', '')}/"
        for key in ("scheduler_shadow", "network_ready", "normal_delivery", "billing_disabled"):
            value = evidence.get(key)
            require(isinstance(value, str) and value.startswith(evidence_prefix)
                    and ("/issues/" in value or "/actions/" in value), f"缺少正式启用证据：{key}")
        require(type(policy.get("pilot_issue")) is int, "缺少唯一试点 Issue")
        if policy["mode"] == "active":
            value = evidence.get("pilot_delivery")
            require(isinstance(value, str) and value.startswith(evidence_prefix)
                    and ("/issues/" in value or "/actions/" in value), "试点尚未通过真实交付验收")


def safe_path(path: str) -> bool:
    return isinstance(path, str) and bool(path) and not PurePosixPath(path).is_absolute() and ".." not in PurePosixPath(path).parts and "\\" not in path and not path.startswith(".git/")


def matches(path: str, patterns: list[str]) -> bool:
    return any(fnmatch.fnmatchcase(path, pattern) for pattern in patterns)


def validate_contract_fields(contract: dict) -> None:
    """仅检查执行说明的字段格式，不判定任务归属或路径权限。"""
    require(isinstance(contract, dict) and contract.get("schema_version") == SCHEMA, "执行说明版本不支持")
    require(type(contract.get("issue")) is int and contract["issue"] > 0, "必须关联正式 Issue")
    require(type(contract.get("version")) is int and contract["version"] > 0, "方案版本无效")
    require(isinstance(contract.get("base_sha"), str) and re.fullmatch(r"[0-9a-f]{40}", contract["base_sha"]),
            "缺少完整代码版本")
    for key in ("goal", "risk_reason"):
        require(isinstance(contract.get(key), str) and bool(contract[key].strip()), f"缺少 {key}")
    for key in ("acceptance", "allowed_paths", "relevant_paths", "tests", "rollback_conditions"):
        require(isinstance(contract.get(key), list) and bool(contract[key]) and all(isinstance(x, str) and x.strip() for x in contract[key]), f"缺少 {key}")
    require(contract.get("risk") in RISK_LEVELS, "风险等级无效")
    require(isinstance(contract.get("dependencies"), list) and all(type(x) is int and x > 0 for x in contract["dependencies"]), "依赖格式无效")
    require(isinstance(contract.get("reserved_decisions"), list), "缺少保留事项声明")
    production = contract.get("production", {})
    require(isinstance(production, dict) and production.get("kind") in ("none", "source", "task"), "缺少生产验收方式")
    require(isinstance(production.get("checks"), list) and bool(production["checks"]), "缺少生产验证/免观察理由")
    if "required_runs" in production:
        require(type(production["required_runs"]) is int and production["required_runs"] >= 1, "连续生产次数无效")
    if production["kind"] == "source":
        require(bool(production.get("source_id")), "源恢复必须指定 source_id")


def validate_contract(contract: dict, issue: int | None = None) -> None:
    validate_contract_fields(contract)
    require(issue is None or contract["issue"] == issue, "执行说明主任务不匹配")
    for path in contract["allowed_paths"] + contract["relevant_paths"]:
        require(safe_path(path), "执行说明包含越界路径")


def check_fresh(contract: dict, changed_paths: list[str]) -> None:
    require(not any(matches(path, contract["relevant_paths"] + contract["allowed_paths"]) for path in changed_paths), "相关代码已变化，需要重新规划")


def effective_risk(contract_risk: str, project_risk: str | None, paths: list[str], policy: dict,
                   *, priority: str, route: str) -> str:
    require(project_risk in RISK_LEVELS, "总盘风险缺失或无效")
    require(contract_risk in RISK_LEVELS, "合同风险等级无效")
    if priority == "P0" or route == "共同" or any(matches(path, policy["high_impact_paths"]) for path in paths):
        return "High"
    return max((project_risk, contract_risk), key=RISK_LEVELS.index)


def classify_change(contract: dict, paths: list[str], policy: dict, *, project_risk: str | None,
                    priority: str = "P2", route: str = "") -> str:
    require(bool(paths) and all(safe_path(path) for path in paths), "修改路径为空或越界")
    require(all(matches(path, contract["allowed_paths"]) for path in paths), "超出执行说明允许范围")
    require(not contract["reserved_decisions"], "涉及人类保留决策")
    require(not any(matches(path, policy["protected_paths"]) for path in paths), "修改授权、门禁或基线需要人工决策")
    return effective_risk(contract["risk"], project_risk, paths, policy, priority=priority, route=route)


def task_exclusion_reason(task: dict, policy: dict) -> str | None:
    """基础排除规则供派工和云端恢复预检查共用。"""
    if policy.get("schema_version") == "robtaxi-autonomy-policy-v3":
        if task.get("blocked_reason"):
            return task["blocked_reason"]
        if task.get("repair_attempts", 0) >= policy["max_repair_attempts"]:
            return "实际修复次数耗尽，需新证据复核"
    if task.get("state") != "OPEN":
        return "任务已关闭"
    if task.get("type") == "Epic":
        return "Epic不是可执行工程任务"
    if task.get("status") in {"观察中", "已完成", "已取消"}:
        return "处于观察或结束阶段"
    held = {policy["labels"]["paused"], policy["labels"]["human"], "robtaxi-health", "health-alert"}
    if held.intersection(task.get("labels", [])):
        return "暂停、人工保留或事故证据"
    if task.get("blockers"):
        return "存在未完成依赖"
    if task.get("assignees", 1) == 0:
        return "缺少负责人"
    if task.get("acceptance_clear") is False:
        return "缺少明确验收标准"
    if task.get("awaiting_production") and not task.get("delivery_recovery"):
        return task.get("exclusion_reason") or "已交付，等待生产验收"
    return task.get("exclusion_reason")


def select_tasks(tasks: list[dict], policy: dict) -> dict:
    candidates, planning, reviews, deliveries, excluded = [], [], [], [], []
    flexible = policy.get("schema_version") == "robtaxi-autonomy-policy-v3"
    if policy.get("mode") == "pilot":
        # 试点期间连规划批次也只允许唯一 Issue，避免高优先级普通队列挤占或越界执行。
        tasks = [task for task in tasks if task.get("number") == policy.get("pilot_issue")]
    target_order = {"本周": 0, "下周": 1, "本月": 2, "未来": 3, "持续": 4}
    for task in tasks:
        reason = task_exclusion_reason(task, policy)
        if reason:
            excluded.append({"issue": task["number"], "reason": reason})
            continue
        if task.get("replan_required") or task.get("stale") or task.get("repair_attempts", 0) >= policy["max_repair_attempts"]:
            planning.append(task)
            continue
        if any(task.get(k) for k in ("changes_requested", "ci_failed", "refresh_required", "retest_required")):
            candidates.append(task)
            continue
        if task.get("open_pr") and task.get("partial_dependencies"):
            deps = "、".join(f"#{n}" for n in task["partial_dependencies"])
            excluded.append({"issue": task["number"], "reason": f"草稿已保留，完整交付等待 {deps}"})
            continue
        if task.get("review_needed"):
            reviews.append(task)
            continue
        if task.get("open_pr"):
            blockers = [row["issue"] for row in task.get("pending_delivery_conflicts", []) if row["blocking"]]
            if flexible and blockers:
                numbers = "、#".join(str(number) for number in blockers)
                excluded.append({"issue": task["number"], "reason": f"PR 待交付，等待 #{numbers} 验收或实际差异证明独立"})
                continue
            deliveries.append(task)
            continue
        if task.get("delivery_recovery"):
            deliveries.append(task)
            continue
        if task.get("awaiting_production"):
            continue
        if task.get("blockers"):
            # 实际依赖未完成的任务不占用每日唯一任务额度。
            continue
        if not task.get("contract") or task.get("stale") or task.get("repair_attempts", 0) >= policy["max_repair_attempts"]:
            planning.append(task)
        elif task.get("status") in {"Inbox", "待办", "开发中", "待验证"}:
            candidates.append(task)
    urgent = lambda row: 0 if flexible and row.get("health_actionable") and row.get("health_severity") == "critical" else 1
    order = lambda row: (urgent(row), row.get("priority", "P3"), target_order.get(row.get("target"), 5), row["number"])
    candidates.sort(key=lambda row: (urgent(row), row.get("priority", "P3"), row.get("status") != "开发中", *order(row)[2:]))
    deliveries.sort(key=order)
    reviews.sort(key=order)
    def plan_order(task):
        if task.get("lane") == "product":
            return 0 if task.get("replan_cause") == "scope" else 1 if task.get("contract") else 2
        return 1

    planning.sort(key=lambda t: (t.get("priority", "P3"), plan_order(t), *order(t)[2:]))
    selected_task = candidates[0] if candidates else None
    delivery = deliveries[0] if deliveries else None
    queue = [(t, kind, stage) for stage, (kind, group) in enumerate(
        (("review", reviews), ("delivery", deliveries), ("execute", candidates), ("plan", planning))) for t in group]
    queue.sort(key=lambda row: (urgent(row[0]), row[0].get("lane") == "product" and row[1] == "plan",
                               row[0].get("priority", "P3"), row[2], plan_order(row[0]) if row[1] == "plan" else 0,
                               row[0].get("status") != "开发中" if row[1] == "execute" else False,
                               *order(row[0])[2:]))
    next_action = {"kind": queue[0][1], "issue": queue[0][0]["number"]} if queue else None
    return {"batch": (reviews + planning)[:1], "planning": planning[:1], "reviews": reviews[:1],
            "task": selected_task, "delivery": delivery, "next_action": next_action,
            "conflicting_running": [], "excluded": excluded,
            "queue": [{"issue": t["number"], "kind": kind, "priority": t.get("priority", "P3"),
                       "critical_first": urgent(t) == 0} for t, kind, _ in queue]}


def reserve(events: list[dict], policy: dict, now: datetime, kind: str, key: str, *, extra_fen: int | None = 0, channel: str = "subscription") -> dict:
    day, month = periods(now)
    require(kind in {"task", "merge"}, "无效预留类型")
    counted_events = {"reserve", "task_claimed"}
    require(not any(e.get("key") == key and e.get("event") in counted_events for e in events),
            "该动作已预留；不得重复调用，先恢复正式状态")
    require(channel == "subscription" and extra_fen == 0, "首版只允许无新增扣费的现有套餐入口")
    monthly = sum(e.get("extra_fen", 0) for e in events if e.get("event") in counted_events and e.get("month") == month)
    require(monthly + extra_fen <= policy["monthly_extra_fen"], "月度新增费用预算不足")
    if policy.get("schema_version") == "robtaxi-autonomy-policy-v3":
        from .development_lease import unfinished_runs
        active = [e for e in unfinished_runs(events) if timestamp(e["deadline"]) > now]
        require(len(active) == 1 and (timestamp(active[0]["deadline"]) - now).total_seconds() > 120,
                "缺少有效整轮预算或已进入收尾时间")
    else:
        limit = {"task": policy["daily_tasks"], "merge": policy["daily_merges"]}[kind]
        count = sum(e.get("event") in counted_events and e.get("day") == day and e.get("kind") == kind for e in events)
        require(count < limit, f"今天的 {kind} 额度已预留或消耗")
    return {"event": "reserve", "kind": kind, "key": key, "at": now.isoformat(), "day": day, "month": month, "extra_fen": extra_fen, "channel": channel}


def verify_review(review: dict, contract: dict, head_sha: str, base_sha: str) -> None:
    require(review.get("verdict") == "approve" and review.get("producer") == "codex-scheduled", "缺少 Codex 独立复核通过证据")
    require(review.get("head_sha") == head_sha and review.get("base_sha") == base_sha, "PR 或主分支变化，原复核失效")
    require(review.get("contract_digest") == digest(contract), "复核针对另一版执行说明")
    require(bool(review.get("evidence")), "复核缺少证据")


def production_status(contract: dict, merge_sha: str, runs: list[dict], *, progress=None) -> str:
    """输入须由 GitHub/正常生产产物适配器验证；不能接受模型自行勾选。"""
    if not merge_sha:
        return "awaiting_merge"
    count_source = FETCH_COUNT_SOURCES.get(contract.get("issue"))
    if count_source and (contract["production"]["kind"] != "source" or contract["production"].get("source_id") != count_source):
        return "observing"
    if contract["production"]["kind"] == "none":
        return "complete"
    # GitHub 的同一 run 重跑会更换 attempt；只采用最新一次产物。
    latest = {}
    for run in runs:
        previous = latest.get(run["id"])
        if previous is None or run.get("attempt", 0) > previous.get("attempt", 0):
            latest[run["id"]] = run
    successes = 0
    last_day = None
    credited = []
    # 旧的纯次数合同继续按运行计。正式日检证据及已知按日观察任务按北京时间去重。
    daily = (contract.get("issue") in {49, 52, 57, 58, 190}
             or contract["production"].get("unit") == "day" or any("observation_day" in r for r in latest.values()))
    for run in sorted(latest.values(), key=lambda row: (timestamp(row["created_at"]), str(row["id"]))):
        if run.get("event") != "schedule":
            continue
        if not run.get("contains_merge"):
            if contract["production"]["kind"] == "source":
                successes = 0
            continue
        source = contract["production"].get("source_id")
        if not run.get("artifacts_complete") or (source and source not in run.get("sources_executed", [])):
            successes = 0
            continue
        if count_source:
            count = run.get("fetched_items")
            if type(count) is not int or count < 0:
                successes = 0
                continue
            if count == 0:
                return "requeue"
        if run.get("acceptance_passed") is not True:
            return "requeue"
        day = periods(timestamp(run["created_at"]))[0]
        if daily and run.get("observation_day", day) != day:
            successes = 0
            continue
        if successes == 0:
            credited.clear()
        if not daily or not successes or last_day != day:
            successes += 1
            credited.append([run["id"],run.get("attempt",1),day])
        last_day = day
    from .health_history import required_recovery_runs
    if contract["production"]["kind"] == "source":
        required = required_recovery_runs(contract.get("issue"), minimum=int(contract["production"].get("required_runs", 2)))
    else:
        required = max(1, int(contract["production"].get("required_runs", 1)))
    if progress is not None:
        progress.update(required=required, successes=successes, remaining=max(0,required-successes),
                        credited=credited if successes else [])
    return "complete" if successes >= required else "observing"


def heartbeat_transition(events: list[dict], now: datetime, hours: int = 36) -> dict | None:
    beats = [e for e in events if e.get("event") == "heartbeat" and e.get("success") is True]
    last = max((timestamp(e["at"]) for e in beats), default=None)
    require(last is None or last <= now + timedelta(minutes=5), "心跳时间在未来，证据无效")
    stale = last is None or now - last > timedelta(hours=hours)
    notifications = [e for e in events if e.get("event") == "heartbeat_status"]
    previous = notifications[-1].get("status") if notifications else "healthy"
    current = "stale" if stale else "healthy"
    return {"event": "heartbeat_status", "status": current, "at": now.isoformat(), "last_success": last.isoformat() if last else None} if current != previous else None


def rollback_decision(contract: dict, evidence: dict) -> dict:
    """回退前证据判定；不允许把模型的建议直接当作触发条件。"""
    require(evidence.get("verified") is True, "回退证据未验证")
    triggered = set(evidence.get("triggered_conditions", []))
    require(bool(triggered) and triggered.issubset(set(contract["rollback_conditions"])), "回退条件未触发或不在原方案内")
    safe = (evidence.get("accepted_previous_sha") and evidence.get("merge_sha")
            and evidence.get("conflict_free") is True and evidence.get("dependent_changes") == []
            and evidence.get("revert_tests_passed") is True)
    return {"action": "revert_pr" if safe else "freeze_release", "conditions": sorted(triggered),
            "merge_sha": evidence.get("merge_sha"), "accepted_previous_sha": evidence.get("accepted_previous_sha")}
