"""新闻调度只读观测。用于解释迟到，不替代生产证据或任务验收。"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import re

from .development_budget import BEIJING
from .development_policy import DevelopmentError, require, timestamp
from .development_production import WORKFLOW


def scheduled_time(workflow: str, now: datetime) -> datetime:
    schedules = re.findall(r"""cron:\s*["'](\d+)\s+(\d+)\s+\*\s+\*\s+\*["']""", workflow)
    require(len(schedules) == 1, "生产计划不是单一每日时间，不能猜测证据截止时间")
    minute, hour = map(int, schedules[0])
    require(0 <= minute < 60 and 0 <= hour < 24, "生产计划时间无效")
    clock = datetime(2000, 1, 1, hour, minute, tzinfo=timezone.utc).astimezone(BEIJING)
    return now.astimezone(BEIJING).replace(hour=clock.hour, minute=clock.minute, second=0, microsecond=0)


def _local(value):
    try:
        return timestamp(value).astimezone(BEIJING) if isinstance(value, str) else None
    except (ValueError, OverflowError, DevelopmentError):
        return None


def feishu_step_end(client, run, report):
    # 只取本次有成功回执的飞书步骤时间，不能用整项通知结束时间、上次防重锁或工作流结论。
    push = (report or {}).get("feishu_push_status")
    if (not isinstance(push, dict) or push.get("status") not in {"sent", "sent_webhook"}
            or push.get("final_status") != "success"):
        return None
    endpoint = f"repos/{client.repo}/actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100"
    try:
        # 可选的步骤时钟只查一次，不消耗正式来源的网络重试预算。
        jobs = json.loads(client.gh("api", endpoint))["jobs"]
        steps = [step for job in jobs if job.get("name") == "notify" and job.get("run_id") == run["id"]
                 and job.get("run_attempt") == run["run_attempt"] and job.get("head_sha") == run["head_sha"]
                 for step in job.get("steps", []) if step.get("name") == "Push digest to Feishu"
                 and step.get("conclusion") == "success" and step.get("status") == "completed"]
        return _local(steps[0].get("completed_at")) if len(steps) == 1 else None
    except (DevelopmentError, OSError, ValueError, KeyError, TypeError, AttributeError):
        return None  # 可选遥测失败不妨碍修复。


def production_timing(scheduled: datetime, run: dict, *, health=None, report=None, client=None, observed_at=None) -> dict:
    """run 为当前最新的正式定时记录，health 与 report 只能来自已核对身份和摘要的同批产物。"""
    created = _local(run.get("created_at"))
    same_day = bool(created and created.date() == scheduled.date())
    early = same_day and created < scheduled
    available = bool(same_day and run.get("status") == "completed" and health and
                     health.get("date_bj") == scheduled.date().isoformat() and health.get("run"))
    current = same_day and (not early or available)
    started = notified = checked = archived = None
    ready = None
    target = scheduled.replace(hour=9, minute=30)
    parts = [f"计划{scheduled:%H:%M}"]
    if not run or (created and not current):
        status, label = "not_created", "GitHub 尚未创建今日任务"
    elif not created:
        status, label = "unknown", "未取得创建时间"
    else:
        parts.append(f"创建{created:%H:%M}")
        state = run.get("status")
        if state in {"in_progress", "completed"}:
            started = _local(run.get("run_started_at"))
            if started:
                parts.append(f"启动{started:%H:%M}")
        if state in {"requested", "queued", "waiting", "pending"}:
            status, label = "queued", "已创建，等待执行"
        elif state == "in_progress":
            status, label = "running", "正在生产"
        elif state != "completed" or health is None:
            status, label = "unknown", "自检结果待核对"
        elif health.get("date_bj") != scheduled.date().isoformat():
            status, label = "missing_self_check", "生产已结束，缺少今日有效自检"
        else:
            origin = health["run"]
            if client and origin.get("feishu_status") == "success":
                notified = feishu_step_end(client, run, report)
            checked = _local(health.get("generated_at_utc"))
            name = f"robtaxi-health-{run['id']}-{run['run_attempt']}"
            matches = [a for a in run.get("_artifacts", []) if a.get("name") == name and not a.get("expired")]
            if len(matches) == 1:
                archived = _local(matches[0].get("updated_at") or matches[0].get("created_at"))
            if checked and archived:
                ready = max(checked, archived) <= target
            if notified:
                parts.append(f"飞书推送{notified:%H:%M}")
            if checked:
                parts.append(f"自检{checked:%H:%M}")
            if origin.get("deploy_status") != "success" or origin.get("notify_expected") is False:
                status, label = "not_published", "未确认发布成功"
            elif health.get("overall_status") == "healthy":
                status, label = "healthy", "已发布，自检正常"
            elif health.get("overall_status") in {"warning", "error", "critical"}:
                status, label = "published_abnormal", "已发布，自检异常"
            else:
                status, label = "unknown", "自检结论待核对"
    # 只定位错过目标的阶段，不推测 GitHub 的内部原因。
    if current:
        for point, reason in ((created, "创建已晚于09:30"), (started, "启动已晚于09:30"),
                              (checked, "自检晚于09:30"), (archived, "归档晚于09:30")):
            if point and point > target:
                parts.append(reason)
                ready = False
                break
    if observed_at and observed_at >= target and status in {"not_created", "queued", "running", "missing_self_check"}:
        ready = False
    if early and available:
        parts.append("当日已有报告，早于计划，归属待核对")
        ready = None
    clocks = {"scheduled_at": scheduled, "observed_at": observed_at, "created_at": created if current else None,
              "started_at": started, "notified_at": notified, "self_check_at": checked, "archived_at": archived}
    return {"status": status, "report_available": available, "report_date": (health or {}).get("date_bj"),
            "schedule_relation": "before_plan_unconfirmed" if early else "same_day_candidate" if same_day else "unknown",
            "summary": "，".join([*parts, label]), "ready_by_0930": ready,
            "production_run_id": str(run["id"]) if current else None,
            "attempt": run["run_attempt"] if current else None,
            **{k: v.isoformat() if v else None for k, v in clocks.items()}}


def backfill_timing(client, run, health, report):
    """历史补读按当次生产代码查询旧计划，不能套用新时间。查询失败不影响原有补读。"""
    try:
        workflow = client.gh("api", f"repos/{client.repo}/contents/.github/workflows/{WORKFLOW}?ref={run['head_sha']}",
                             "-H", "Accept: application/vnd.github.raw+json")
        scheduled = scheduled_time(workflow, timestamp(run["created_at"]))
        return production_timing(scheduled, run, health=health, report=report, client=client)
    except (DevelopmentError, OSError, ValueError, KeyError, TypeError, AttributeError):
        return None
