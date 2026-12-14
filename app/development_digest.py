"""两个定时入口共用的研发进度与去重日报。只读取正式记录。"""
from __future__ import annotations

from datetime import datetime, timedelta

from .development_budget import BEIJING, SLOTS as WINDOWS
from .development_policy import DevelopmentError, digest, timestamp


LANES = {"fault": "故障修复", "product": "需求开发"}
SLOTS = dict(sorted((f"{h:02d}:{m:02d}", lane) for lane, periods in WINDOWS.items() for h, m, _ in periods))


def _schedule_records(events: list[dict], now: datetime):
    """登记时段决定启用时间。只有时段、运行、报告、收尾和租约相符才算调度成功。"""
    by_run, starts = {}, {}
    first = None
    for event in events:
        if event.get("run_id"):
            by_run.setdefault(event["run_id"], []).append(event)
        if (event.get("event") != "run_started" or event.get("trigger") != "schedule"
                or not event.get("run_id") or event.get("one_off_test_at") or event.get("lane") not in LANES):
            continue
        try:
            lane = event["lane"]
            at = timestamp(event["at"]).astimezone(BEIJING)
            for hour, minute, length in WINDOWS[lane]:
                start = at.replace(hour=hour, minute=minute, second=0, microsecond=0)
                end = start + timedelta(minutes=length)
                if (start <= at <= now and at < timestamp(event["deadline"]) <= end
                        and event["slot"] == start.strftime("%H:%M")):
                    starts.setdefault(start, []).append(event)
                    first = min(first or at, at)
        except (DevelopmentError, KeyError, TypeError, ValueError, AttributeError):
            continue
    successes = {}
    for start, rows in starts.items():
        try:
            run, = rows
            history = by_run[run["run_id"]]
            report, = (e["result"] for e in history if e.get("event") == "run_outcome")
            finish, = (e for e in history if e.get("event") == "run_finished")
            released = {e["claim_key"] for e in history if e.get("event") == "task_released"}
            if (any(e.get("event") == "run_expired" or (e.get("event") == "task_claimed"
                    and e.get("key") not in released) for e in history)
                    or report["run_id"] != run["run_id"] or report["trigger"] != "schedule"
                    or (report["day"], report["slot"], report["lane"]) != (start.date().isoformat(), run["slot"], run["lane"])
                    or report["started_at"] != run["at"] or report["execution_outcome"] != finish["outcome"]
                    or finish["outcome"] not in {"progress", "waiting_production", "needs_approval", "no_eligible_task"}
                    or timestamp(finish["at"]) > now
                    or not timestamp(run["at"]) <= timestamp(report["finished_at"]) <= timestamp(finish["at"])
                    < timestamp(run["deadline"])):
                continue
            successes[start] = (run["run_id"], run["lane"], timestamp(finish["at"]))
        except (DevelopmentError, KeyError, TypeError, ValueError, AttributeError):
            continue
    return first, successes


def split_heartbeat_transition(events: list[dict], now: datetime, hours: int = 36) -> dict | None:
    """分别检查定时运行是否正常收尾，绝不代替自检、生产恢复或业务验收。"""
    first, successes = _schedule_records(events, now)
    if first is None:
        return None
    confirmed = {lane: max((at for _, key, at in successes.values() if key == lane), default=None)
                 for lane in LANES}
    stale = [lane for lane, at in confirmed.items() if now - (at or first) > timedelta(hours=hours)]
    previous = next((e["stale_lanes"] for e in reversed(events) if e.get("event") == "heartbeat_status"
                     and e.get("scope") == "split_schedule"), [])
    if stale == previous:
        return None
    return {"event": "heartbeat_status", "scope": "split_schedule", "hours": hours, "at": now.isoformat(),
            "status": "stale" if stale else "healthy", "stale_lanes": stale,
            "recovered_lanes": [lane for lane in previous if lane not in stale],
            "last_success": {lane: at.isoformat() if at else None for lane, at in confirmed.items()},
            "key": "schedule-status:" + digest([now.isoformat(), stale])}


def schedule_streak(events: list[dict], now: datetime) -> dict:
    """倒查最近七个已经结束的计划时段，漏一场就中断，不用七条任意成功记录替代。"""
    local = now.astimezone(BEIJING)
    slots = []
    for offset in range(4):
        day = local - timedelta(days=offset)
        for periods in WINDOWS.values():
            for hour, minute, minutes in periods:
                start = day.replace(hour=hour, minute=minute, second=0, microsecond=0)
                if start + timedelta(minutes=minutes) <= local:
                    slots.append(start)
    expected = sorted(slots, reverse=True)[:7]
    _, confirmed = _schedule_records(events, now)
    successes = []
    for start in expected:
        if start not in confirmed:
            break
        successes.append(confirmed[start][0])
    return {"as_of": expected[0].strftime("%Y-%m-%d %H:%M"), "count": len(successes),
            "run_ids": successes[::-1]}


def scheduled_results(events: list[dict]) -> list[dict]:
    return [e["result"] for e in events if e.get("event") == "run_outcome"
            and e["result"].get("trigger") == "schedule" and e["result"].get("lane") in LANES]


def track_stalls(result: dict, tasks: list[dict], events: list[dict], *, valid: bool) -> None:
    """同一任务按有效时段计数。别的任务取得进展、无可领项或中断都不能抹掉阻塞。"""
    lane, slot, day = result["lane"], result["slot"], result["day"]
    previous = max((r for r in scheduled_results(events) if r["lane"] == lane
                    and (r["day"], r["slot"]) < (day, slot)), key=lambda r: r["finished_at"], default={})
    counts = dict(previous.get("stalls", {}))
    reasons = {r["issue"]: r["reason"] for r in result["excluded"]}
    progress = set(result["progress_issues"])
    target = (result.get("next_action") or {}).get("issue")
    exhausted = {}
    if valid:
        for task in tasks:
            number = task["number"]
            key = str(number)
            paused = set(task.get("labels", [])) & {"automation:human", "automation:paused", "robtaxi-health", "health-alert"}
            if task.get("repair_attempts", 0) >= 2 and not paused and task.get("state") == "OPEN":
                failure = next((e for e in reversed(task["events"]) if e.get("event") == "run_failed"
                                and e.get("changed") is True and e.get("passed") is not True), {})
                exhausted[key] = {"key": failure.get("key"), "reason": (failure.get("summary")
                                  or failure.get("reason") or "请核对任务里的失败记录")[:80]}
            if (number in progress or task.get("state") == "CLOSED"
                    or task.get("status") in {"已完成", "已取消"}):
                counts.pop(key, None)
                continue
            if paused or task.get("type") == "Epic" or task.get("status") == "观察中":
                counts.pop(key, None)
                continue
            if number in reasons or number == target:
                old = counts.get(key, {})
                counts[key] = {"count": old.get("count", 0) + 1, "since": old.get("since", f"{day} {slot}"),
                               "reason": reasons.get(number, "已领取，等待可核实的阶段成果")[:90]}
    result["exhausted"] = exhausted
    result["stalls"] = counts
    result["stalled_count"] = max((row["count"] for row in counts.values()), default=0)
    if result["stalled_count"] >= 2 or exhausted:
        result["requires_attention"] = True
        if valid and not progress:
            result["conclusion"] = "stalled"
            result["advancement_reason"] = "有任务连续两次未推进，请查看逐项阻塞原因"


def _numbers(numbers) -> str:
    ordered = sorted(set(numbers), key=int)
    values = "、".join(f"#{n}" for n in ordered[:6])
    if len(ordered) > 6:
        values += f" 等{len(ordered)}项"
    return values or "无"


def _blocked(result: dict) -> str:
    items = [(number, row) for number, row in result.get("stalls", {}).items() if row["count"] >= 2]
    items.sort(key=lambda item: (-item[1]["count"], int(item[0])))
    return "，".join(f"#{n} 连续{r['count']}次未推进，{r['reason'][:35]}" for n, r in items[:2])


def render_digest(day: str, results: list[dict], *, single_run: bool = False, streak: dict | None = None) -> str:
    """只用当日正式调度回执汇总。缺失时段显式标记，不把未验证合并写成已上线。"""
    rows = sorted((r for r in results if r["day"] == day), key=lambda r: r["finished_at"])
    lines = [f"Robotaxi 研发日报 · {day}" if not single_run else f"本次运行 · {day} {rows[0]['slot']}"]
    holds = dict.fromkeys(f"#{h['issue']} {h['reason'][:60]}" for r in rows for h in r.get("intake_holds", []))
    decisions = list(holds) + [p["reason"][:40] for p in rows[-1]["pending_decisions"]]
    lines.append("需要你决定 " + ("、".join(decisions[:3]) or "无"))
    if streak:
        lines.append(f"截至 {streak['as_of']}，连续正常调度 {streak['count']}/7 次")
    for lane, label in LANES.items():
        runs = [r for r in rows if r["lane"] == lane]
        if not runs:
            if not single_run:
                lines.append(f"{label} 本日缺少运行记录")
            continue
        last = runs[-1]
        merged = {n for r in runs for n in r["merged_issues"]}
        verified = {n for r in runs for n in r["online_verified"]}
        progressed = {n for r in runs for n in r["progress_issues"]} - merged - verified
        requeued = {n for r in runs for n in r.get("requeued", [])}
        waiting = set(last["waiting_production"]) - requeued
        verified -= waiting | requeued
        lines.append(f"{label}  线上验收通过 {_numbers(verified)}，合并 {_numbers(merged)}，其他进展 {_numbers(progressed)}")
        titles = {k: v for r in runs for k, v in r.get("titles", {}).items()}
        if titles:
            lines.append("、".join(f"#{n} {title}" for n, title in list(titles.items())[:2]))
        if requeued:
            lines.append("验收未通过，退回继续处理 " + _numbers(requeued))
        if lane == "fault":
            new = {key for r in runs for key in r.get("new_faults", [])}
            if last["source_inspection"] == "complete" and last["health_evidence_status"] == "current":
                active = [r for r in last["active_incidents"] if not str(r.get("key")).startswith("review:")]
                count = len(active) if last["incident_count_known"] else "待核实"
                lines.append(f"故障新增 {len(new)} 项，仍在跟踪 {count}，最近自检日期 {last.get('production_date') or '待核实'}")
            else:
                lines.append("故障记录核对不完整")
        if waiting:
            lines.append("等待生产验证 " + _numbers(waiting))
        if last.get("delivery_inventory_complete") is False:
            lines.append("待验证清单尚未核实")
        blocked = _blocked(last)
        if blocked:
            lines.append(blocked)
        if last["conclusion"] == "execution_failed":
            lines.append(f"{label}中断，等待下次接续")
    missing = [slot for slot, lane in SLOTS.items() if not any(r["slot"] == slot and r["lane"] == lane for r in rows)]
    if missing and not single_run:
        lines.append("缺少回执 " + "、".join(missing))
    text = "\n".join(lines)
    if len(text.encode()) > 1400:
        text = text.encode()[:1395].decode("utf-8", errors="ignore") + "…"
    return text + "\nhttps://github.com/xiexie20211028-bot/robtaxi-digest-new/issues/100"


def daily_requests(events: list[dict], factory, now: datetime):
    """通常晚班收尾时入队。若晚班漏跑或写入中断，云端从已有正式结果补出相同日期键。"""
    today = now.astimezone(BEIJING).date().isoformat()
    results = scheduled_results(events)
    requested = {e.get("event_id") for e in events if e.get("event") == "notification_requested"}
    for day in sorted({r["day"] for r in results}):
        event_id = f"daily:{day}"
        if event_id in requested or day > today:
            continue
        rows = [r for r in results if r["day"] == day]
        cutoff = min(now.astimezone(BEIJING), datetime.fromisoformat(day + "T23:59:59").replace(tzinfo=BEIJING))
        streak = schedule_streak(events, cutoff)
        if (day == today and not any(r["slot"] == "21:30" and r["lane"] == "fault" for r in rows)
                and streak["as_of"] != day + " 21:30"):
            continue
        yield factory(event_id, render_digest(day, rows, streak=streak), at=max(r["finished_at"] for r in rows))


def escalation(result: dict, reminders: list[dict], factory) -> dict | None:
    """生产自检已发新增/升级提醒。研发这里仅报处理阻塞、执行失败及决策提醒。"""
    exhausted = result.get("exhausted", {})
    stalled = {n: row["since"] for n, row in result["stalls"].items() if row["count"] == 2 and n not in exhausted}
    failed = result["conclusion"] == "execution_failed"
    if not (stalled or failed or reminders or exhausted):
        return None
    identity = [result["lane"], stalled, result["day"] if failed else None, [r["key"] for r in reminders],
                {n: f["key"] for n, f in exhausted.items()}]
    lines = [f"Robotaxi {LANES[result['lane']]}需要关注"]
    if failed:
        lines.append("执行中断，下一轮将从最后保存的进度继续")
    for number, failure in exhausted.items():
        lines.append(f"#{number} 连续两次修复失败，等待新证据。{failure['reason']}")
    if stalled:
        lines.append(_blocked({"stalls": {n: result["stalls"][n] for n in stalled}}))
        lines.append("下轮将核对阻塞条件，有新进展后接续")
    if reminders:
        lines.extend(p["reason"][:60] for p in result["pending_decisions"] if p["reminder_due"])
    lines.append("https://github.com/xiexie20211028-bot/robtaxi-digest-new/issues/100")
    text = "\n".join(lines).encode()[:1400].decode("utf-8", errors="ignore")
    return factory(f"development-alert:{digest(identity)}", text, at=result["finished_at"])
