"""两个定时入口共用的研发进度与去重日报。只读取正式记录。"""
from __future__ import annotations

from datetime import datetime, timedelta

from .development_budget import BEIJING, SLOTS as WINDOWS, daily_seconds
from .development_policy import DevelopmentError, digest, timestamp


LANES = {"fault": "故障修复", "product": "需求开发"}
SLOTS = dict(sorted((f"{h:02d}:{m:02d}", lane) for lane, periods in WINDOWS.items() for h, m, _ in periods))
NEXT_REVIEW = "等待下一天独立复核"
NORMAL_WAITS = {NEXT_REVIEW, "保留原排期，尚未进入当前开发范围", "已交付，等待生产验收"}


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
    successes, failures = {}, {}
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
                    or report["started_at"] != run["at"]
                    or timestamp(finish["at"]) > now
                    or not timestamp(run["at"]) <= timestamp(report["finished_at"]) <= timestamp(finish["at"])
                    < timestamp(run["deadline"])):
                continue
            # 失败也有正式结束时刻，必须及时报出，但不能增加连续成功或刷新健康心跳。
            if finish["outcome"] in {"failed", "budget_exhausted"}:
                failures[start] = "执行失败" if finish["outcome"] == "failed" else "预算耗尽"
            elif (report["execution_outcome"] == finish["outcome"]
                  and finish["outcome"] in {"progress", "waiting_production", "needs_approval", "no_eligible_task"}):
                successes[start] = (run["run_id"], run["lane"], timestamp(finish["at"]))
        except (DevelopmentError, KeyError, TypeError, ValueError, AttributeError):
            continue
    return first, successes, failures


def split_heartbeat_transition(events: list[dict], now: datetime, hours: int = 36) -> dict | None:
    """分别检查定时运行是否正常收尾，绝不代替自检、生产恢复或业务验收。"""
    first, successes, _ = _schedule_records(events, now)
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
    """正常提前收尾立即计入，未结束时段不预支成功，错过窗口则中断。"""
    _, confirmed, failures = _schedule_records(events, now)
    return _streak(confirmed, failures, now.astimezone(BEIJING))


def _streak(confirmed: dict, failures: dict, local: datetime) -> dict:
    slots = []
    for offset in range(4):
        day = local - timedelta(days=offset)
        for periods in WINDOWS.values():
            for hour, minute, minutes in periods:
                start = day.replace(hour=hour, minute=minute, second=0, microsecond=0)
                if start in confirmed or start in failures or start + timedelta(minutes=minutes) <= local:
                    slots.append(start)
    expected = sorted(slots, reverse=True)[:7]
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
            if (paused or task.get("type") == "Epic" or task.get("status") == "观察中"
                    or reasons.get(number) in NORMAL_WAITS or task.get("blocked_reason") in NORMAL_WAITS
                    or task.get("hold_reason") or number in result["waiting_production"]
                    or (task.get("awaiting_production") and not task.get("delivery_recovery"))
                    or (task.get("target") in {"未来", "下周"} and task.get("status") in {"待办", "Inbox"})):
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


def _lane_digest(lane: str, runs: list[dict], steps: list[str]) -> tuple[list[str], list[str]]:
    """进展必须能追溯到正式动作，整理需求、代码改动、合并和线上验收分别计数。"""
    last = runs[-1]
    progress = [e for r in runs for e in r.get("progress_evidence", []) if e.get("type") == "automatic"]
    planned = {e["issue"] for e in progress if e["stage"] in {"contract", "planned"}}
    planned.update(n for r in runs for n in r.get("intake_ready", []))
    coded = {n for r in runs for n in r.get("developed_issues", [])}
    merged = {n for r in runs for n in r["merged_issues"]}
    merged.update(item["issue"] for r in runs for item in r.get("cloud_recovered", [])
                  if timestamp(item["at"]).astimezone(BEIJING).date().isoformat() == r["day"])
    requeued = {n for r in runs for n in r.get("requeued", [])}
    waiting = set(last["waiting_production"]) - requeued
    verified = {n for r in runs for n in r["online_verified"]} - waiting - requeued
    paused = set(last.get("paused", []))
    review = {e["issue"] for e in last["excluded"] if e["reason"] == NEXT_REVIEW}
    replans = set(last.get("replan_issues", []))
    lines, details = [], []
    if lane == "fault":
        new = {key for r in runs for key in r.get("new_faults", [])}
        if (last["source_inspection"] == "complete" and last["health_evidence_status"] == "current"
                and last.get("production_date") == last["day"]):
            active = [r for r in last["active_incidents"] if not str(r.get("key")).startswith("review:")]
            count = len(active) if last["incident_count_known"] else "待核实"
            status = f"故障新增 {len(new)} 项，仍在跟踪 {count} 项"
        else:
            status = "今日新增故障待核实"
        if paused:
            status += f"，按原决定暂停 {len(paused)} 项"
    else:
        status = f"整理需求 {len(planned)} 项，实际开发 {len(coded)} 项"
    if last.get("progress_inventory_complete") is False:
        status = "本轮进度清单未核实"
    lines.append(f"{LANES[lane]}  {status}，自动合并 {len(merged)} 项，线上验收通过 {len(verified)} 项")
    for label, numbers in (("线上验收通过", verified), ("已合并", merged), ("已修改代码", coded - merged - verified)):
        if numbers:
            details.append(label + " " + _numbers(numbers))
    tested = {e["issue"]: e.get("tests_passed") for e in progress if e["stage"] == "tests_passed"}
    for number, count in list(tested.items())[:2]:
        lines.append(f"#{number} " + (f"{count} 项测试通过" if count else "测试通过"))
    for stage, numbers in (
        ("已提交审核", {e["issue"] for e in progress if e["stage"] == "pr_created"}),
        ("独立审核通过", {e["issue"] for e in progress if e.get("verdict") == "approve"}),
        ("审核退回", {e["issue"] for e in progress if e.get("verdict") == "changes_requested"}),
        ("人工或外部合并", {e["issue"] for r in runs for e in r.get("manual_deliveries", [])}),
        ("验收未通过，退回继续处理", requeued),
        ("等待生产验证", waiting),
    ):
        if numbers:
            lines.append(stage + " " + _numbers(numbers))
    if review:
        steps.append("明日独立审核 " + _numbers(review))
    for number in sorted(replans)[:3]:
        reason = last.get("replan_reasons", {}).get(str(number))
        steps.append(f"修订 #{number} 开发方案" + (f"（{reason}）" if reason else ""))
    carried = {e["issue"] for e in last["excluded"] if e["reason"] == "本轮已交回，下一轮沿原任务接续"}
    carried -= review | replans | waiting | paused | merged | verified
    if carried:
        steps.append("沿原任务接续 " + _numbers(carried))
    if requeued:
        steps.append("继续修复 " + _numbers(requeued))
    rejected = {e["issue"] for e in progress if e.get("verdict") == "changes_requested"} - merged - replans
    if rejected:
        steps.append("按审核意见修改 " + _numbers(rejected))
    if waiting:
        steps.append("核对生产结果 " + _numbers(waiting))
    target = (last.get("next_action") or {}).get("issue")
    if target and target not in review | replans | requeued | waiting | paused | carried:
        steps.append(f"接续 #{target}")
    if last.get("delivery_inventory_complete") is False:
        lines.append("待验证清单尚未核实")
    if last["conclusion"] in {"execution_failed", "budget_exhausted"}:
        lines.append(f"{LANES[lane]}中断，等待下次接续")
    blocked = _blocked(last)
    if blocked:
        lines.append(blocked)
    titles = {k: v for r in runs for k, v in r.get("titles", {}).items()}
    for n in sorted(verified | merged | requeued | coded | review | replans | set(tested))[:2]:
        if titles.get(str(n)):
            details.append(f"#{n} {titles[str(n)]}")
    return lines, details


def _news(last: dict) -> str:
    timing = (last.get("production_timing") or {}).get("summary")
    date = last.get("production_date")
    known = date and date < last["day"] and last.get("source_inspection") == "complete"
    if timing:
        return timing + (f"，最近一次有效自检为 {date}" if known else "")
    if last.get("source_inspection") == "complete" and last.get("health_evidence_status") == "current" and date == last["day"]:
        return "已取得当天自检"
    if known:
        return f"尚未取得今天的自检，最近一次有效自检为 {date}"
    return "当天自检结果待核实"


def channel_summary(events, day):
    key = "notification:" + digest("daily:" + day)
    latest = {}
    for row in events:
        if row.get("event") != "notification_receipt" or row.get("notification_key") != key:
            continue
        name = row.get("channel")
        prior = latest.get(name, {})
        if prior.get("status") == "success":
            continue
        if row.get("attempt", 0) >= prior.get("attempt", 0):
            if row.get("attempt") != prior.get("attempt") or prior.get("status") in {None,"sending"}:
                latest[name] = row
    names = {"success":"成功","failed":"失败","unknown":"未知","sending":"待回执"}
    return "、".join(label + names.get(latest.get(channel,{}).get("status"),"未确认")
                    for channel,label in (("feishu","飞书"),("wecom","企微")))


def stage_summary(rows):
    parts = []
    recovered = {r["issue"] for row in rows for r in row.get("cloud_recovered", [])}
    for key, title in (("claimed_here","领取"),("uploaded_here","上传"),("reviewed_here","审核通过"),
                       ("dispatched_here","已发起云端交付"),("dispatch_unknown","交接待核实"),
                       ("transferred_here","云端接收"),("observed_here","生产已采用"),("manual_here","人工协助")):
        numbers = {n for r in rows for n in r.get(key, [])}
        if key in {"dispatched_here", "dispatch_unknown"}:
            numbers -= recovered
        if numbers:
            parts.append(title + _numbers(numbers))
    if recovered:
        parts.append("已核实云端合并" + _numbers(recovered))
    waiting = {}
    for r in rows:
        for item in r.get("observations", []):
            waiting[item["issue"]] = item["remaining"]
        for n in r.get("online_verified", []) + r.get("requeued", []):
            waiting.pop(n, None)
    if waiting:
        parts.append("，".join(f"#{n} 还差{left}次" for n,left in sorted(waiting.items())[:3]))
    return "，".join(parts)


def stop_summary(rows):
    lines = []
    for row in rows:
        seconds = row.get("budget_seconds_remaining")
        if not isinstance(seconds, (float,int)) or seconds <= 120:
            continue
        reason = row.get("stop_reason") or row.get("advancement_reason") or "未说明"
        lines.append(f"{row['slot']} 余{int(seconds)//60}分，{reason[:26]}")
    return "。".join(lines)


def render_digest(day: str, results: list[dict], *, single_run: bool = False, streak: dict | None = None,
                  runtime: str = "") -> str:
    """当日摘要优先保留真实成果、待决策事项、运行证据和下轮动作。"""
    rows = sorted((r for r in results if r["day"] == day), key=lambda r: timestamp(r["finished_at"]))
    lines = [f"Robotaxi 研发日报｜{day}" if not single_run else f"本次运行 · {day} {rows[0]['slot']}"]
    steps, details, decisions = [], [], []
    compact = [lines[0]]
    for lane, label in LANES.items():
        runs = [r for r in rows if r["lane"] == lane]
        if not runs:
            if not single_run:
                lines.append(f"{label} 本日缺少运行记录")
                compact.append(lines[-1])
            continue
        summary, extra = _lane_digest(lane, runs, steps)
        lines.extend(summary)
        compact.append(summary[0])
        details.extend(extra)
        decisions.extend(f"#{h['issue']} {h['reason'][:45]}" for h in runs[-1].get("intake_holds", []))
    tail = len(lines)
    stages = stage_summary(rows)
    if stages:
        lines.append(stages)
    stops = stop_summary(rows)
    if stops:
        lines.append(stops)
    fault = next((r for r in reversed(rows) if r["lane"] == "fault"), None)
    if fault:
        lines.append("新闻生产  " + _news(fault))
    decisions.extend(p["reason"][:40] for p in rows[-1]["pending_decisions"])
    lines.append("需要你决定  " + ("、".join(dict.fromkeys(decisions))[:120] or "无"))
    missing = [slot for slot, lane in SLOTS.items() if not any(r["slot"] == slot and r["lane"] == lane for r in rows)]
    if missing and not single_run:
        lines.append("缺少回执 " + "、".join(missing))
    if streak:
        lines.append(f"运行情况  {runtime}截至 {streak['as_of']}，连续正常调度 {streak['count']}/7 次")
    lines.append("下一步  " + ("，".join(steps) or "下轮核对新增事项和未完成任务"))
    if len("\n".join(lines).encode()) > 1400:
        # 保住两条执行结果、生产、决策和统计，过长时把逐项明细放在后面。
        lines = compact + lines[tail:] + [line for line in lines[:tail] if line not in compact]
    lines.extend(details)
    text = "\n".join(lines)
    if len(text.encode()) > 1400:
        text = text.encode()[:1395].decode("utf-8", errors="ignore") + "…"
    return text + "\nhttps://github.com/xiexie20211028-bot/robtaxi-digest-new/issues/100"


def daily_requests(events: list[dict], factory, now: datetime, *, delivered=()):
    """晚班释放后由云端汇总。漏跑或异常中断时，最早在窗口结束后补报。"""
    today = now.astimezone(BEIJING).date().isoformat()
    results = scheduled_results(events)
    requested = {e.get("event_id") for e in events if e.get("event") == "notification_requested"}
    for day in sorted({r["day"] for r in results}):
        event_id = f"daily:{day}"
        if event_id in requested or day > today or f"notification:{digest(event_id)}" in delivered:
            continue
        rows = [r for r in results if r["day"] == day]
        cutoff = min(now.astimezone(BEIJING), datetime.fromisoformat(day + "T23:59:59").replace(tzinfo=BEIJING))
        _, complete, failures = _schedule_records(events, cutoff)
        streak = _streak(complete, failures, cutoff)
        if streak["as_of"] != day + " 21:30":
            continue
        slots = [start for start in complete if start.date() == cutoff.date()]
        failed = {s.strftime("%H:%M"): reason for s, reason in failures.items() if s.date() == cutoff.date()}
        runtime = f"正常收尾 {len(slots)}/{len(SLOTS)} 个时段，"
        runtime += "".join(f"{slot} {reason}，" for slot, reason in sorted(failed.items()))
        unconfirmed = {r["slot"] for r in rows} - {s.strftime("%H:%M") for s in slots} - failed.keys()
        if unconfirmed:
            runtime += "未确认正常收尾 " + "、".join(sorted(unconfirmed)) + "，"
        try:
            if slots or failed:
                runtime += f"预算计时约 {daily_seconds(events, cutoff) / 60:.0f}/90 分钟，"
        except (DevelopmentError, KeyError, TypeError, ValueError, AttributeError):
            runtime += "用时待核实，"
        prior = (cutoff.date() - timedelta(days=1)).isoformat()
        runtime += "昨日回执 " + channel_summary(events, prior) + "，本报送达待确认，"
        body = render_digest(day, rows, streak=streak, runtime=runtime)
        yield factory(event_id, body, at=max(r["finished_at"] for r in rows))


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
