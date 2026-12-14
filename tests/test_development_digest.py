"""两个入口各记进度，日报只入队一次，云端可从控制记录恢复。"""
from datetime import datetime, timedelta

from app.development_digest import BEIJING, daily_requests, schedule_streak, split_heartbeat_transition
from app.development_notifications import drain, notification, requested_notifications
from app.development_outcomes import build_outcome, publish_outcome, render_outcome
from app.development_policy import digest
from app.health_issue import sync_health_issue
from test_self_check import _FakeGitHubClient, _source_health


class Ledger:
    def __init__(self):
        self.rows = []

    def events(self):
        return list(self.rows)

    def append(self, event):
        assert not any(e["key"] == event["key"] for e in self.rows)
        self.rows.append(event)


def result(slot="09:30", day="2026-12-13", *, tasks=None, events=None, complete=True, trigger="schedule", **state):
    lane = "product" if slot == "11:00" else "fault"
    start = datetime.fromisoformat(f"{day}T{slot}").replace(tzinfo=BEIJING)
    run = f"{day}-{slot}"
    decision, receipt, workflow = {}, {}, ""
    if lane == "fault":
        workflow = 'cron: "0 1 * * *"'
        decision = {"date_bj": day, "run_id": "1234", "run_evidence": {"event_name": "schedule", "health_report_available": True},
                    "incidents": {"source:zoox:empty": {"occurrence_count": 1, "lifecycle": "open",
                                                         "last_run_id": "1234", "severity": "warning"}}}
        receipt = {"mode": "apply", "complete": complete, "development_run_id": run,
                   "official_state": {"complete": complete}, "decision_digest": digest(decision)}
    return build_outcome(policy={"mode": "active", "project_owner": "tester"},
                         state={"tasks": tasks or [], **state}, events=events or [], decision=decision, receipt=receipt,
                         run_started={"run_id": run, "at": start.isoformat(), "slot": slot, "lane": lane},
                         now=start + timedelta(minutes=10), workflow=workflow, trigger=trigger)


def test_single_daily_request_contains_both_lanes_and_product_hold():
    client = Ledger()
    morning = result(complete=False)
    assert not publish_outcome(client, morning, notification)["request_dispatch"]
    task = {"number": 321, "events": [{"event": "intake_hold", "issue": 321, "key": "hold",
                                      "reason": "请确定上线范围", "run_id": "2026-12-13-11:00"}]}
    product = result("11:00", tasks=[task], events=client.events(), next_action={"issue": 322})
    assert product["inspection"] == "not_applicable" and product["conclusion"] == "no_progress"
    assert "缺少回执" not in render_outcome(product)
    assert not publish_outcome(client, product, notification)["request_dispatch"]
    evening = result("21:30", events=client.events())
    assert publish_outcome(client, evening, notification)["request_dispatch"]
    assert not publish_outcome(client, evening, notification)["request_dispatch"]
    messages = [e for e in client.events() if e["event"] == "notification_requested"]
    assert [e["event_id"] for e in messages] == ["daily:2026-12-13"]
    assert all(s in messages[0]["text"] for s in ("故障新增 1 项", "需求开发", "#321 请确定上线范围"))
    assert "缺少回执" not in messages[0]["text"]


def test_cloud_recreates_missing_evening_once_and_honors_receipts():
    client = Ledger()
    before = (datetime.now(BEIJING).date() - timedelta(days=1)).isoformat()
    publish_outcome(client, result(day=before), notification)
    publish_outcome(client, result(day=before, slot="21:30", trigger="manual"), notification)
    sends = []
    for _ in range(2):
        drain(client, sender=lambda channel, text, key: sends.append((channel, text)))
    assert [channel for channel, _ in sends] == ["feishu", "wecom"]
    assert all("缺少回执 11:00、21:30" in text and before in text for _, text in sends)


def test_same_day_catchup_waits_for_last_slot_cutoff():
    client = Ledger()
    publish_outcome(client, result("11:00"), notification)
    cutoff = datetime(2026, 12, 13, 21, 55, tzinfo=BEIJING)
    assert not list(daily_requests(client.events(), notification, cutoff - timedelta(seconds=1)))
    message, = daily_requests(client.events(), notification, cutoff)
    assert message["event_id"] == "daily:2026-12-13" and "缺少回执 09:30、21:30" in message["text"]


def test_schedule_streak_checks_consecutive_slots_and_confirmed_end_and_release():
    events = []
    for day in ("2026-12-11", "2026-12-12", "2026-12-13"):
        for slot in ("09:30", "11:00", "21:30"):
            report = result(slot, day)
            report["execution_outcome"] = "no_eligible_task"
            run_id = report["run_id"]
            deadline = datetime.fromisoformat(report["started_at"]) + timedelta(minutes=25)
            events.extend([{"event": "run_started", "run_id": run_id, "at": report["started_at"],
                            "slot": slot, "lane": report["lane"], "trigger": "schedule", "deadline": deadline.isoformat()},
                           {"event": "run_outcome", "run_id": run_id, "result": report},
                           {"event": "run_finished", "run_id": run_id, "outcome": "no_eligible_task",
                            "at": report["finished_at"]}])
    now = datetime(2026, 12, 13, 22, tzinfo=BEIJING)
    latest = events[-1]["run_id"]
    assert schedule_streak(events, now)["count"] == 7
    assert schedule_streak(events[:-6] + events[-3:], now)["count"] == 1
    assert schedule_streak(events[:-1], now)["count"] == 0
    assert schedule_streak(events + [{"event": "run_expired", "run_id": latest}], now)["count"] == 0
    assert schedule_streak(events[:-1] + [{**events[-1], "outcome": "failed"}], now)["count"] == 0
    assert schedule_streak(events[:-1] + [{**events[-1], "at": now.isoformat()}], now)["count"] == 0
    assert schedule_streak(events[:-3] + [{**events[-3], "trigger": "manual"}] + events[-2:], now)["count"] == 0
    assert schedule_streak(events + events[-3:], now)["count"] == 0
    events.append({"event": "task_claimed", "key": "claim", "run_id": latest})
    assert schedule_streak(events, now)["count"] == 0
    events.append({"event": "task_released", "claim_key": "claim", "run_id": latest})
    assert schedule_streak(events, now)["count"] == 7
    assert schedule_streak(events, now - timedelta(minutes=10))["as_of"] == "2026-12-13 11:00"


def test_unavailable_or_empty_slot_does_not_reset_stall_and_other_lane_does_not_increment():
    client = Ledger()
    task = {"number": 321, "state": "OPEN"}
    def run(slot, day, **state):
        row = result(slot, day, events=client.events(), tasks=[task], **state)
        publish_outcome(client, row, notification)
        return row
    excluded = [{"issue": 321, "reason": "等待来源恢复"}]
    assert run("09:30", "2026-12-13", excluded=excluded)["stalled_count"] == 1
    assert run("11:00", "2026-12-13")["stalled_count"] == 0
    assert run("21:30", "2026-12-13", complete=False, excluded=excluded)["stalled_count"] == 1
    assert run("09:30", "2026-12-14")["stalled_count"] == 1
    second = run("21:30", "2026-12-14", excluded=excluded)
    assert second["conclusion"] == "stalled" and second["stalled_count"] == 2
    assert run("09:30", "2026-12-15", excluded=excluded)["stalled_count"] == 3
    alerts = [e for e in client.events() if e.get("event_id", "").startswith("development-alert:")]
    assert len(alerts) == 1 and "#321 连续2次未推进" in alerts[0]["text"]
    task["labels"] = ["automation:paused"]
    assert run("21:30", "2026-12-15", excluded=excluded)["stalled_count"] == 0


def test_split_monitor_starts_after_activation_and_identifies_missing_lane():
    def triplet(day, slot):
        r = result(slot, day, complete=False)
        r["execution_outcome"] = "no_eligible_task"
        deadline = datetime.fromisoformat(r["started_at"]) + timedelta(minutes=25)
        return [{"event": "run_started", "run_id": r["run_id"], "at": r["started_at"], "slot": slot,
                 "lane": r["lane"], "trigger": "schedule", "deadline": deadline.isoformat()},
                {"event": "run_outcome", "run_id": r["run_id"], "result": r},
                {"event": "run_finished", "run_id": r["run_id"], "outcome": r["execution_outcome"],
                 "at": r["finished_at"]}]

    now = datetime(2026, 12, 13, 10, tzinfo=BEIJING)
    events = [{"event": "heartbeat", "success": True, "at": now.isoformat()}]
    manual = triplet("2026-12-09", "11:00")
    manual[0]["trigger"] = "manual"
    events.extend(manual)
    assert split_heartbeat_transition(events, now) is None
    events += triplet("2026-12-11", "21:30")
    assert split_heartbeat_transition(events, now - timedelta(minutes=30)) is None
    events += triplet("2026-12-13", "09:30")
    missing = triplet("2026-12-12", "11:00")
    for incomplete in (missing[:2], missing[::2], missing[1:], missing + [missing[1]],
                       missing[:2] + [{**missing[2], "outcome": "failed"}]):
        event = split_heartbeat_transition(events + incomplete, now)
        assert event["stale_lanes"] == ["product"] and event["last_success"]["product"] is None
    events.append(event)
    assert split_heartbeat_transition(events, now) is None
    assert "需求开发超过 36 小时" in requested_notifications(events)[0]["text"]
    both = split_heartbeat_transition(events, now + timedelta(days=2))
    assert both["stale_lanes"] == ["fault", "product"]
    events += triplet("2026-12-13", "11:00")
    recovered = split_heartbeat_transition(events, now + timedelta(hours=2))
    assert recovered["status"] == "healthy" and recovered["recovered_lanes"] == ["product"]
    events.append(recovered)
    assert split_heartbeat_transition(events, now + timedelta(hours=3)) is None
    message, = requested_notifications(events)
    assert "需求开发定时运行已恢复" in message["text"]


def test_cloud_split_monitor_ignores_legacy_health_receipts(monkeypatch, tmp_path):
    from app import development_cycle as cycle

    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return cls(2026, 12, 15, 15, tzinfo=tz)

    monkeypatch.setattr(cycle, "datetime", Clock)
    client = Ledger()
    policy = {"heartbeat_enabled": True, "split_dispatch": True, "heartbeat_hours": 36}
    path = tmp_path / "heartbeat.txt"
    assert "skipped" in cycle.cloud_heartbeat(client, policy, path)
    client.rows += [{"event": "run_started", "run_id": "fault-1", "key": "start", "lane": "fault",
                     "at": "2026-12-12T09:30:00+08:00", "slot": "09:30", "trigger": "schedule",
                     "deadline": "2026-12-12T09:55:00+08:00"},
                    {"event": "heartbeat", "key": "legacy", "success": True, "at": "2026-12-15T10:00:00+08:00"}]
    assert cycle.cloud_heartbeat(client, policy, path)["stale_lanes"] == ["fault", "product"]
    assert "故障修复、需求开发" in path.read_text()
    assert "skipped" in cycle.cloud_heartbeat(client, policy, path)
    assert [e["event"] for e in client.rows] == ["run_started", "heartbeat", "heartbeat_status"]


def test_two_attempts_alert_once_including_failure_detail():
    client = Ledger()
    task = {"number": 321, "state": "OPEN", "repair_attempts": 2,
            "events": [{"event": "run_failed", "key": "fail-2", "changed": True, "summary": "返回内容为空"}]}
    for slot in ("09:30", "21:30"):
        publish_outcome(client, result(slot, tasks=[task], events=client.events()), notification)
    alerts = [e for e in client.events() if e.get("event_id", "").startswith("development-alert:")]
    assert len(alerts) == 1 and "返回内容为空" in alerts[0]["text"]


def test_only_scheduled_verified_production_counts_as_online():
    shared = {"issue": 321, "contract_digest": "test", "merge_sha": "b" * 40}
    delivery = {**shared, "event": "delivery", "key": "delivery", "production": {"kind": "task"},
                "at": "2026-12-12T10:00:00+08:00"}
    run = {"id": 3, "event": "schedule", "created_at": "2026-12-13T09:05:00+08:00",
           "artifacts_complete": True, "contains_merge": True, "acceptance_passed": True}
    verify = {**shared, "event": "production_verified", "at": "2026-12-13T11:01:00+08:00", "key": "verify"}
    for evidence, expected in (([], []), ([{}], []), ([{**run, "contains_merge": False}], []),
                               ([{**run, "event": "workflow_dispatch"}], []), ([run], [321])):
        report = result("11:00", tasks=[{"number": 321}], events=[delivery, {**verify, "evidence": evidence}])
        assert report["online_verified"] == expected
        assert report["verified_issues"] == expected
    closed = {**verify, "evidence": [run], "at": "2026-12-13T09:33:00+08:00", "lane": "fault",
              "run_id": "2026-12-13-09:30"}
    assert result(events=[delivery, closed])["online_verified"] == [321]
    assert not result(events=[delivery, {**closed, "lane": "product"}])["online_verified"]


def test_health_alert_only_on_first_occurrence_recurrence_or_severity_increase():
    client = _FakeGitHubClient()
    def run(number, sources=("zoox",), severity="warning"):
        health = _source_health("2026-12-13", str(number), str(number),
                                [{"source_id": s, "reason_code": "empty", "status": "fail"} for s in sources])
        health["findings"][0]["severity"] = severity
        if not sources:
            health.update(overall_status="healthy", findings=[])
        return sync_health_issue(client=client, health=health, repair=None, artifact_name="test")
    assert run(1)["should_alert"]
    assert not run(1)["should_alert"]
    client.issues[0]["labels"] = [{"name": "robtaxi-health"}]
    assert not run(2)["should_alert"]
    added = run(3, ("zoox", "pony"))["alert_text"]
    assert "pony" in added and "zoox" not in added
    assert "CRITICAL" in run(4, severity="critical")["alert_text"]
    assert not run(5, severity="critical")["should_alert"]
    assert not run(6, ())["should_alert"]
    assert run(7)["should_alert"]


def test_historical_offline_replay_is_not_live_and_requeue_is_explicit():
    adoption = {"issue": 321, "event": "historical_delivery_adopted", "key": "old",
                "facts": {"merge_sha": "c" * 40, "production": {"kind": "task", "mode": "offline_replay"}}}
    proof = {"event": "historical_production_verified", "key": "verified", "adoption_key": "old",
             "merge_sha": "c" * 40, "issue": 321, "at": "2026-12-13T11:05:00+08:00", "lane": "product",
             "run_id": "2026-12-13-11:00", "offline_evidence": {"acceptance_passed": True}}
    report = result("11:00", events=[adoption, proof])
    assert report["verified_issues"] == [321] and not report["online_verified"]
    failed = result("11:00", tasks=[{"number": 321, "title": "海外新闻栏目"}], events=[
        adoption, {**proof, "event": "historical_production_requeue", "offline_evidence": {"acceptance_passed": False}}])
    assert failed["verified_issues"] == [] and failed["requeued"] == [321]
    text = render_outcome(failed)
    assert "海外新闻栏目" in text and "退回继续处理 #321" in text and "等待生产验证 #321" not in text
