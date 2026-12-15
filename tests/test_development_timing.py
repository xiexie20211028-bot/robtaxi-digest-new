"""生产时效与正式证据分开回放，不连接外网。"""
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import development_health as entry
from app.development_cycle import load_policy
from app.development_outcomes import build_outcome, production_deadline
from app.development_policy import digest
from app.development_timing import backfill_timing, production_timing, scheduled_time


FLOW = (Path(__file__).resolve().parents[1] / ".github/workflows" / entry.WORKFLOW).read_text()
NOW = datetime(2026, 12, 14, 1, 30, tzinfo=timezone.utc)
PLAN = scheduled_time(FLOW, NOW)
RUN = {"id": 124, "run_attempt": 1, "head_sha": "a" * 40, "head_branch": "main", "workflow_id": 10,
       "event": "schedule", "status": "completed", "created_at": "2026-12-14T00:51:00Z",
       "run_started_at": "2026-12-14T00:52:00Z", "conclusion": "failure",
       "_artifacts": [{"name": "robtaxi-health-124-1", "created_at": "2026-12-14T01:29:01Z"}]}
HEALTH = {"date_bj": "2026-12-14", "overall_status": "critical", "generated_at_utc": "2026-12-14T01:28:00Z",
          "run": {"deploy_status": "success", "feishu_status": "success"}}
REPORT = {"feishu_push_status": {"status": "sent_webhook", "final_status": "success"}}


def test_one_schedule_and_separate_deadline():
    assert PLAN.isoformat() == "2026-12-14T08:47:00+08:00"
    assert production_deadline(FLOW, NOW).isoformat() == "2026-12-14T11:00:00+08:00"
    assert FLOW.count("cron:") == 1


@pytest.mark.parametrize("run,health,status", [
    ({}, None, "not_created"),
    ({**RUN, "created_at": "2026-12-13T14:00:00Z"}, HEALTH, "not_created"),
    ({**RUN, "status": "queued"}, None, "queued"),
    ({**RUN, "status": "in_progress"}, None, "running"),
    (RUN, {}, "missing_self_check"),
    (RUN, {**HEALTH, "date_bj": "2026-12-13"}, "missing_self_check"),
    (RUN, HEALTH, "published_abnormal"),
    (RUN, {**HEALTH, "overall_status": "healthy"}, "healthy"),
    (RUN, {**HEALTH, "run": {"deploy_status": "failure"}}, "not_published"),
])
def test_distinguish_delay_from_real_alarm(run, health, status):
    timing = production_timing(PLAN, run, health=health)
    assert timing["status"] == status
    if status in {"not_created", "queued"}:
        assert timing["started_at"] is None
    if status in {"not_created", "queued", "running", "missing_self_check"}:
        assert timing["self_check_at"] is None


def test_times_use_same_attempt_and_receipt_not_job_end():
    job = {"name": "notify", "run_id": 124, "run_attempt": 1, "head_sha": RUN["head_sha"],
           "completed_at": "2026-12-14T01:26:59Z",
           "steps": [{"name": "Push digest to Feishu", "completed_at": "2026-12-14T01:23:54Z",
                      "status": "completed", "conclusion": "success"}]}
    client = SimpleNamespace(repo="org/repo", gh=lambda *args: json.dumps({"jobs": [job]}))
    def observe(report):
        return production_timing(PLAN, RUN, health=HEALTH, report=report, client=client)
    measured = observe(REPORT)
    assert measured["ready_by_0930"] is True
    assert measured["notified_at"] == "2026-12-14T09:23:54+08:00"
    assert measured["self_check_at"] == "2026-12-14T09:28:00+08:00"
    assert "飞书推送09:23" in measured["summary"]
    assert observe({"feishu_push_status": {"status": "already_sent"}})["notified_at"] is None
    job["run_attempt"] = 2
    assert observe(REPORT)["notified_at"] is None
    client.gh = lambda *args: (_ for _ in ()).throw(OSError("断网"))
    assert observe(REPORT)["status"] == "published_abnormal" and observe(REPORT)["notified_at"] is None


def test_self_check_generated_in_time_but_archive_late():
    late = {**RUN, "_artifacts": [{"name": "robtaxi-health-124-1", "created_at": "2026-12-14T01:30:01Z"}]}
    timing = production_timing(PLAN, late, health=HEALTH)
    assert timing["ready_by_0930"] is False and "归档晚于" in timing["summary"]


def test_historical_plan_and_late_creation_are_separate():
    old = {**RUN, "created_at": "2026-12-13T14:14:32Z", "run_started_at": "2026-12-13T14:14:32Z"}
    client = SimpleNamespace(repo="org/repo", gh=lambda *a: "cron: '0 1 * * *'")
    previous = backfill_timing(client, old, {**HEALTH, "date_bj": "2026-12-13"}, {})
    assert previous["scheduled_at"] == "2026-12-13T09:00:00+08:00"
    assert "创建已晚于" in previous["summary"]
    assert production_timing(PLAN, old)["status"] == "not_created"


def test_inflight_today_still_reads_completed_reports_in_order(tmp_path, monkeypatch):
    monkeypatch.setattr(entry, "scheduled_time", lambda *_: PLAN)
    waiting = {**RUN, "status": "queued"}
    old = {**RUN, "id": 123, "created_at": "2026-12-13T14:00:00Z"}
    older = {**RUN, "id": 122, "created_at": "2026-12-12T14:00:00Z"}
    def api(url):
        if url.endswith(entry.WORKFLOW):
            return {"path": ".github/workflows/" + entry.WORKFLOW, "id": 10}
        assert "branch=main&event=schedule" in url
        if "created=" in url:
            return {"workflow_runs": [old, older, {**older, "id": 121}]}
        return {"workflow_runs": [old] if "status=completed" in url else [waiting]}
    proof = {"event": "source_report_consumed", "production_run_id": "121", "attempt": 1,
             "production_date": "2026-12-11", "global_state_valid": True}
    client = SimpleNamespace(lane="fault", repo="org/repo", run_id="morning", api=api, events=lambda: [proof], budget=None)
    monkeypatch.setattr(entry, "source_inputs", lambda *_: (None, None))
    observed = entry.sync_health(client, {}, tmp_path, phase="current")
    assert observed["production_timing"]["status"] == "queued"
    assert [r["production_run_id"] for r in observed["reports"]] == ["122", "123"]
    assert json.loads((tmp_path / "progress.json").read_text())["production_timing"] == observed["production_timing"]


@pytest.mark.parametrize("hour,minute,status", [(2, 59, "waiting"), (3, 0, "overdue")])
def test_verified_yesterday_not_evidence_of_zero_incidents_today(hour, minute, status):
    timing = production_timing(PLAN, {**RUN, "status": "queued"})
    decision = {"run_id": "123", "date_bj": "2026-12-13", "incidents": {},
                "run_evidence": {"event_name": "schedule", "health_report_available": True}}
    receipt = {"mode": "apply", "complete": True, "development_run_id": "test",
               "decision_digest": digest(decision), "official_state": {"complete": True}}
    result = build_outcome(policy=load_policy(), state={"tasks": [], "production_timing": timing},
                           decision=decision, receipt=receipt, events=[], workflow=FLOW, trigger="schedule",
                           now=NOW.replace(hour=hour, minute=minute),
                           run_started={"run_id": "test", "lane": "fault", "slot": "09:30", "at": NOW.isoformat()})
    assert result["evidence_status"] == status and result["production_timing"] == timing
    assert result["production_date"] == "2026-12-13" and result["health_evidence_status"] == "unknown"
    assert result["health_severity"] == "unknown" and not result["incident_count_known"]

def test_morning_target_miss_does_not_change_overdue_deadline():
    assert production_timing(PLAN, {}, observed_at=NOW)["ready_by_0930"] is False
    assert production_timing(PLAN, {}, observed_at=PLAN)["ready_by_0930"] is None


@pytest.mark.parametrize("same_run", [True, False])
def test_only_this_fault_run_reaches_formal_outcome(tmp_path, monkeypatch, same_run):
    from test_development_finalization import Client, setup
    from app.development_outcomes import finalize_run
    client = Client()
    client.run_started.update(lane="fault", slot="09:30", trigger="manual")
    directory = setup(tmp_path, monkeypatch, client)
    (directory / "health").mkdir(parents=True)
    timing = production_timing(PLAN, {}, observed_at=NOW)
    (directory / "health/progress.json").write_text(json.dumps({
        "phase": "current", "development_run_id": client.run_id if same_run else "prior",
        "production_timing": timing}))
    completed = finalize_run(client, "waiting_production")
    assert completed["finished"] and not client.calls
    reported = next(row["result"] for row in client.rows if row["event"] == "run_outcome")
    assert reported.get("production_timing") == (timing if same_run else None)
