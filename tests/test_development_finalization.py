"""失败收尾必须留证据、报送或明确离线，并保持释放顺序。"""
from datetime import datetime, timedelta, timezone
from copy import deepcopy
import json
from pathlib import Path
from contextlib import contextmanager, nullcontext
from zoneinfo import ZoneInfo

import pytest

from app import development_cycle as cycle
from app.development_outcomes import finalize_run, build_outcome, render_outcome
from app.development_policy import DevelopmentError, digest


class Client:
    def __init__(self):
        self.run_id = "finalize-test-run"; self.rows = []; self.calls = []
        self.policy = {**cycle.load_policy(), "mode": "active"}
        self.run_started = {"run_id": self.run_id, "at": datetime.now(timezone.utc).isoformat(), "trigger": "schedule"}
        self.budget = type("Budget", (), {"check": lambda s: None, "remaining": lambda s: 1800})()
    def events(self): return deepcopy(self.rows)
    def append(self, row): self.rows.append(row)
    def gh(self, *args): self.calls.append(args)


def setup(tmp_path, monkeypatch, c):
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle, "assert_trusted_checkout", lambda client: "a" * 40)
    monkeypatch.setattr(cycle, "snapshot", lambda *a: {"tasks": [], "next_action": None})
    def finish(client, outcome, *, events=None):
        event = {"event": "run_finished", "run_id": client.run_id, "outcome": outcome}
        client.append(event);return event
    monkeypatch.setattr(cycle, "finish_run", finish)
    workflows = tmp_path / ".github/workflows"; workflows.mkdir(parents=True)
    (workflows / "robtaxi-digest-pages.yml").write_text("schedule:\n - cron: '0 1 * * *'\n")
    return tmp_path / ".local/robtaxi-development/runs" / c.run_id


@pytest.mark.parametrize("lost_response", [False, True])
def test_split_evening_dispatch_only_after_release_without_rewriting_outcome(tmp_path, monkeypatch, lost_response):
    c = Client()
    root = setup(tmp_path, monkeypatch, c)
    c.run_started.update(lane="fault", slot="21:30")

    def dispatch(*args):
        assert c.rows[-1]["event"] == "run_finished"
        assert "notification_only=true" in args
        c.calls.append(args)
        if lost_response:
            raise DevelopmentError("通知派发结果未知")

    c.gh = dispatch
    result = finalize_run(c, "no_eligible_task")
    assert [r["event"] for r in c.rows] == ["run_outcome", "run_finished"]
    assert result["outcome"] == c.rows[-1]["outcome"] == "no_eligible_task"
    assert len(c.calls) == 1 and bool(result["reporting_error"]) == lost_response
    assert json.loads((root / "completion.json").read_text())["notification_dispatch"] == (
        "pending_cloud_outbox" if lost_response else "requested")


def test_split_evening_release_failure_never_dispatches_early_digest(tmp_path, monkeypatch):
    c = Client()
    setup(tmp_path, monkeypatch, c)
    c.run_started.update(lane="fault", slot="21:30")

    def interrupted(client, outcome):
        raise DevelopmentError("收尾未确认")

    monkeypatch.setattr(cycle, "finish_run", interrupted)
    result = finalize_run(c, "no_eligible_task")
    assert not result["finished"] and not c.calls
    assert [r["event"] for r in c.rows] == ["run_outcome"]
    setup(tmp_path / "recovery", monkeypatch, c)
    recovered = finalize_run(c, "no_eligible_task")
    assert recovered["finished"] and len(c.calls) == 1
    assert [r["event"] for r in c.rows] == ["run_outcome", "run_finished"]


def test_budget_exhausted_evening_releases_then_dispatches_with_remaining_time(tmp_path, monkeypatch):
    c = Client()
    setup(tmp_path, monkeypatch, c)
    c.run_started.update(event="run_started", lane="fault", slot="21:30", deadline="2099-12-14T21:55:00+08:00")
    c.rows.append(c.run_started)
    c.budget.remaining = lambda: 80
    result = finalize_run(c, "budget_exhausted", quick=True)
    assert result["finished"] and c.rows[-1]["event"] == "run_finished"
    assert c.rows[-1]["outcome"] == "budget_exhausted"
    assert len(c.calls) == 1 and "notification_only=true" in c.calls[0]


def test_failed_health_sync_generates_formal_daily_before_finish(tmp_path, monkeypatch):
    c = Client(); root = setup(tmp_path, monkeypatch, c)
    result = finalize_run(c, "failed", error="旧事故记录失配")
    assert result["finished"] and result["reporting_complete"]
    assert c.rows[-1]["event"] == "run_finished" and c.rows[-1]["outcome"] == "failed"
    report = next(r["result"] for r in c.rows if r["event"] == "run_outcome")
    assert report["inspection"] == "incomplete" and report["requires_attention"]
    assert any(r["event"] == "notification_requested" for r in c.rows)
    assert all("notification_only=true" in args for args in c.calls)
    assert (root / "completion.json").exists() and (root / "daily.md").exists()


@pytest.mark.parametrize("initial_outcome", ["failed", "no_eligible_task"])
def test_outbox_failure_is_visible_and_does_not_prevent_finish(tmp_path, monkeypatch, initial_outcome):
    c = Client(); root = setup(tmp_path, monkeypatch, c); append = c.append
    def failing(row):
        if row["event"] == "notification_requested": raise DevelopmentError("写入失败")
        append(row)
    c.append = failing
    result = finalize_run(c, initial_outcome)
    assert result["finished"] and not result["reporting_complete"] and result["reporting_error"]
    assert c.rows[-1]["event"] == "run_finished" and c.rows[-1]["outcome"] == "failed" and c.calls == []
    saved = json.loads((root / "completion.json").read_text())
    assert saved["reporting_error"] and saved["outcome"] == "failed"


def test_expired_lease_saves_local_context_without_formal_writes(tmp_path, monkeypatch):
    c = Client(); root = setup(tmp_path, monkeypatch, c)
    def expired(): raise DevelopmentError("租约到期")
    c.budget.check = expired
    result = finalize_run(c, "failed")
    assert result["local_only"] and not result["finished"] and c.rows == []
    assert json.loads((root / "completion.json").read_text())["finalization_error"]


def test_dispatch_unknown_keeps_outbox_and_does_not_retry(tmp_path, monkeypatch):
    c = Client(); setup(tmp_path, monkeypatch, c)
    def dispatch(*a):
        c.calls.append(a);raise DevelopmentError("响应丢失")
    c.gh = dispatch
    result = finalize_run(c, "failed")
    assert result["finished"] and result["reporting_complete"] and result["reporting_error"]
    assert len(c.calls) == 1
    assert any(r["event"] == "notification_requested" for r in c.rows)


def test_manual_finish_does_not_consume_daily_slot(tmp_path, monkeypatch):
    c = Client(); setup(tmp_path, monkeypatch, c)
    result = finalize_run(c, "no_eligible_task", trigger="manual")
    assert result["finished"] and not c.calls
    assert not any(r["event"] == "notification_requested" for r in c.rows)


def test_one_off_finish_keeps_manual_trigger_even_if_schedule_is_requested(tmp_path, monkeypatch):
    client = Client()
    client.run_started.update(trigger="manual", one_off_test_at="2026-11-11T16:00:00+08:00")
    setup(tmp_path, monkeypatch, client)
    result = finalize_run(client, "no_eligible_task", trigger="schedule")
    formal = next(r["result"] for r in client.rows if r["event"] == "run_outcome")
    assert result["finished"] and formal["trigger"] == "manual"
    assert not client.calls
    assert not any(r["event"] == "notification_requested" for r in client.rows)


def test_partial_inspection_and_block_reason_are_visible():
    now = datetime.now(timezone.utc); c = Client()
    decision = {"run_id": "100", "date_bj": now.astimezone(ZoneInfo('Asia/Shanghai')).date().isoformat(),
                "run_evidence": {"event_name": "schedule", "health_report_available": True}, "incidents": {}, "actions": []}
    blocked = {"incident_key": "source:miit:date", "source_id": "miit", "status": "blocked", "reason": "旧记录待核对"}
    receipt = {"complete": False, "mode": "apply", "development_run_id": c.run_id,
               "global_state_valid": True, "decision_digest": digest(decision),
               "item_results": [{"status": "synced"}, blocked], "blocked_incidents": [blocked]}
    result = build_outcome(policy=c.policy, state={"tasks": [], "next_action": None}, decision=decision,
        receipt=receipt, events=[], run_started=c.run_started, now=now, workflow="cron: '0 1 * * *'", trigger="schedule")
    assert result["inspection"] == "partial" and result["requires_attention"]
    assert "部分完成" in render_outcome(result) and "旧记录待核对" in render_outcome(result)


def test_health_sync_error_automatically_enters_failed_finalization(tmp_path, monkeypatch):
    from app import health_loop_sync as sync, development_outcomes as outcomes, development_runtime as runtime
    import sys
    c = Client(); called = []
    @contextmanager
    def scope(*args): yield c
    def failing(*args): raise sync.SyncError("正式同步失败")
    monkeypatch.setattr(sync, "sync_run_scope", scope)
    monkeypatch.setattr(sync, "sync_main", failing)
    monkeypatch.setattr(runtime, "repository_lock", lambda *a: nullcontext())
    monkeypatch.setattr(outcomes, "finalize_run", lambda *a, **kw: called.append((a, kw)))
    monkeypatch.setattr(sys, "argv", ["health-sync", "--decision", str(tmp_path / "decision.json"),
        "--mode", "apply", "--out", str(tmp_path / "sync.json"), "--run-id", c.run_id])
    assert sync.main() == 1
    assert len(called) == 1 and called[0][0] == (c, "failed")
    assert called[0][1]["error"] == "正式同步失败"


def test_explicit_failed_finish_has_failed_heading_even_without_exception(tmp_path, monkeypatch):
    c = Client()
    root = setup(tmp_path, monkeypatch, c)
    finalize_run(c, "failed", stop_reason="第二份报告没有完整回执")
    result = next(e["result"] for e in c.rows if e["event"] == "run_outcome")
    assert result["conclusion"] == "execution_failed" and result["requires_attention"]
    assert result["advancement_reason"] == "第二份报告没有完整回执"
    assert "研发执行失败" in (root / "daily.md").read_text().splitlines()[0]


@pytest.fixture
def checkpoint_cli(tmp_path, monkeypatch):
    """从命令入口重放 #190。只替换正式状态存储、工作区和网络，保留原运行校验。"""
    from app import development_outcomes
    from types import SimpleNamespace

    now = datetime.now(timezone.utc)
    client = cycle.GitHub(cycle.load_policy())
    run_id = "pony-review-run"
    deadline = (now + timedelta(minutes=12)).isoformat()
    contract = {"issue": 190}
    review = {"head_sha": "6" * 40, "base_sha": "3" * 40, "contract_digest": digest(contract),
              "verdict": "approve", "evidence": ["定向回归、固定输入及业务范围核验通过"]}
    claim = {"event": "task_claimed", "issue": 190, "action": "review", "run_id": run_id,
             "key": "claim-190", "contract_digest": digest(contract), "lease_until": deadline}
    control = [{"event": "run_started", "run_id": run_id, "key": "run:" + run_id, "at": now.isoformat(),
                "trigger": "schedule", "deadline": deadline, "policy_schema": client.policy["schema_version"]}, claim]
    task = {"number": 190, "state": "OPEN", "contract": contract, "contract_digest": digest(contract),
            "review_needed": True, "events": [], "open_pr": {"number": 191, "headRefOid": review["head_sha"],
            "createdAt": (now - timedelta(days=1)).isoformat()}}
    state = {"tasks": [task], "events": control, "main_sha": review["base_sha"]}
    calls = []
    monkeypatch.setattr(cycle, "ROOT", tmp_path)
    monkeypatch.setattr(cycle, "repository_lock", lambda repo: nullcontext())
    monkeypatch.setattr(cycle, "GitHub", lambda policy: client)
    monkeypatch.setattr(client, "events", lambda: calls.append("read") or control)
    monkeypatch.setattr(client, "append", lambda e, issue: task["events"].append(e))
    monkeypatch.setattr(client, "label", lambda issue, label: calls.append(label))
    monkeypatch.setattr(cycle, "assert_trusted_checkout", lambda c: state["main_sha"])
    monkeypatch.setattr(cycle, "snapshot", lambda c, policy, issue: state)
    monkeypatch.setattr(development_outcomes, "finalize_run", lambda c, outcome, **kw: calls.append(outcome))

    def submit(payload, *opts):
        path = tmp_path / "event.json"
        path.write_text(payload if isinstance(payload, str) else json.dumps(payload))
        monkeypatch.setattr("sys.argv", ["development_cycle", "checkpoint", "--issue", "190",
                                        "--event", str(path), "--run-id", run_id, *opts])
        return cycle.main()
    return SimpleNamespace(submit=submit, client=client, calls=calls, control=control, task=task,
                           review=review, run_id=run_id, deadline=deadline)


def test_flat_review_then_corrected_in_same_run(checkpoint_cli, capsys):
    case = checkpoint_cli
    assert case.submit({"event": "review", **case.review}) == 3
    assert "review" in capsys.readouterr().err
    assert not case.calls and not case.task["events"]
    fixed = {"event": "review", "review": case.review}
    assert case.submit(fixed) == 0
    assert case.client.run_started["deadline"] == case.deadline
    assert case.calls == ["read", "review"]
    assert case.task["events"][0]["run_id"] == case.run_id
    assert case.task["events"][0]["claim_key"] == "claim-190"
    assert case.submit(fixed) == 0
    assert len(case.task["events"]) == 1
    assert "failed" not in case.calls


@pytest.mark.parametrize("bad", ["{", [], {"event": "contract"}, {"event": "checkpoint", "stage": []},
                                 {"event": "run_failed", "stage": "blocked", "summary": "未说明 changed"},
                                 {"event": "run_failed", "stage": "blocked", "summary": "原因错误",
                                  "changed": False, "reason": {}},
                                 {"event": "review", "review": {"verdict": "approve", "evidence": ["  "]}},
                                 {"event": "review", "review": {"verdict": "changes_requested", "evidence": ["补测"]}}])
def test_checkpoint_local_format_error_does_not_contact_github(checkpoint_cli, capsys, bad):
    case = checkpoint_cli
    assert case.submit(bad) == 3
    error = json.loads(capsys.readouterr().err)
    assert error["error"] == "invalid_checkpoint_input" and error["submitted"] is False
    assert not case.calls and not case.task["events"]


def test_checkpoint_check_only_never_submits_or_creates_receipt(checkpoint_cli, tmp_path, capsys):
    case = checkpoint_cli
    assert case.submit({"event": "review", "review": case.review}, "--check-only") == 0
    assert json.loads(capsys.readouterr().out) == {"action": "checkpoint", "input_valid": True, "submitted": False}
    assert not case.calls and not case.task["events"] and not (tmp_path / ".local").exists()


def test_correcting_structure_preserves_negative_verdict(checkpoint_cli):
    case = checkpoint_cli
    review = dict(case.review, verdict="changes_requested", evidence=["未覆盖空页面，需要补测"])
    assert case.submit({"event": "review", **review}) == 3
    assert case.submit({"event": "review", "review": review}) == 0
    assert case.task["events"][0]["verdict"] == "changes_requested"
    assert case.calls == ["read", "planning"]


def test_checkpoint_lock_rejection_precedes_local_correction(checkpoint_cli, monkeypatch, capsys):
    def busy(repo):
        raise DevelopmentError("已有研发调度运行")
    monkeypatch.setattr(cycle, "repository_lock", busy)
    assert checkpoint_cli.submit("{") == 1
    assert "已有研发调度运行" in capsys.readouterr().err
    assert not checkpoint_cli.calls and not checkpoint_cli.task["events"]


def test_checkpoint_remote_read_denied_is_not_a_format_error(checkpoint_cli, monkeypatch, capsys):
    case = checkpoint_cli
    def denied():
        raise PermissionError("无权读取正式记录")
    monkeypatch.setattr(case.client, "events", denied)
    assert case.submit({"event": "review", "review": case.review}) == 1
    assert "STOP" in capsys.readouterr().err
    assert not case.task["events"]


def test_bad_contract_field_is_local_but_unsafe_path_is_a_hard_stop(checkpoint_cli, capsys):
    case = checkpoint_cli
    contract = {"schema_version": "robtaxi-execution-v1", "issue": 190, "version": 1,
                "base_sha": case.review["base_sha"], "risk": "Medium", "risk_reason": "单一来源",
                "goal": "恢复小马新闻抓取", "acceptance": ["连续两次健康"], "tests": ["定向测试"],
                "relevant_paths": ["sources.json"], "allowed_paths": ["sources.json"],
                "dependencies": [], "reserved_decisions": [], "rollback_conditions": ["样本回归失败"],
                "production": {"kind": [], "source_id": "pony_news_structured", "checks": ["抓取非空"]}}
    payload = {"event": "contract", "contract": contract}
    assert case.submit(payload) == 3
    assert not case.calls
    contract["production"]["kind"] = "source"
    contract["base_sha"] = int(case.review["base_sha"])
    assert case.submit(payload) == 3
    assert not case.calls
    contract["base_sha"] = case.review["base_sha"]
    contract["allowed_paths"] = ["../sources.json"]
    assert case.submit(payload) == 1
    assert "越界路径" in capsys.readouterr().err
    assert case.calls == ["read", "failed"] and not case.task["events"]


@pytest.mark.parametrize("stop", ["head_sha", "base_sha", "contract_digest", "paused", "same_day",
                                  "finished", "expired", "other_owner", "unknown_write"])
def test_corrected_checkpoint_cannot_bypass_formal_checks(checkpoint_cli, capsys, monkeypatch, stop):
    case = checkpoint_cli
    assert case.submit({"event": "review", **case.review}) == 3
    capsys.readouterr()
    now = datetime.now(timezone.utc)
    if stop in case.review:
        case.review[stop] = "f" * len(case.review[stop])
    elif stop == "paused":
        case.task["labels"] = ["automation:paused"]
    elif stop == "same_day":
        case.task["open_pr"]["createdAt"] = now.isoformat()
    elif stop == "finished":
        case.control.append({"event": "run_finished", "run_id": case.run_id})
    elif stop == "expired":
        case.control[0]["deadline"] = (now - timedelta(seconds=1)).isoformat()
    elif stop == "other_owner":
        case.control[1]["run_id"] = "other-run"
    elif stop == "unknown_write":
        def lost_reply(event, issue):
            case.task["events"].append(event)
            raise DevelopmentError("写入响应丢失")
        monkeypatch.setattr(case.client, "append", lost_reply)
    assert case.submit({"event": "review", "review": case.review}) == 1
    assert "STOP" in capsys.readouterr().err
    assert len(case.task["events"]) == (1 if stop == "unknown_write" else 0)
    assert "review" not in case.calls
    if stop != "finished":
        assert case.calls.count("failed") == 1


def test_project_read_limit_preserves_control_ledger_and_pending_delivery(tmp_path, monkeypatch):
    c = Client()
    root = setup(tmp_path, monkeypatch, c)
    def limited(*args):
        raise DevelopmentError("Project 限流")
    monkeypatch.setattr(cycle, "snapshot", limited)
    c.rows.append({"event": "delivery", "key": "delivery-73", "issue": 73, "pr": 86, "merge_sha": "filter",
                   "contract_digest": "contract-73", "production": {"kind": "task"}})
    result = finalize_run(c, "failed")
    assert result["finished"]
    saved = json.loads((root / "outcome.json").read_text())
    assert saved["conclusion"] == "execution_failed" and saved["waiting_production"] == [73]
    assert not saved["delivery_inventory_complete"]
    assert "已登记待验收：#73；清单待核对" in (root / "daily.md").read_text()


def test_cloud_rejects_manual_review(checkpoint_cli):
    case = checkpoint_cli
    case.control[0]["trigger"] = "manual"
    assert case.submit({"event":"review","review":case.review}) == 1
    assert not case.task["events"]
