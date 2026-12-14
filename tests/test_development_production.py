"""生产适配器使用固定Actions证据测试，不创建或触发线上运行。"""
from __future__ import annotations

import copy
from datetime import datetime, timezone

import pytest

from app.development_cycle import load_policy
from app.development_policy import digest, select_tasks
from app.development_production import (LEGACY_FIELDS, collect_evidence, evaluate_report, reconcile_production)


def contract():
    return {"schema_version": "robtaxi-execution-v1", "issue": 69, "version": 1, "base_sha": "a" * 40,
            "goal": "移除兼容空字段", "acceptance": ["不再生成且旧输入可读"], "allowed_paths": ["app/report.py"],
            "relevant_paths": ["app/report.py"], "risk": "High", "risk_reason": "共享格式", "dependencies": [],
            "tests": ["pytest"], "production": {"kind": "task", "checks": ["正常生产"]},
            "rollback_conditions": ["报告解析失败"], "reserved_decisions": []}


def report():
    return {"html_output": "site/index.html", "stage_status": {"render": "success", "notify": "success"},
            "feishu_push_status": {"final_status": "success"}, "wecom_push_status": {"final_status": "already_sent"}}


def jobs():
    return [{"id": n, "name": name, "status": "completed", "conclusion": "success"}
            for n, name in enumerate(("build", "deploy", "notify"), 1)]


def test_report_acceptance_ignores_unrelated_health_failure():
    assert evaluate_report("report_compat_v1", contract(), report(), jobs() + [
        {"id": 9, "name": "self_check", "conclusion": "failure", "status": "completed"}]) is True
    for field in LEGACY_FIELDS:
        assert evaluate_report("report_compat_v1", contract(), {**report(), field: None}, jobs()) is False
    assert evaluate_report("report_compat_v1", contract(), report(), []) is None
    broken = report()
    broken["wecom_push_status"]["final_status"] = "failed"
    assert evaluate_report("report_compat_v1", contract(), broken, jobs()) is False
    assert evaluate_report("unknown", contract(), report(), jobs()) is None


def test_source_must_participate_and_have_health_report():
    c = contract()
    c["production"] = {"kind": "source", "source_id": "src", "checks": ["两次"]}
    health = {"source_report": {"available": True}, "findings": []}
    assert evaluate_report("source_health_v1", c, report(), jobs(), health) is None
    r = {**report(), "source_stats": [{"source_id": "src", "status": "healthy"}]}
    assert evaluate_report("source_health_v1", c, r, jobs(), None) is None
    assert evaluate_report("source_health_v1", c, r, jobs(), health) is True


@pytest.mark.parametrize("health,status", [
    ({"source_report": {"available": False}, "findings": []}, "ok"),
    ({"source_report": {"available": True}, "findings": [{"check_id": "self_check_internal_failure"}]}, "ok"),
    ({"source_report": {"available": True}, "findings": []}, "skipped"),
])
def test_invalid_or_unexecuted_source_is_unknown(health, status):
    expected = {"production": {"kind": "source", "source_id": "src"}}
    assert evaluate_report("source_health_v1", expected, {"source_stats": [{"source_id": "src", "status": status}]}, [], health) is None


def test_collector_filters_non_adopted_and_manual_runs(monkeypatch):
    policy = load_policy()
    base = {"id": 1, "run_attempt": 1, "workflow_id": 22, "event": "schedule", "head_branch": "main",
            "created_at": "2026-09-24T03:00:00Z", "status": "completed", "head_sha": "c" * 40}
    runs = [base, {**base, "id": 2, "event": "workflow_dispatch"},
            {**base, "id": 3, "head_sha": "d" * 40}, {**base, "id": 4, "workflow_id": 33},
            {**base, "id": 5, "status": "in_progress"}]
    class Fake:
        def api(self, path):
            if "/compare/" in path:
                return {"status": "identical" if path.endswith("c" * 40) else "behind"}
            return {"id": 22, "path": ".github/workflows/robtaxi-digest-pages.yml"}
    def page(client, path, field):
        return {"workflow_runs": runs, "jobs": jobs(), "artifacts": []}[field]
    monkeypatch.setattr("app.development_production.pages", page)
    monkeypatch.setattr("app.development_production.artifact_json", lambda *args: (report(), "report-sha"))
    pr = {"merged_at": "2026-09-23T03:00:00Z", "merge_commit_sha": "c" * 40}
    evidence = collect_evidence(Fake(), policy, pr, contract(), "report_compat_v1")
    assert [e["id"] for e in evidence] == [1]
    assert evidence[0]["acceptance_passed"] is True
    monkeypatch.setattr("app.development_production.artifact_json", lambda *args: (None, None))
    evidence = collect_evidence(Fake(), policy, pr, contract(), "report_compat_v1")
    assert not evidence[0]["artifacts_complete"]


class ProductionClient:
    def __init__(self):
        c = contract()
        self.row = {"number": 69, "type": "优化", "status": "观察中", "state": "OPEN", "labels": []}
        self.history = [{"event": "contract", "producer": "codex-scheduled", "contract": c},
                        {"event": "delivery", "pr": 116, "merge_sha": "b" * 40, "head_sha": "c" * 40,
                         "contract_digest": digest(c)}]
        self.control = []
        self.writes = []
        self.budget = type("Budget", (), {"check": lambda self: None})()
    def tasks(self):
        return [self.row]
    def task(self, n):
        return self.row
    def events(self, n=None):
        return self.control if n is None else self.history
    def api(self, path):
        return {"merged": True, "merge_commit_sha": "b" * 40, "merged_at": "2026-09-23T03:00:00Z",
                "head": {"sha": "c" * 40, "repo": {"full_name": load_policy()["repository"]}}, "base": {"ref": "main"}}
    def append(self, event, issue=None):
        (self.control if issue is None else self.history).append(event)
        self.writes.append(event["event"] if issue else "control:" + event["event"])
    def gh(self, *args):
        self.writes.append(args[:2])
        self.row["state"] = "CLOSED" if args[1] == "close" else "OPEN"
    def label(self, n, label):
        self.writes.append(label)


def evidence(n=1, **changes):
    return {"id": n, "created_at": f"2026-09-{23+n}T03:00:00Z", "event": "schedule", "contains_merge": True,
            "artifacts_complete": True, "acceptance_passed": True, "sources_executed": [], **changes}


def test_close_after_verified_and_resume_partial_status(monkeypatch):
    client = ProductionClient()
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: "b" * 40)
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *args: [evidence()])
    calls = []
    def status(policy, number, value):
        calls.append(value)
        if len(calls) == 1:
            raise OSError("状态写入中断")
        client.row["status"] = value
    monkeypatch.setattr("app.development_cycle.set_status", status)
    with pytest.raises(OSError):
        reconcile_production(client, load_policy(), apply=True)
    assert client.writes == ["production_verified", "control:production_verified", ("issue", "close")]
    reconcile_production(client, load_policy(), apply=True)
    assert client.writes == ["production_verified", "control:production_verified", ("issue", "close")]
    assert client.row["status"] == "已完成"


@pytest.mark.parametrize("rows", [[], [evidence(artifacts_complete=False)], [evidence(contains_merge=False)]])
def test_incomplete_evidence_never_closes(monkeypatch, rows):
    client = ProductionClient()
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: "b" * 40)
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *args: rows)
    result = reconcile_production(client, load_policy(), apply=True)
    assert result["results"][0]["status"] == "observing"
    assert client.writes == []


def test_unknown_verifier_and_dry_run_never_write(monkeypatch):
    client = ProductionClient()
    policy = load_policy()
    policy["production_verifiers"] = {}
    assert reconcile_production(client, policy)["results"][0]["status"] == "no_trusted_verifier"
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *args: [evidence()])
    assert reconcile_production(client, load_policy())["results"][0]["status"] == "complete"
    assert client.writes == []


def test_failure_requeues_not_closes(monkeypatch):
    client = ProductionClient()
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: "b" * 40)
    monkeypatch.setattr("app.development_cycle.set_status", lambda p, n, s: client.row.update(status=s))
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *args: [evidence(acceptance_passed=False)])
    result = reconcile_production(client, load_policy(), apply=True)
    assert result["results"][0]["status"] == "requeue"
    assert client.writes == ["production_requeue", "control:production_requeue", "planning"]
    assert client.row["status"] == "待办" and client.row["state"] == "OPEN"


def test_no_observation_resumes_close_without_artifacts(monkeypatch):
    client = ProductionClient()
    client.history[0]["contract"]["production"] = {"kind": "none", "checks": ["文档验证"]}
    client.history[1]["contract_digest"] = digest(client.history[0]["contract"])
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: "b" * 40)
    monkeypatch.setattr("app.development_cycle.set_status", lambda p, n, s: client.row.update(status=s))
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *args: pytest.fail("文档无需生产产物"))
    assert reconcile_production(client, load_policy(), apply=True)["results"][0]["status"] == "complete"
    assert client.row["state"] == "CLOSED" and client.row["status"] == "已完成"


def task(n, **changes):
    return {"number": n, "state": "OPEN", "type": "Bug", "priority": "P2", "target": "本周", "status": "待办",
            "contract": {"valid": True}, "labels": [], "blockers": [], "assignees": 1, **changes}


def test_p0_cross_stage_and_blocker_exclusion():
    policy = {**load_policy(), "mode": "active"}
    tasks = [task(1, priority="P3", review_needed=True), task(2, priority="P0", contract=None),
             task(3, priority="P0", blockers=[9], open_pr={"number": 10}), task(4, priority="P0", acceptance_clear=False)]
    assert select_tasks(tasks, policy)["next_action"] == {"kind": "plan", "issue": 2}
    tasks[1]["labels"] = ["automation:paused"]
    assert select_tasks(tasks, policy)["next_action"] == {"kind": "review", "issue": 1}


def test_requested_changes_enters_execute():
    policy = load_policy()
    row = task(69, open_pr={"number": 116}, changes_requested=True)
    assert select_tasks([row], policy)["next_action"] == {"kind": "execute", "issue": 69}
    row.update(changes_requested=False, ci_failed=True)
    assert select_tasks([row], policy)["next_action"] == {"kind": "execute", "issue": 69}

def test_pilot_repairs_only_missing_control_receipt_without_new_production(monkeypatch):
    client = ProductionClient()
    client.row.update(state="CLOSED", status="已完成")
    original = {"event": "production_verified", "key": "verified:69", "issue": 69, "merge_sha": "b"*40,
                "contract_digest": digest(contract()), "verifier": "report_compat_v1", "verifier_version": 1,
                "at": "2026-10-08T02:00:00Z", "_comment_url": "task-proof", "evidence": [evidence()]}
    client.history.append(original)
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "b"*40)
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *a: pytest.fail("不能制造新的恢复观察"))
    for _ in range(2):
        reconcile_production(client, load_policy(), issue=69, apply=True)
    assert client.writes == ["control:production_verified"]
    assert client.control[0] == {k:v for k,v in original.items() if not k.startswith("_")}


PONY = "pony_news_structured"


def pony_client():
    client = ProductionClient()
    client.row["number"] = 190
    contract = client.history[0]["contract"]
    contract.update(issue=190, production={"kind": "source", "source_id": PONY, "checks": ["两次实际抓到内容"]})
    client.history[1].update(issue=190, key="delivery:pony", contract_digest=digest(contract),
                             production=contract["production"])
    key = f"source:{PONY}:consecutive_empty_listing"
    binding = {"name": "source_health_v1", "kind": "source", "source_id": PONY, "issue": 190,
               "incident_key": key, "required_runs": 2}
    queue = {"event": "health_queue_updated", "complete": True, "key": "health-proof", "production_run_id": "100",
             "entries": [{"issue": 190, "source_id": PONY, "incident_key": key, "actionable": True}]}
    client.control += [queue, {"event": "source_verifier_bound", "binding": binding,
                               "key": f"source-verifier:{digest(binding)}", "health_queue_key": queue["key"],
                               "production_run_id": queue["production_run_id"]}, client.history[1].copy()]
    return client


def pony_evidence(n, count, **changes):
    return evidence(n, attempt=1, commit_sha="c" * 40, report_sha256="d" * 64, sources_executed=[PONY],
                    fetched_items=count, **changes)


@pytest.mark.parametrize(("counts", "expected"), [
    ([6, 0], "requeue"), ([0, 0], "requeue"), ([1, 2], "complete"),
    ([1, None, 2], "observing"), ([None, 1, 2], "complete"), ([1, False, 2], "observing"),
])
def test_pony_uses_fetched_items_and_ignores_old_receipts(monkeypatch, counts, expected):
    from app.development_budget import pending_deliveries
    client = pony_client()
    delivery = client.history[1]
    old = {**delivery, "event": "production_verified", "verifier": "source_health_v1", "verifier_version": 1,
           "key": "loose-proof", "evidence": [evidence(1), evidence(2)]}
    client.history.append(old)
    client.control.append(old)
    assert pending_deliveries(client.control) == [delivery]
    rows = [pony_evidence(i, count) for i, count in enumerate(counts, 1)]
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "b" * 40)
    monkeypatch.setattr("app.development_cycle.set_status", lambda c, n, s: client.row.update(status=s))
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *args: rows)
    result = reconcile_production(client, load_policy(), apply=True)
    assert result["results"][0]["status"] == expected
    assert (client.row["state"] == "CLOSED") is (expected == "complete")
    assert bool(pending_deliveries(client.control)) is (expected != "complete")
    if expected == "observing":
        assert client.writes == []
        return
    proof = client.control[-1]
    assert proof["verifier_version"] == 2 and proof["key"].endswith(":v2")
    assert [r["fetched_items"] for r in proof["evidence"]] == counts
    # 中断后只有任务侧回执。重复执行保留原时间、运行编号及数量。
    client.control.pop()
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *args: pytest.fail("中断后直接复核原先的两侧回执"))
    client.row.update(status="观察中", state="OPEN")
    assert reconcile_production(client, load_policy(), apply=True)["results"][0]["status"] == expected
    assert client.control[-1] == proof


@pytest.mark.parametrize(("value", "status", "expected"), [
    (0, "ok", False), (1, "ok", True), (None, "ok", None), ("1", "ok", None),
    (-1, "ok", None), (True, "ok", None), (1, "skipped", None), (2, "silent_dead", False),
])
def test_pony_requires_a_single_participating_row_with_numeric_count(value, status, expected):
    c = pony_client().history[0]["contract"]
    health = {"source_report": {"available": True}, "findings": []}
    row = {"source_id": PONY, "status": status, "fetched_items": value, "selected_items": 0}
    assert evaluate_report("source_health_v1", c, {"source_stats": [row]}, [], health) is expected
    assert evaluate_report("source_health_v1", c, {"source_stats": [row, row]}, [], health) is None
    assert evaluate_report("source_health_v1", c, {"source_stats": [row]}, [], None) is None


def test_pony_requires_distinct_adopted_schedule_runs_and_latest_attempt():
    from app.development_policy import production_status
    c = pony_client().history[0]["contract"]
    first = pony_evidence(1, 1)
    second = pony_evidence(2, 2)
    for extra in (dict(first, attempt=2), dict(second, event="workflow_dispatch"),
                  dict(second, contains_merge=False), dict(second, artifacts_complete=False)):
        assert production_status(c, "sha", [first, extra]) == "observing"
    assert production_status(c, "sha", [first, dict(first, attempt=2, fetched_items=0), second]) == "requeue"
    for gap in (dict(second, artifacts_complete=False), dict(second, contains_merge=False)):
        assert production_status(c, "sha", [first, gap, pony_evidence(3, 3)]) == "observing"


@pytest.mark.parametrize(("pending_id", "state"), [(2, "in_progress"), (3, "queued")])
def test_pony_collector_preserves_pending_schedule_until_latest_attempt_finishes(monkeypatch, pending_id, state):
    from app.development_policy import production_status

    policy = load_policy()
    c = pony_client().history[0]["contract"]
    sha = "c" * 40
    pr = {"merged_at": "2026-09-23T03:00:00Z", "merge_commit_sha": sha}
    runs = [{"id": n, "run_attempt": 2 if n == pending_id else 1, "workflow_id": 22, "event": "schedule",
             "head_branch": "main", "created_at": f"2026-09-{23+n}T03:00:00Z",
             "head_sha": sha, "status": state if n == pending_id else "completed"} for n in (1, 2, 3)]

    class Client:
        def api(self, path):
            if "/compare/" in path:
                return {"status": "identical"}
            return {"id": 22, "path": ".github/workflows/robtaxi-digest-pages.yml"}

    def artifacts(client, run, items, prefix, filename):
        assert run["status"] == "completed"
        if filename == "run_report.json":
            count = 0 if run["id"] == pending_id else 1
            return {"source_stats": [{"source_id": PONY, "status": "ok", "fetched_items": count}]}, "report-hash"
        return {"source_report": {"available": True, "sha256": "report-hash"}, "findings": [],
                "run": {"github_run_id": run["id"], "github_run_attempt": run["run_attempt"], "commit_sha": sha,
                        "repository": policy["repository"], "event_name": "schedule"}}, "health-hash"

    monkeypatch.setattr("app.development_production.pages", lambda client, path, field: runs if field == "workflow_runs" else [])
    monkeypatch.setattr("app.development_production.artifact_json", artifacts)
    evidence = collect_evidence(Client(), policy, pr, c, "source_health_v1")
    assert [row["id"] for row in evidence] == [1, 2, 3]
    assert evidence[pending_id - 1]["attempt"] == 2
    assert evidence[pending_id - 1]["artifacts_complete"] is False
    assert production_status(c, sha, evidence) == "observing"

    runs[pending_id - 1]["status"] = "completed"
    evidence = collect_evidence(Client(), policy, pr, c, "source_health_v1")
    assert production_status(c, sha, evidence) == "requeue"


@pytest.mark.parametrize(("counts", "expected"), [([1, 2], "complete"), ([6, 0], "requeue")])
def test_pony_historical_adoption_rechecks_legacy_proof_and_resumes_same_evidence(monkeypatch, counts, expected):
    from app.development_budget import pending_deliveries
    client = pony_client()
    production = client.history[0]["contract"]["production"]
    adoption = {"event": "historical_delivery_adopted", "issue": 190, "key": "adopted",
                "facts": {"pr": 191, "merge_sha": "b" * 40, "head_sha": "c" * 40,
                          "production": production, "remaining_scope": []}}
    old = {"event": "historical_production_verified", "issue": 190, "key": "historical-verified:adopted",
           "adoption_key": "adopted", "merge_sha": "b" * 40, "verifier": "source_health_v1", "verifier_version": 1}
    client.history = [adoption, old]
    client.control = [*client.control[:2], adoption.copy(), old.copy()]
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "b" * 40)
    monkeypatch.setattr("app.development_cycle.set_status", lambda c, n, s: client.row.update(status=s))
    monkeypatch.setattr("app.development_history.inspect_delivery", lambda *args: {
        "merge_sha": "b" * 40, "head_sha": "c" * 40, "main_sha": "d" * 40})
    monkeypatch.setattr("app.development_production.collect_evidence",
                        lambda *args: [pony_evidence(i, count) for i, count in enumerate(counts, 1)])
    assert pending_deliveries(client.control)[0]["adoption_key"] == "adopted"
    assert reconcile_production(client, load_policy(), 190, apply=True)["results"][0]["status"] == expected
    receipt = client.control.pop()
    assert receipt["key"].endswith(":v2") and [r["fetched_items"] for r in receipt["evidence"]] == counts
    monkeypatch.setattr("app.development_production.collect_evidence", lambda *a: pytest.fail("缺失一侧回执时无需等待新生产"))
    assert reconcile_production(client, load_policy(), 190, apply=True)["results"][0]["status"] == expected
    assert client.control[-1] == receipt
    assert bool(pending_deliveries(client.control)) is (expected != "complete")
