"""跨阶段交付故障注入：不调用GitHub、不修改真实PR。"""
import copy
import json
from datetime import datetime, timedelta, timezone

import pytest

from app.development_cycle import load_policy
from app.development_policy import DevelopmentError
from app.development_recovery import RequestFailure
from scripts.development_delivery import merge, wait_for_ci


class Server:
    def __init__(self, lose_response=False):
        # 继续覆盖旧版本的本地合并和故障恢复。云端专属路径由 test_development_cloud 覆盖。
        self.policy = dict(load_policy(), cloud_merge=False)
        now = datetime.now(timezone.utc)
        self.run_id = "test-delivery"
        deadline = now + timedelta(minutes=20)
        self.budget = type("Budget", (), {"remaining": lambda self: 1200, "check": lambda self: None})()
        self.budget.deadline = deadline
        self.pr = {"number": 116, "state": "open", "draft": True, "merged": False, "head": {
            "sha": "b" * 40, "ref": "codex/development-69", "repo": {"full_name": self.policy["repository"]}},
            "base": {"ref": "main"}, "body": "Primary task: Refs #69"}
        self.control = [{"event": "run_started", "run_id": self.run_id, "at": now.isoformat(),
                         "deadline": deadline.isoformat()},
                        {"event": "task_claimed", "run_id": self.run_id, "issue": 69, "key": "task:today:69", "action": "review",
                         "lease_until": (now + timedelta(minutes=20)).isoformat()}]
        self.history = [{"event": "checkpoint", "stage": "tests_passed", "head_sha": "b" * 40}]
        self.commands = []
        self.lose_response = lose_response
    def api(self, path):
        if "/pulls/" in path:
            return copy.deepcopy(self.pr)
        if "/check-runs" in path:
            rows = [{"id": n, "name": name, "head_sha": "b" * 40, "app": {"slug": "github-actions"},
                     "started_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                     "status": "completed", "conclusion": "success"}
                    for n, name in enumerate(self.policy["required_checks"], 1)]
            rows.append({**rows[0], "id": 0, "started_at": "2020-01-01T00:00:00Z", "conclusion": "failure"})
            return {"total_count": len(rows), "check_runs": rows}
        raise AssertionError(path)
    def main_sha(self):
        return "a" * 40
    def events(self, issue=None):
        return self.control if issue is None else self.history
    def append(self, event, issue=None):
        (self.control if issue is None else self.history).append(event)
    def gh_read(self, *args):
        assert args[:2] == ("pr", "view")
        return json.dumps({"mergeStateStatus": "CLEAN", "headRefOid": "b" * 40})
    def gh(self, *args):
        self.commands.append(args[:2])
        if args[:2] == ("pr", "ready"):
            self.pr["draft"] = False
        elif args[:2] == ("pr", "merge"):
            self.pr.update(merged=True, merge_commit_sha="c" * 40,
                           merged_at=datetime.now(timezone.utc).isoformat())
            if self.lose_response:
                raise RequestFailure(["gh", "pr", "merge"], "EOF", 1, 5)
        else:
            raise AssertionError(args)


@pytest.mark.parametrize("lose_response", [False, True])
def test_review_to_ready_ci_merge_and_receipt(monkeypatch, lose_response):
    client = Server(lose_response)
    # 历史交付续修，覆盖预留、丢失合并响应、双边回执和验收退出全路径。
    from app.development_budget import pending_deliveries, delivery_token
    adoption = {"event": "historical_delivery_adopted", "issue": 69, "key": "old-binding",
                "facts": {"pr": 99, "merge_sha": "old", "production": {"kind": "task"},
                          "impact_keys": ["shared:production"]}}
    client.control += [adoption, {"event": "historical_production_requeue", "issue": 69,
                                 "merge_sha": "old", "adoption_key": "old-binding"}]
    old_token = delivery_token(pending_deliveries(client.control)[0])
    gate_calls = []
    def gate(*args):
        gate_calls.append(args)
        return {"issue": 69, "production": {"kind": "task"}, "contract_digest": "contract", "paths": ["app/report.py"]}
    monkeypatch.setattr("scripts.development_delivery.assert_trusted_checkout", lambda c: "a" * 40)
    monkeypatch.setattr("scripts.development_delivery.run", lambda *a, **kw: "")
    monkeypatch.setattr("scripts.development_delivery.github_gate", gate)
    statuses = []
    monkeypatch.setattr("scripts.development_delivery.set_status", lambda p, n, status: statuses.append(status))
    result = merge(client, client.policy, 116)
    assert result["event"] == "delivery"
    assert client.commands == [("pr", "ready"), ("pr", "merge")]
    assert result["supersedes_tokens"] == [old_token]
    assert next(e for e in client.control if e["event"] == "reserve")["supersedes_tokens"] == [old_token]
    client.control.append({"event": "production_verified", "issue": 69,
                           "merge_sha": result["merge_sha"], "contract_digest": "contract"})
    assert pending_deliveries(client.control) == []
    client.control.append({**adoption, "key": "revised-binding"})
    assert [d["adoption_key"] for d in pending_deliveries(client.control)] == ["revised-binding"]
    assert len(gate_calls) == 2  # 等待后必须重新核对授权。
    assert statuses == ["观察中"]
    assert sum(e.get("event") == "delivery" for e in client.history) == 1
    assert sum(e.get("event") == "reserve" for e in client.control) == 1


def test_gate_denial_does_not_ready(monkeypatch):
    client = Server()
    monkeypatch.setattr("scripts.development_delivery.assert_trusted_checkout", lambda c: "a" * 40)
    monkeypatch.setattr("scripts.development_delivery.run", lambda *a, **kw: "")
    def deny(*args):
        raise DevelopmentError("缺少独立复核")
    monkeypatch.setattr("scripts.development_delivery.github_gate", deny)
    with pytest.raises(DevelopmentError, match="独立复核"):
        merge(client, client.policy, 116)
    assert client.commands == []


def test_pending_ci_checkpoints_and_does_not_merge(monkeypatch):
    client = Server()
    original = client.api
    def api(path):
        if "/check-runs" in path:
            return {"total_count": 0, "check_runs": []}
        return original(path)
    client.api = api
    policy = {**client.policy, "ci_wait_seconds": 1}
    assert not wait_for_ci(client, policy, client.pr, 69, next(e for e in client.control if e["event"] == "task_claimed"))
    assert client.commands == []
    assert client.history[-1]["stage"] == "waiting_ci"


def test_merge_unknown_never_retried(monkeypatch):
    client = Server()
    client.pr["draft"] = False
    client.control.append({"event": "merge_attempt", "pr": 116, "head_sha": "b" * 40})
    monkeypatch.setattr("scripts.development_delivery.assert_trusted_checkout", lambda c: "a" * 40)
    monkeypatch.setattr("scripts.development_delivery.run", lambda *a, **kw: "")
    monkeypatch.setattr("scripts.development_delivery.github_gate", lambda *a: {"issue": 69, "production": {"kind": "task"}, "contract_digest": "contract", "paths": ["app/report.py"]})
    with pytest.raises(DevelopmentError, match="禁止重复合并"):
        merge(client, client.policy, 116)
    assert client.commands == []


def test_failed_ci_records_repair_without_merge():
    client = Server()
    original = client.api
    def api(path):
        data = original(path)
        if "/check-runs" in path:
            for row in data["check_runs"]:
                row["conclusion"] = "failure"
        return data
    client.api = api
    with pytest.raises(DevelopmentError, match="最新运行失败"):
        wait_for_ci(client, client.policy, client.pr, 69, next(e for e in client.control if e["event"] == "task_claimed"))
    assert client.history[-1]["reason"] == "ci_failed"
    assert client.history[-1]["changed"] is False
    assert client.commands == []
    failure = client.history[-1]
    assert failure["pr"] == 116 and failure["claim_key"] == "task:today:69"
    assert {(c["name"], c["id"]) for c in failure["failed_checks"]} == {("validate", 1), ("project-task-gate", 2)}


def test_check_retry_ignores_old_gate_without_reclassifying_it_as_a_code_failure():
    client = Server()
    lease = next(e for e in client.control if e["event"] == "task_claimed")
    policy = {**client.policy, "ci_wait_seconds": 1}
    assert not wait_for_ci(client, policy, client.pr, 69, lease, previous_gate_id=2)
    assert client.history[-1]["stage"] == "waiting_ci" and client.history[-1]["claim_key"] == lease["key"]
    assert not any(e["event"] == "run_failed" for e in client.history)


@pytest.mark.parametrize("state,expected", [("recovered", ["merge"]), ("retry", ["ready", "merge"]),
                                            ("pending", []), ("blocked", []), ("lost", [])])
def test_existing_pr_recovery_rechecks_cloud_gate_before_merge(monkeypatch, state, expected):
    from app import development_project_gate as cloud
    client = Server()
    client.pr["draft"] = False
    client.history += [{"event": "run_failed", "reason": "ci_failed", "key": "ci-failure", "head_sha": "b" * 40}]
    base = "a" * 40
    monkeypatch.setattr("scripts.development_delivery.assert_trusted_checkout", lambda c: base)
    monkeypatch.setattr("scripts.development_delivery.run", lambda *a, **kw: "")
    monkeypatch.setattr("scripts.development_delivery.set_status", lambda *a: None)
    monkeypatch.setattr("scripts.development_delivery.github_gate",
                        lambda *a: {"issue": 69, "production": {"kind": "task"}, "contract_digest": "contract",
                                    "paths": ["app/report.py"]})
    checks, starts = [], []
    def recovery(*args):
        checks.append(args)
        current = state if len(checks) == 1 else "recovered"
        if state == "lost":
            current = "recovered" if len(checks) == 1 else "blocked"
        return {"state": current, "covered_failure_keys": ["ci-failure"],
                "blocker_job_id": 1, "action": "refresh_ready" if state == "retry" else None}
    def retry(*args):
        starts.append(args)
        client.pr["draft"] = True
    monkeypatch.setattr(cloud, "project_gate_recovery", recovery)
    monkeypatch.setattr(cloud, "retry_project_gate", retry)
    monkeypatch.setattr(cloud, "is_ready_gate_check", lambda *a: True)
    if state in {"blocked", "lost"}:
        with pytest.raises(DevelopmentError, match="缺少对应恢复证据" if state == "blocked" else "尚无当前版本"):
            merge(client, client.policy, 116)
    else:
        result = merge(client, client.policy, 116)
        assert result["event"] == ("checkpoint" if state == "pending" else "delivery")
    assert [cmd for _, cmd in client.commands] == expected
    assert len(starts) == (state == "retry")
    assert len(checks) == (2 if expected or state == "lost" else 1)


def test_draft_conversion_green_cannot_complete_ready_gate(monkeypatch):
    client = Server()
    policy = {**client.policy, "ci_wait_seconds": 1}
    calls = []
    def converted_to_draft(client, row, number, head, main):
        calls.append((number, head, main))
        return False
    monkeypatch.setattr("app.development_project_gate.is_ready_gate_check", converted_to_draft)
    lease = next(e for e in client.control if e["event"] == "task_claimed")
    assert not wait_for_ci(client, policy, client.pr, 69, lease, only_ready_gate=True, base_sha="a" * 40)
    assert calls == [(116, "b" * 40, "a" * 40)]
    assert client.history[-1]["stage"] == "waiting_ci" and client.commands == []
