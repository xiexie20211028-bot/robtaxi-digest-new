"""故障队列仅凭 GitHub 仓库运行。拒绝伪造身份，并验证中断后的恢复。"""
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from app import development_faults as faults
from app.development_cycle import load_policy
from app.development_policy import DevelopmentError
from app.development_runtime import GitHub
from app.health_issue import _stable_incident_id, incident_marker, run_marker
from app.health_loop import evaluate_health_loop
from app.health_loop_sync import CommandResult, GhMetadataClient, ItemWriteBlocked, sync_main
from scripts import migrate_faults as migration, validate_project_task as gate


KEY = "source:sample_news:consecutive_empty_listing"
OP = {"incident_key": KEY, "source_id": "sample_news", "reason_code": "consecutive_empty_listing",
      "operation": "ensure_task", "run_id": "123", "recovery_count": 0, "merged_commit": "",
      "action_fingerprint": "a"*20}


class Repo(GitHub):
    """没有 Project 权限，所有远端行为都由内存代替。"""
    def __init__(self, number=500, alert=420, key=KEY):
        super().__init__(load_policy())
        self.lane = "fault"
        self.run_id = "123"
        self.history = []
        self.metadata = GhMetadataClient()
        self.metadata.transport = self
        self.fields = self.metadata._task_fields(OP)
        self.issue = {
            "number": number, "body": self.metadata._task_body({**OP, "incident_key": key}),
            "title": "修复信源", "author": {"login": self.policy["trusted_actors"][0]}, "state": "OPEN",
            "repository": {"nameWithOwner": self.repo}, "createdAt": "2026-12-09T01:00:00Z",
            "assignees": {"totalCount": 1}, "labels": {"nodes": [], "pageInfo": {"hasNextPage": False}},
            "blockedBy": {"totalCount": 0, "nodes": []}}
        _, source, reason = key.split(":")
        self.alert = {"number": alert, "labels": ["robtaxi-health"], "author": {"login": "app/github-actions"},
                      "body": run_marker("123") + "\n" + incident_marker(_stable_incident_id("", source, reason))}
        self.metadata._issues = [self.alert, self.issue]

    def gh(self, *args, **kw):
        pytest.fail(f"故障流程不应调用 {args[:3]}")

    def api(self, endpoint, *, payload=None, read_only=None):
        if endpoint == "graphql":
            assert payload["query"] == faults.REPOSITORY_ISSUE and read_only
            return {"data": {"repository": {"issue": self.issue}}}
        if endpoint == f"repos/{self.repo}/issues/{self.alert['number']}":
            return self.alert
        if endpoint == f"repos/{self.repo}/issues/{self.issue['number']}/labels":
            assert payload == {"labels": [faults.REPAIR_LABEL]}
            self.issue["labels"]["nodes"].append({"name": faults.REPAIR_LABEL})
            return self.issue["labels"]["nodes"]
        pytest.fail(f"非预期请求 {endpoint}")

    def events(self, issue=None):
        return list(self.history)

    def append(self, event, issue=None):
        assert issue == self.issue["number"]
        self.history.append(event)

    def paginate(self, endpoint):
        assert "labels=robtaxi-repair&state=open" in endpoint
        return [self.issue, {"pull_request": {}, "number": 999}]

    def register(self):
        faults.register(self, self.issue, KEY, self.alert, self.fields)


def test_fault_only_create_resume_and_verify_without_project(monkeypatch):
    client = Repo()
    metadata = client.metadata
    metadata._json = lambda args: ({"full_name": client.repo, "permissions": {"push": True}}
                                   if args[0] == "api" else metadata._issues if args[0] == "issue"
                                   else pytest.fail("不应访问 Project"))
    metadata._comments = lambda _: []
    metadata.validate_write_access()
    assert metadata.preflight()["complete"]
    metadata._write_comment = lambda *_: None
    assert metadata._apply_task(OP) == metadata._apply_task(OP) == 500
    assert len(client.history) == len(client.tasks()) == 1
    client.set_project_status(500, "开发中")
    client.lane = "legacy"  # 云端或重启无定时任务上下文。
    client.set_project_status(500, "开发中")
    assert len(client.history) == 2
    assert client.task(500)["alert_issue"] == 420
    monkeypatch.setenv("GH_TOKEN", "repo-only")
    monkeypatch.setattr(gate, "request_graphql",
                        lambda token, variables, query: client.api("graphql", payload={"query": query}, read_only=True))
    monkeypatch.setattr(gate, "resolve_project_token", lambda: pytest.fail("故障单不需要 Project 密钥"))
    monkeypatch.setattr("app.development_runtime.GitHub", lambda policy: client)
    config = gate.load_config(gate.DEFAULT_CONFIG)
    assert gate.validate_item(gate.task_item(config, 500), config, "preflight")["issue"] == 500
    client.issue["blockedBy"] = {"totalCount": 1, "nodes": [
        {"number": 12, "state": "OPEN", "repository": {"nameWithOwner": client.repo}}]}
    with pytest.raises(gate.GovernanceError, match="Blocked by"):
        gate.validate_item(gate.task_item(config, 500), config, "preflight")


@pytest.mark.parametrize("invalid", ["tag_only", "registration", "author", "source", "raw", "foreign", "alert_author"])
def test_untrusted_repair_never_falls_back_to_project(invalid):
    client = Repo()
    client.register()
    if invalid == "tag_only":
        client.history.clear()
    elif invalid == "registration":
        client.history[0]["binding"]["fields"]["Priority"] = "P0"
    elif invalid == "author":
        client.issue["author"]["login"] = "nobody"
    elif invalid == "source":
        client.alert["body"] = run_marker("123") + "\n" + incident_marker("ri_other")
    elif invalid == "raw":
        client.issue["labels"]["nodes"].append({"name": "robtaxi-health"})
    elif invalid == "foreign":
        client.issue["repository"]["nameWithOwner"] = "other/repo"
    elif invalid == "alert_author":
        client.alert["author"]["login"] = "github-actions"
    assert client.tasks() == []
    with pytest.raises(DevelopmentError):
        client.task(500)


def test_manual_pause_preserved():
    client = Repo()
    client.register()
    client.issue["labels"]["nodes"].append({"name": "automation:paused"})
    with pytest.raises(ItemWriteBlocked, match="暂停"):
        client.metadata._apply_task(OP)
    with pytest.raises(DevelopmentError, match="暂停"):
        client.set_project_status(500, "待办")


def test_reopen_is_distinct_from_normal_requeue_and_persists_through_restart():
    client = Repo()
    client.register()
    for status in ("观察中", "待办", "开发中", "待验证", "观察中", "已完成"):
        client.set_project_status(500, status)
        assert client.task(500)["reopened_at"] is None
    client.set_project_status(500, "待办")
    client.history[-1]["_created_at"] = "2026-12-11T04:21:12Z"
    client.set_project_status(500, "开发中")
    assert client.task(500)["reopened_at"] == "2026-12-11T04:21:12Z"
    client.metadata._write_comment = lambda *_: None
    client.metadata._apply_task({**OP, "reopen": True})
    assert client.task(500)["status"] == "开发中"
    client.issue["state"] = "CLOSED"
    with pytest.raises(ItemWriteBlocked, match="不自动重开"):
        client.metadata._apply_task({**OP, "issue_number": 500, "reopen": True})
    with pytest.raises(ItemWriteBlocked, match="不能重复建单"):
        client.metadata._apply_task({**OP, "reopen": True})


def report(check, reason=""):
    return {"date_bj": "2026-12-10", "source_report": {"available": True},
            "run": {"github_run_id": "123", "event_name": "schedule"},
            "findings": [{"check_id": check, "severity": "critical", "evidence": {"reason_code": reason}}]}


@pytest.mark.parametrize("value,category", [("DEEPSEEK_API_KEY is empty","missing_api_key"),
                                              ("HTTP 429: Too Many Requests","rate_limited"),
                                              ("request timed out","timeout")])
def test_free_text_never_breaks_another_health_incident(value, category):
    from app.health_issue import build_incidents
    from app.health_loop import evaluate_health_loop
    health = report("editorial_digest_fallback")
    health["findings"][0]["evidence"] = {"reason":value}
    health["findings"].extend(report("beijing_window")["findings"])
    incident, other = build_incidents(health)
    assert incident["reason_code"] == category and incident["evidence"]["reason"] == value
    assert other["check_id"] == "beijing_window"
    actions = evaluate_health_loop(health)["actions"]
    assert any(row["incident_key"] == "check:beijing_window:unknown" for row in actions)
    assert any(row["reason_code"] == category and row["action"] in {"needs_approval","no_code_change"}
               for row in actions)


def test_non_source_critical_check_enters_queue_and_recovers_unregistered_creation(tmp_path):
    client = Repo()
    key = "check:beijing_window:unknown"
    metadata = client.metadata
    client.alert["body"] = run_marker("123") + "\n" + incident_marker(_stable_incident_id("beijing_window", "", ""))
    remote = [client.alert]
    metadata._json = lambda args: ({"full_name": client.repo, "permissions": {"push": True}}
                                  if args[0] == "api" else deepcopy(remote) if args[0] == "issue" else pytest.fail())
    metadata._comments = lambda _: []
    metadata._write_comment = lambda *_: None
    control = []
    client.events = lambda issue=None: list(client.history if issue else control)

    def append(event, issue=None):
        if issue:
            if not client.history:
                raise DevelopmentError("模拟登记前中断")
            client.history.append(event)
        else:
            control.append(event)

    def create(args):
        assert args[:2] == ["issue", "create"] and args[args.index("--label")+1] == faults.REPAIR_LABEL
        assert len(remote) == 1, "严禁重复建单"
        client.issue.update(body=args[args.index("--body")+1], labels={"nodes": [{"name": faults.REPAIR_LABEL}],
                            "pageInfo": {"hasNextPage": False}})
        remote.append(client.issue)
        return CommandResult(f"https://github.com/{client.repo}/issues/500")

    metadata._run = create
    client.append = append
    args = SimpleNamespace(mode="apply", decision=str(tmp_path/"decision.json"), out=str(tmp_path/"out.json"),
                           state_out="", run_id="123")
    decision = evaluate_health_loop(report("beijing_window"), previous_state=metadata.preflight(),
                                    state_origin="github_reconstructed")
    assert decision["actions"][0]["action"] == "create_task"
    (tmp_path/"decision.json").write_text(json.dumps(decision))
    with pytest.raises(DevelopmentError, match="中断"):
        sync_main(args, client, metadata=metadata)
    assert not client.tasks() and len(remote) == 2
    client.append = lambda e, issue=None: (client.history if issue else control).append(e)
    metadata._comments = lambda n: [{"user": client.issue["author"], "created_at": "2026-12-10T00:00:00Z",
                                     "body": "<!-- robtaxi-development-v1\n" + json.dumps(e) + "\n-->"}
                                    for e in client.history if n == 500]
    sync_main(args, client, metadata=metadata)
    task, = client.tasks()
    assert task["risk"] == "High" and task["priority"] == "P0" and task["incident_key"] == key
    entry, = next(e for e in control if e["event"] == "health_queue_updated")["entries"]
    assert entry["issue"] == 500 and entry["actionable"] and entry["source_id"] == ""
    assert not any(e["event"] == "source_verifier_bound" for e in control)


@pytest.mark.parametrize("check,reason,action", [
    ("notify_all_failed", "permission_denied", "needs_approval"),
    ("notify_all_failed", "missing_api_key", "needs_approval"),
    ("domestic_industry_agent_rollback", "", "needs_approval"),
    ("github_deploy", "service_unavailable", "no_code_change"),
    ("github_tests", "rate_limited", "no_code_change"),
])
def test_reserved_or_external_findings_never_become_repairs(check, reason, action):
    decision = evaluate_health_loop(report(check, reason))
    assert decision["actions"][0]["action"] == action


def test_healthy_run_breaks_consecutive_non_source_warnings():
    warning = report("stage_enrich_partial")
    warning["findings"][0]["severity"] = "warning"
    first = evaluate_health_loop(warning, previous_state={"fault_lane": True})
    warning["run"]["github_run_id"] = "124"
    assert evaluate_health_loop(warning, previous_state=first)["actions"][0]["action"] == "create_task"
    clean = {**warning, "findings": [], "overall_status": "healthy"}
    second = evaluate_health_loop(clean, previous_state=first)
    warning["run"]["github_run_id"] = "125"
    assert evaluate_health_loop(warning, previous_state=second)["actions"][0]["action"] == "observe"


def test_healthy_report_does_not_close_fault_outside_production_acceptance():
    client = Repo()
    previous = {"fault_lane": True, "incidents": {KEY: {
        "engineering_issue": 500, "source_id": "sample_news", "lifecycle": "observing",
        "recovery_count": 1, "merged_commit_reachable": True, "last_run_id": "122"}}}
    decision = evaluate_health_loop({**report("healthy"), "findings": []}, previous_state=previous,
                                    run_report={"source_stats": [{"source_id": "sample_news", "status": "healthy"}]})
    assert decision["observations"] and not decision["changed_actions"]
    with pytest.raises(ItemWriteBlocked, match="生产验收"):
        client.metadata._apply_task({**OP, "operation": "close"})


def test_product_queue_excludes_archived_faults_and_keeps_untriaged_issue():
    client = Repo()
    client.lane = "product"
    rows = [{"id": str(n), "content": {**deepcopy(client.issue), "body": "", "number": n}}
            for n in [500, 501, 502, 503, 57]]
    rows[1]["isArchived"] = True
    rows[2]["content"]["labels"]["nodes"] = [{"name": "robtaxi-health"}]
    rows[3]["content"]["labels"]["nodes"] = [{"name": faults.REPAIR_LABEL}]
    page = {"nodes": rows, "pageInfo": {"hasNextPage": False}}
    client.api = lambda *a, **kw: {"data": {"user": {"projectV2": {"items": page}}}}
    task, = client.tasks()
    assert task["item_id"] == "500" and task["type"] is None and task["fields"] == {}
    assert task["author"] == client.policy["trusted_actors"][0] and task["created_at"]


def test_migration_restarts_after_archive_response_loss_and_is_reversible(monkeypatch):
    alert, pr, key = faults.HISTORICAL[57]
    client = Repo(57, alert, key)
    client.lane = "legacy"
    labels = client.issue["labels"]["nodes"]
    labels.append({"name": "automation:paused"})
    monkeypatch.setattr(faults, "HISTORICAL", {57: (alert, pr, key)})
    monkeypatch.setattr(migration, "assert_trusted_checkout", lambda c: None)
    monkeypatch.setattr(client, "pulls", lambda: [{"number": pr, "body": "Primary task: Refs #57", "baseRefName": "main"}])
    monkeypatch.setattr(client, "paginate", lambda _: [{"name": faults.REPAIR_LABEL}])
    api = client.api
    monkeypatch.setattr(client, "api", lambda path, **kw: client.issue["author"] if path == "user" else api(path, **kw))
    task = client.task
    monkeypatch.setattr(client, "task", lambda n: task(n) if faults.REPAIR_LABEL in faults.labels(client.issue)
                        else {"fields": client.fields, "item_id": "PVTI_original"})
    writes = []
    monkeypatch.setattr(migration, "is_archived", lambda *_: bool(writes and writes[-1] == "archive"))

    def write(*args):
        if args[:2] == ("project", "item-archive"):
            assert "PVTI_original" in args
            writes.append("restore" if "--undo" in args else "archive")
            if len(writes) == 1:
                raise DevelopmentError("中断")
        else:
            assert args[:3] == ("api", "-X", "DELETE") and args[-1].endswith("/57/labels/robtaxi-repair")
            labels.remove({"name": faults.REPAIR_LABEL})

    monkeypatch.setattr(client, "gh", write)
    migration.migrate(client)
    assert not writes and not client.history
    with pytest.raises(DevelopmentError, match="中断"):
        migration.migrate(client, apply=True)
    assert client.task(57)["lane"] == "fault"
    migration.migrate(client, apply=True)
    migration.migrate(client, rollback=True)
    migration.migrate(client, rollback=True)
    assert writes == ["archive", "restore"] and labels == [{"name": "automation:paused"}]
