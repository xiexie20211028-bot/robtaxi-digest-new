"""分流验收离线测试。模拟 GitHub 原始归档，禁止触发生产或外发通知。"""
import hashlib
import json
import sys
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import notify_feishu
from app.development_budget import failure_matches, impact_from_diff, pending_deliveries, require_independent, verifier_for_task
from app.development_cycle import load_policy
from app.development_policy import DevelopmentError, digest, production_status
from app.development_product import PROFILE_FILES, verify_product
from app.development_production import close_verified, evaluate_report, reconcile_production
from scripts import validate_development_delivery as gate
from scripts.development_delivery import prepare_repair, wait_for_ci

BASE, HEAD, MERGE = "a" * 40, "b" * 40, "c" * 40
CREATED = "2026-11-20T03:05:00Z"
JOBS = [{"name": n, "id": i, "status": "completed", "conclusion": "success"}
        for i, n in enumerate(["build", "deploy", "notify"], 1)]
PAGE = {"page_contains": ["海外新闻"], "page_tags": ["section", "h2"]}
HTML = "<section><h2>海外新闻</h2></section>".encode()
CASES = {
    "page_v1": (PAGE, HTML, {"stage_status": {"render": "success"}, "html_output": "site/index.html"}),
    "feature_v1": ({"brief_fields": ["region"]}, b'{"region":"Paris"}\n', {"brief_count": 1}),
    "filter_v1": ({"keep_terms": ["permit"], "drop_terms": ["rumor"]},
                  b'{"title":"permit","kept":true}\n{"title":"rumor","kept":false}', {"candidate_decision_count": 2}),
    "dedup_v1": ({"minimum_items": 2}, b'{"top_items":[{"title":"A","link":"first"}],"other_items":[{"title":"B","link":"second"}]}', {}),
    "feishu_v1": ({"message_contains": ["overseas"]}, b"overseas", {"feishu_push_status": {
        "final_status": "success", "message_uuid": "unique", "status": "sent_webhook", "resp": {"code": 0},
        "digest_sha256": hashlib.sha256(b"overseas").hexdigest()}}),
}


def plan(number=901, name="page_v1"):
    return {"schema_version": "robtaxi-execution-v1", "issue": number, "version": 1, "base_sha": BASE,
            "goal": "增加海外栏目", "acceptance": ["展示海外新闻"], "allowed_paths": ["app/render.py"],
            "relevant_paths": ["app/render.py"], "risk": "Low", "risk_reason": "只增字段", "dependencies": [],
            "tests": ["pytest"], "production": {"kind": "task", "checks": ["核对正常生产归档"],
            "verifier": name, "assertions": deepcopy(CASES[name][0])}, "rollback_conditions": ["显示缺失"],
            "reserved_decisions": []}


@pytest.mark.parametrize("name", CASES)
def test_unregistered_profiles_only_from_trusted_policy(name):
    policy, c = load_policy(), plan(name=name)
    assert "901" not in policy["production_verifiers"]
    assert verifier_for_task(policy, 901, [], c) == {"kind": "task", "name": name, "contract_digest": digest(c)}
    assert not verifier_for_task(policy, 902, [], c)
    assert not verifier_for_task(dict(policy, split_dispatch=False), 901, [], c)
    _, raw, report = CASES[name]
    assert verify_product(name, c, raw, report, JOBS) is True
    assert verify_product(name, c, raw, report, []) is None
    assert verify_product(name, c, raw, report, [*JOBS, dict(JOBS[0], id=7, conclusion="failure")]) is False


@pytest.mark.parametrize("changes", [
    {"assertions": {}}, {"assertions": dict(PAGE, command="python")}, {"verifier": "from_branch"},
    {"source_id": "x"}, {"required_runs": 0}, {"script": "https://example.org/replay"},
    {"assertions": dict(PAGE, page_contains=[" "])}, {"verifier": "dedup_v1", "assertions": {"minimum_items": 1}},
    {"verifier": "filter_v1", "assertions": {"keep_terms": ["a"], "drop_terms": ["a"]}},
])
def test_missing_or_custom_verifier_stays_draft(changes):
    c = plan()
    c["production"].update(changes)
    assert not verifier_for_task(load_policy(), 901, [], c)


def test_evidence_contradictions_and_missing_samples():
    def check(name, raw, report=None):
        return verify_product(name, plan(name=name), raw, CASES[name][2] if report is None else report, JOBS)
    assert not check("page_v1", b"<script>" + HTML + b"</script>")
    assert not check("page_v1", b"<div hidden>" + HTML + b"</div>")
    assert not check("page_v1", HTML.replace(b"h2", b"p"))
    assert check("page_v1", HTML, {}) is None
    assert not check("feature_v1", b'{"region":""}')
    raw = CASES["filter_v1"][1]
    assert check("filter_v1", raw.replace(b"true", b"false")) is False
    assert check("filter_v1", raw.replace(b"false", b"true")) is False
    assert check("filter_v1", raw.replace(b"rumor", b"other")) is None
    raw = CASES["dedup_v1"][1]
    assert check("dedup_v1", raw.replace(b'"B"', b'" a "')) is False
    assert check("dedup_v1", raw.replace(b"second", b"first")) is False
    assert check("feishu_v1", b"overseas altered") is None
    report = deepcopy(CASES["feishu_v1"][2])
    report["feishu_push_status"]["resp"]["code"] = 1
    assert check("feishu_v1", b"overseas", report) is False
    assert check("feishu_v1", b"overseas", {}) is None


def test_wecom_failure_does_not_override_verified_feishu_delivery():
    _, raw, report = CASES["feishu_v1"]
    contract = plan(name="feishu_v1")
    jobs = [*JOBS[:2], dict(JOBS[-1], conclusion="failure", steps=[
        {"name": "Push digest to Feishu", "conclusion": "success"}])]
    assert verify_product("feishu_v1", contract, raw, report, jobs) is False
    report = dict(report, wecom_push_status={"final_status": "failed"})
    assert verify_product("feishu_v1", contract, raw, report, jobs) is True
    jobs[-1]["steps"][0]["conclusion"] = "failure"
    assert verify_product("feishu_v1", contract, raw, report, jobs) is False


class Server:
    lane = "product"
    run_id = "mock-run"
    budget = type("Budget", (), {"check": lambda self: None})()

    def __init__(self, number, name):
        self.policy = load_policy()
        self.repo = self.policy["repository"]
        self.contract = c = plan(number, name)
        self.name = name
        self.raw = CASES[name][1]
        self.row = {"number": number, "type": "需求", "status": "待验证", "state": "OPEN", "labels": [],
                    "lane": "product", "author": self.policy["trusted_actors"][0],
                    "priority": "P2", "risk": "Low", "route": "网页", "assignees": 1, "blockers": []}
        self.pr = {"number": 900, "created_at": CREATED, "body": f"Primary task: Refs #{number}",
                   "merged": True, "merged_at": "2026-11-21T04:30:00Z", "merge_commit_sha": MERGE,
                   "head": {"sha": HEAD, "repo": {"full_name": self.repo}}, "base": {"ref": "main", "sha": BASE}}
        identity = {"issue": number, "head_sha": HEAD, "contract_digest": digest(c)}
        self.history = [
            {"event": "contract", "contract": c, "producer": "codex-scheduled", "_created_at": CREATED},
            {"event": "checkpoint", "stage": "tests_passed", **identity, "_created_at": CREATED, "run_id": "execute"},
            {"event": "review", "verdict": "approve", "base_sha": BASE, **identity, "producer": "codex-scheduled",
             "evidence": ["业务用例已核对"], "_created_at": "2026-11-21T03:00:00Z", "run_id": "review"},
        ]
        self.control = []
        self.commands = []
        self.identity = {**identity, "pr": self.pr["number"], "key": "merge:900"}

    def deliver(self):
        self.control.append({"event": "reserve", "kind": "merge", **self.identity, "base_sha": BASE})
        delivery = {"event": "delivery", **self.identity, "merge_sha": MERGE, "production": self.contract["production"]}
        self.control.append(delivery)
        self.history.append(delivery)
        self.row["status"] = "观察中"

    def task(self, n):
        assert n == self.row["number"]
        return self.row

    def events(self, n=None):
        return self.control if n is None else self.history

    def append(self, event, issue=None):
        self.events(issue).append(event)

    def api(self, path):
        if "/pulls/" in path:
            return self.pr
        if "/compare/" in path:
            return {"status": "ahead"}
        if "/runs?" in path:
            row = {"id": 44, "run_attempt": 1, "workflow_id": 23, "event": "schedule", "head_branch": "main",
                   "created_at": "2026-11-22T01:00:00Z", "status": "completed", "head_sha": "d" * 40}
            return {"workflow_runs": [dict(row, id=45, event="workflow_dispatch"), row]}
        if "/artifacts?" in path:
            return {"artifacts": [{"name": f"robtaxi-{name}-44-1", "size_in_bytes": 100} for name in ("base", "notify", "health")]}
        if "/jobs?" in path:
            return {"jobs": JOBS}
        assert path.endswith("robtaxi-digest-pages.yml")
        return {"id": 23, "path": ".github/workflows/robtaxi-digest-pages.yml"}

    def gh_read(self, *args):
        assert args[:3] == ("run", "download", "44")
        root = Path(args[-1])
        if args[-3] == "robtaxi-notify-44-1":
            (root / "run_report.json").write_text(json.dumps(CASES[self.name][2]))
        elif args[-3] == "robtaxi-health-44-1":
            (root / "health_report.json").write_text(json.dumps(self.health))
        else:
            path = root / PROFILE_FILES[self.name].replace("*", "2026-11-22")
            path.parent.mkdir(parents=True)
            if self.raw is not None:
                path.write_bytes(self.raw)

    def gh(self, *args):
        self.commands.append(args[:2])
        assert args[:2] == ("issue", "close")
        self.row["state"] = "CLOSED"

    def label(self, *args):
        self.commands.append(args)

    def set_project_status(self, number, status):
        self.task(number)["status"] = status


@pytest.mark.parametrize("number,name", list(enumerate(CASES, start=901)))
def test_generic_gate_production_and_idempotent_close(monkeypatch, number, name):
    client = Server(number, name)
    monkeypatch.setattr(gate, "local_gate", lambda *a, **kw: {"risk": "Low", "paths": ["app/render.py"]})
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: MERGE)
    assert gate.github_gate(client, client.policy, client.pr, BASE, HEAD)["issue"] == number
    client.deliver()
    assert pending_deliveries(client.control)
    for _ in range(2):
        row = reconcile_production(client, client.policy, issue=number, apply=True)["results"][0]
        assert row == {"issue": number, "status": "complete", "runs": [44]}
    assert client.commands == [("issue", "close")]
    assert not pending_deliveries(client.control)
    proof = client.control[-1]
    assert (proof["lane"], proof["run_id"]) == ("product", "mock-run")
    assert proof["evidence"][0]["product_sha256"] == hashlib.sha256(client.raw).hexdigest()
    proof["evidence"] = []
    assert pending_deliveries(client.control)


def test_incomplete_product_observes_and_failed_product_requeues(monkeypatch):
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: MERGE)
    client = Server(901, "page_v1")
    client.deliver()
    client.raw = None
    assert reconcile_production(client, client.policy, 901, apply=True)["results"][0]["status"] == "observing"
    assert client.commands == []
    client.raw = HTML.replace(b"h2", b"h4")
    assert reconcile_production(client, client.policy, 901, apply=True)["results"][0]["status"] == "requeue"
    assert client.commands == [(901, "planning")]
    assert client.row["state"] == "OPEN"
    prior, receipt = client.control[-2:]
    assert failure_matches(prior, receipt)
    assert not failure_matches(prior, dict(receipt, evidence=[]))


@pytest.mark.parametrize("tamper", ["same_run", "old_base", "old_head", "untested", "no_review", "lower", "bypass", "unbound"])
def test_generic_gate_rejects_self_approval_stale_and_lowered_thresholds(monkeypatch, tamper):
    monkeypatch.setattr(gate, "local_gate", lambda *a, **kw: {"risk": "Low", "paths": ["app/render.py"]})
    client = Server(901, "page_v1")
    if tamper == "same_run":
        client.history[-1]["run_id"] = "execute"
    elif tamper == "old_base":
        client.history[-1]["base_sha"] = "d" * 40
    elif tamper == "old_head":
        client.history[-1]["head_sha"] = "e" * 40
    elif tamper == "untested":
        client.history.pop(1)
    elif tamper == "no_review":
        client.history.pop()
    elif tamper == "lower":
        old = deepcopy(client.history[0])
        old["contract"]["production"]["assertions"]["page_tags"].append("article")
        client.history.insert(0, old)
    elif tamper == "bypass":
        client.contract["production"] = {"kind": "none", "checks": ["无需观察"]}
    else:
        client.contract["production"].pop("assertions")
    with pytest.raises(DevelopmentError):
        gate.github_gate(client, client.policy, client.pr, BASE, HEAD)


def test_ci_base_drift_records_only_one_reason_and_stops():
    client = Server(901, "page_v1")
    client.pr["base"]["sha"] = "d" * 40
    lease = {"key": "claim", "lease_until": (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()}
    for _ in range(2):
        with pytest.raises(DevelopmentError, match="同步代码"):
            wait_for_ci(client, client.policy, client.pr, 901, lease, base_sha=BASE)
    failures = [e for e in client.history if e["event"] == "run_failed"]
    assert len(failures) == 1 and failures[0]["refresh_required"] and not failures[0]["changed"]


@pytest.mark.parametrize("lane,other", [("fault", "product"), ("product", "fault")])
def test_targeted_verification_cannot_cross_lanes(monkeypatch, lane, other):
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: MERGE)
    client = Server(901, "page_v1")
    client.lane = lane
    client.row["lane"] = other
    client.deliver()
    with pytest.raises(DevelopmentError, match="跨流程"):
        reconcile_production(client, client.policy, 901, apply=True)
    assert not client.commands


def test_independent_output_not_blocked_by_pending_source_but_real_conflicts_remain():
    events = [{"event": "delivery", "issue": 57, "merge_sha": MERGE, "impact_keys": ["source:sample"]},
              {"event": "health_queue_updated", "blocked_incidents": [{"source_id": "sample"}]}]
    impact = impact_from_diff(["app/render.py", "tests/test_new.py"], split_outputs=True)
    require_independent(impact, events, 901)
    with pytest.raises(DevelopmentError):
        require_independent(impact_from_diff(["app/render.py", "app/filter_rules.py"], split_outputs=True), events, 901)
    events.append({"event": "delivery", "issue": 902, "merge_sha": HEAD, "impact_keys": impact})
    with pytest.raises(DevelopmentError):
        require_independent(impact_from_diff(["app/notify_feishu.py"], split_outputs=True), events, 901)


def test_fault_close_resume_and_no_exemption(monkeypatch):
    client = Server(901, "page_v1")
    client.lane = "fault"
    client.row.update(lane="fault", incident_key="source:sample:empty")
    client.contract["production"] = {"kind": "none", "checks": ["跳过"]}
    with pytest.raises(DevelopmentError, match="原始告警"):
        gate.github_gate(client, client.policy, client.pr, BASE, HEAD)
    original = client.gh
    def unavailable(*args):
        raise OSError("临时中断")
    monkeypatch.setattr(client, "gh", unavailable)
    with pytest.raises(OSError):
        close_verified(client, client.policy, client.row)
    assert client.row["state"] == "OPEN" and client.row["status"] == "已完成"
    client.gh = original
    close_verified(client, client.policy, client.row)
    assert client.commands == [("issue", "close")]


def repair_client(monkeypatch):
    monkeypatch.setattr("scripts.development_delivery.assert_trusted_checkout", lambda c: BASE)
    client = Server(901, "page_v1")
    deadline = datetime.now(timezone.utc) + timedelta(minutes=10)
    client.budget = SimpleNamespace(deadline=deadline, check=lambda: None, remaining=lambda: 600)
    client.row["status"] = "开发中"
    client.pr.update(node_id="node900", state="open", merged=False, draft=False)
    branch = client.policy["branch_prefix"] + "901"
    client.pr["head"]["ref"] = branch
    client.control.append({"event": "task_claimed", "key": "claim", "action": "execute", "lease_until": deadline.isoformat(),
                           "run_id": client.run_id, "issue": 901, "contract_digest": digest(client.contract),
                           "repair_pr": 900, "repair_branch": branch, "repair_head_sha": HEAD, "repair_base_sha": BASE})
    def api(path, **kwargs):
        if path == "graphql":
            assert kwargs["payload"]["variables"]["pr"] == "node900" and kwargs["read_only"] is False
            assert "convertPullRequestToDraft" in kwargs["payload"]["query"]
            client.commands.append("draft")
            client.pr["draft"] = True
            return {}
        assert path.endswith("/pulls/900")
        return deepcopy(client.pr)
    monkeypatch.setattr(client, "api", api)
    return client


def test_prepare_repair_only_converts_once_on_original_branch(monkeypatch):
    client = repair_client(monkeypatch)
    for _ in range(2):
        result = prepare_repair(client, client.policy, 900)
        assert result["draft"] and result["head_sha"] == HEAD and result["pr"] == 900 and result["issue"] == 901
    assert client.commands == ["draft"]


@pytest.mark.parametrize("invalid", ["owner", "branch", "base", "head", "task", "claim", "paused", "lane"])
def test_prepare_repair_requires_same_task_pr_version_and_owner(monkeypatch, invalid):
    client = repair_client(monkeypatch)
    if invalid == "owner":
        client.control[0]["run_id"] = "another"
    elif invalid == "branch":
        client.pr["head"]["ref"] += "-other"
    elif invalid == "base":
        client.pr["base"]["sha"] = MERGE
    elif invalid == "head":
        client.pr["head"]["sha"] = MERGE
    elif invalid == "task":
        client.pr["body"] = "Primary task: Refs #902"
    elif invalid == "claim":
        client.control[0]["action"] = "delivery"
    elif invalid == "paused":
        client.row["labels"].append(client.policy["labels"]["paused"])
    elif invalid == "lane":
        client.lane = "fault"
    with pytest.raises(DevelopmentError):
        prepare_repair(client, client.policy, 900)
    assert not client.commands


def test_wait_for_ci_filters_draft_and_stale_checks_on_regular_delivery(monkeypatch):
    client = Server(901, "page_v1")
    lease = {"key": "claim", "lease_until": (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()}
    rows = [{"name": label, "id": n, "status": "completed", "conclusion": "success", "head_sha": HEAD,
             "app": {"slug": "github-actions"}} for n, label in enumerate(client.policy["required_checks"], 1)]
    monkeypatch.setattr(client, "api", lambda path: client.pr if "/pulls/" in path else {"check_runs": rows})
    monkeypatch.setattr("app.development_project_gate.is_ready_gate_check", lambda *args: False)
    policy = dict(client.policy, ci_wait_seconds=1)
    assert not wait_for_ci(client, policy, client.pr, 901, lease, base_sha=BASE)
    assert client.history[-1]["stage"] == "waiting_ci"


def check_client():
    client = Server(901, "page_v1")
    client.lane = "fault"
    client.row.update(lane="fault", incident_key="check:beijing_window:unknown")
    client.contract["production"].update(verifier="health_check_v1", assertions={"check_id":"beijing_window"})
    for event in [client.identity, *client.history]:
        if "contract_digest" in event:
            event["contract_digest"] = digest(client.contract)
    client.health = {"run":{"event_name":"schedule", "commit_sha":"d" * 40, "repository":client.repo,
                            "github_run_id":"44", "github_run_attempt":"1"},
                     "source_report":{"available":True, "sha256":hashlib.sha256(
                         json.dumps(CASES[client.name][2]).encode()).hexdigest()},
                     "passed_checks":["beijing_window"], "findings":[]}
    client.deliver()
    return client


@pytest.mark.parametrize("case,expected", [("still_failing","requeue"), ("not_checked","observing"),
                                             ("bad_identity","observing"), ("wrong_target","no_trusted_verifier")])
def test_check_needs_positive_proof_for_same_finding(monkeypatch, case, expected):
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: MERGE)
    client = check_client()
    if case == "still_failing":
        client.health["findings"] = [{"check_id":"beijing_window", "severity":"critical"}]
    elif case == "not_checked":
        client.health["passed_checks"] = []
    elif case == "bad_identity":
        client.health["run"]["github_run_attempt"] = "2"
    else:
        client.row["incident_key"] = "check:github_build:unknown"
    assert reconcile_production(client, client.policy, 901, apply=True)["results"][0]["status"] == expected
    assert client.row["state"] == "OPEN"


@pytest.mark.parametrize("interrupted", ["before_receipt", "issue_only", "before_status"])
def test_recover_merge_after_interruption_no_redevelopment_and_release(monkeypatch, interrupted):
    from types import SimpleNamespace
    from app import development_cycle as cycle
    from scripts.development_delivery import recover_merged

    monkeypatch.setattr(cycle, "assert_trusted_checkout", lambda c: MERGE)
    c = Server(901, "page_v1")
    now = datetime.now(timezone.utc)
    c.run_started = {"event": "run_started", "key": "run:mock-run", "run_id": c.run_id,
                     "at": now.isoformat(), "deadline": (now + timedelta(minutes=18)).isoformat()}
    c.budget = SimpleNamespace(remaining=lambda: 1000, check=lambda: None,
                               deadline=now + timedelta(minutes=18))
    c.control.append(c.run_started)
    c.row.update(status="待验证", title="海外新闻")
    c.pr["head"]["ref"] = "codex/development-901"
    c.tasks = lambda: [deepcopy(c.row)]
    c.pulls = lambda: []
    c.main_sha = lambda: MERGE
    c.changed_since = lambda *a: ["app/render.py"]
    c.merged_pulls = lambda: [{"number":900, "body":c.pr["body"], "mergedAt":c.pr["merged_at"],
                               "mergeCommit":{"oid":MERGE}, "headRefOid":HEAD}]
    c.control.append({"event":"reserve", "kind":"merge", **c.identity, "base_sha":BASE, "impact_keys":["output:digest"]})
    entry = {"event":"delivery", **c.identity, "merge_sha":MERGE, "at":c.pr["merged_at"],
             "day":"2026-11-21", "production":c.contract["production"], "impact_keys":["output:digest"], "supersedes":[]}
    if interrupted != "before_receipt":
        c.history.append(entry)
    if interrupted == "before_status":
        c.control.append(entry)
    state = cycle.snapshot(c, c.policy)
    assert state["next_action"] == {"kind":"delivery", "issue":901}
    cycle.claim(c, c.policy, state, issue=901)
    c.row["labels"].append("automation:paused")
    with pytest.raises(DevelopmentError, match="暂停"):
        recover_merged(c, c.policy, c.pr, MERGE)
    c.row["labels"] = []
    recover_merged(c, c.policy, c.pr, MERGE)
    assert c.row["status"] == "观察中"
    for book in (c.history, c.control):
        assert [e for e in book if e.get("event") == "delivery"] == [entry]
    released = cycle.release_task(c, c.policy, state, 901, "waiting_production")
    assert released["evidence_key"] == entry["key"]


@pytest.mark.parametrize("delayed_record", [False, True])
def test_reopened_fault_cannot_use_old_merge_or_receipt(monkeypatch, delayed_record):
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda c: MERGE)
    client = check_client()
    assert reconcile_production(client, client.policy, 901, apply=True)["results"][0]["status"] == "complete"
    client.row.update(state="OPEN", status="观察中", reopened_at="2026-11-24T08:00:00Z")
    for e in client.history:
        e["_created_at"] = "2026-11-25T08:00:00Z" if delayed_record else CREATED
    assert reconcile_production(client, client.policy, 901, apply=True)["results"][0]["status"] == "awaiting_new_delivery"
    assert client.commands == [("issue", "close")] and client.row["state"] == "OPEN"


def test_source_requires_live_count_date_and_two_distinct_good_runs():
    c = {"issue": 930, "production": {"kind": "source", "source_id": "sample"}}
    health = {"source_report": {"available": True}, "findings": []}
    def evaluate(**updates):
        stat = {"source_id": "sample", "status": "healthy", "fetched_items": 4, "date_parse_rate": 0.99, **updates}
        return evaluate_report("source_health_v1", c, {"source_stats": [stat]}, [], health, strict_source=True)
    assert evaluate() is True
    assert evaluate(fetched_items=0) is False
    assert evaluate(date_parse_rate=0.6) is False
    assert evaluate(date_parse_rate=None) is None
    run = {"id": 1, "attempt": 1, "created_at": CREATED, "event": "schedule", "contains_merge": True,
           "artifacts_complete": True, "acceptance_passed": True, "sources_executed": ["sample"]}
    assert production_status(c, MERGE, [run, dict(run, attempt=2)]) == "observing"
    assert production_status(c, MERGE, [run, dict(run, id=2)]) == "complete"


def test_feishu_receipt_hash_matches_actual_content_without_link(monkeypatch, tmp_path):
    day = "2026-11-22"
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    (tmp_path / day).mkdir()
    (tmp_path / day / "brief_items.jsonl").write_text("")
    monkeypatch.setattr(sys, "argv", ["notify_feishu", "--date", day, "--in", str(tmp_path),
                                    "--report", str(tmp_path), "--html-url", "https://example.org"])
    monkeypatch.setenv("FEISHU_WEBHOOK_URL", "https://example.org")
    monkeypatch.setattr(notify_feishu, "load_digest_text", lambda *a: "overseas\n\n完整网页：https://example.org")
    sent = []
    monkeypatch.setattr(notify_feishu, "send_webhook", lambda url, key, text, **kwargs: sent.append(text) or {"code": 0})
    assert notify_feishu.main() == 0
    assert sent == ["overseas\n\n完整网页：https://example.org"]
    status = json.loads((tmp_path / day / "run_report.json").read_text())["feishu_push_status"]
    assert status["digest_sha256"] == hashlib.sha256(b"overseas").hexdigest()
