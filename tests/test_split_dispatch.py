"""按实际入口回放两个来源。网络和写操作都指向内存。"""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import json

import pytest

from app import development_cycle as cycle, development_dispatch as worker, development_health as health
from app.development_budget import BEIJING, scheduled_start_delay, scheduled_window
from app.development_intake import is_product, needs_intake, intake_key, prepare_product
from app.development_policy import DevelopmentError, digest, select_tasks
from app.development_resume import defer_conflicts, recovery_state, reserved_paths


def at(hour, minute):
    return datetime(2026, 12, 13, hour, minute, tzinfo=BEIJING)


@pytest.mark.parametrize("lane,h,m,seconds", [
    ("fault", 9, 30, 1500), ("fault", 9, 54, 60), ("fault", 9, 55, 0),
    ("fault", 21, 30, 1500), ("fault", 21, 55, 0), ("product", 11, 0, 2400),
    ("product", 11, 39, 60), ("product", 11, 40, 0), ("product", 10, 30, 0),
    ("product", 9, 32, 0), ("fault", 11, 0, 0)])
def test_only_correct_slot(lane, h, m, seconds):
    assert scheduled_window(at(h, m).astimezone(timezone.utc), lane)[1] == seconds


def test_cannot_start_early_or_reuse_another_lane():
    assert scheduled_start_delay(at(9, 28), "fault") == 120
    assert scheduled_start_delay(at(9, 26), "fault") == 0
    assert scheduled_start_delay(at(10, 59), "product") == 60
    with pytest.raises(DevelopmentError, match="必须指定"):
        cycle.initialize_run(None, cycle.load_policy(), "daily-old-task", start=True, trigger="schedule")


def new_task(number):
    return dict(number=number, type=None, title="增加海外栏目", fields={"Status": "Inbox"}, item_id=f"item-{number}",
                state="OPEN", status="Inbox", priority="P3", labels=[], author="xiexie20211028-bot",
                body="", assignees=0, blockers=[], lane="product")


class Board:
    lane = "product"
    run_id = "product-trial-run"
    policy = cycle.load_policy()
    repo = policy["repository"]

    def __init__(self, issue):
        self.row = new_task(issue)
        self.log = {}
        self.budget = SimpleNamespace(remaining=lambda: 800, check=lambda: None,
                                      deadline=datetime.now(timezone.utc) + timedelta(seconds=800))

    def tasks(self):
        return [deepcopy(self.row)]

    def task(self, number):
        assert self.row["number"] == number
        return deepcopy(self.row)

    def pulls(self):
        return [{"body": "Primary task: Refs #999", "number": 1000}]

    def merged_pulls(self):
        return [{"body": "Primary task: Refs #188", "number": 189}]

    def issue_pulls(self, number):
        return []

    def events(self, number=None):
        return self.log.get(number, [])

    def main_sha(self):
        return "a" * 40

    def append(self, e, number=None):
        self.log.setdefault(number, []).append(e)

    def gh_read(self, *args):
        if args[:2] == ("project", "field-list"):
            return json.dumps({"fields": [{"name": k, "id": k, "options": [{"name": v, "id": v}]}
                                 for k, v in {"Priority":"P2", "Route":"平台", "Target":"本周",
                                              "Task Type":"需求", "Change Risk":"Low"}.items()]})
        assert args[:2] == ("project", "view")
        return '{"id":"board"}'

    def gh(self, *args, stdin=None):
        if args[:2] == ("project", "item-edit"):
            field = args[args.index("--field-id") + 1]
            self.row["fields"][field] = args[-1]
            accent = {"Priority":"priority", "Route":"route", "Change Risk":"risk", "Task Type":"type", "Target":"target"}
            self.row[accent[field]] = args[-1]
        elif "--add-assignee" in args:
            self.row["assignees"] = 1
        else:
            assert "--body-file" in args
            self.row["body"] = stdin

    def label(self, number, key):
        self.row["labels"].append(self.policy["labels"][key])

    def set_project_status(self, number, status):
        self.row["status"] = status


@pytest.mark.parametrize("number", [7301, 8940])
def test_product_from_title_to_prepare_to_actual_claim_without_health(monkeypatch, tmp_path, number):
    b = Board(number)
    b.run_started = {"event":"run_started", "run_id": b.run_id, "key":"run:" + b.run_id,
                     "at":datetime.now(timezone.utc).isoformat(), "deadline":b.budget.deadline.isoformat()}
    b.append(b.run_started)
    monkeypatch.setattr(cycle, "assert_trusted_checkout", lambda c: c.main_sha())
    monkeypatch.setattr(worker, "sync_health", lambda *a, **k: pytest.fail("B 不许读取自检"))
    handoff = worker.dispatch_work(b, b, b.policy, tmp_path)
    assert handoff["stage"] == "prepare" and handoff["issue"] == number
    payload = {"input_digest": handoff["input_digest"], "route": "平台", "risk": "Low",
               "sections":{"问题或目标":"展示海外栏目", "验收标准":"- [ ] 页面显示对应标题"}}
    assert prepare_product(b, number, payload)["prepared"]
    assert b.row["fields"]["Priority"] == "P2" and b.row["assignees"] == 1
    with pytest.raises(DevelopmentError):
        prepare_product(b, number, payload)
    result = worker.dispatch_work(b, b, b.policy, tmp_path)
    assert result["next_action"] == {"kind":"plan", "issue": number}
    assert result["handoff"]["claim"]["issue"] == number and b.row["status"] == "待办"
    again = worker.dispatch_work(b, b, b.policy, tmp_path)
    assert again["handoff"]["resumed"]
    assert len([e for e in b.events() if e["event"] == "task_claimed"]) == 1


def test_pauses_duplicate_input_and_foreign_issue_do_not_convert_to_orders():
    b = Board(8301)
    original = intake_key(b.row)
    for label in ["robtaxi-repair", "robtaxi-health", "automation:paused", "automation:human"]:
        assert not needs_intake({**b.row, "labels":[label]}, b.policy)
    assert not is_product({**b.row, "author":"external"}, b.policy)
    assert not is_product({**b.row, "number":68}, b.policy)
    scheduled = {**b.row, "number":61, "type":"需求", "status":"待办", "target":"本月"}
    assert needs_intake(scheduled, b.policy)
    assert not needs_intake({**scheduled, "target":"未来"}, b.policy)
    assert not needs_intake({**scheduled, "awaiting_production":{"number":1000}}, b.policy)
    b.row["title"] = "更新后的要求"
    with pytest.raises(DevelopmentError, match="变化"):
        prepare_product(b, 8301, {"input_digest":original, "hold":"待确认"})
    prepare_product(b, 8301, {"input_digest":intake_key(b.row), "hold":"需决定栏目语言"})
    assert not needs_intake(b.row, b.policy) and b.events(8301)[0]["event"] == "intake_hold"


def test_recover_pony_old_base_and_missing_test_without_reusing_approval():
    b = Board(190)
    b.api = lambda endpoint: {"status":"diverged", "ahead_by":2}
    task = {**b.row, "contract":{"base_sha": "a"*40}, "contract_digest":"d", "review_needed":True,
            "assignees":1, "open_pr":{"number":191, "headRefName":"codex/development-190", "headRefOid":"b"*40}}
    history = [{"event":"run_failed", "reason":"ci_failed", "key":"old", "changed":False},
               {"event":"task_released", "evidence_key":"old", "stage":"blocked", "run_id":"previous"}]
    assert recovery_state(b, task, history, "c"*40, history[:1])
    assert task["refresh_required"] and task["resume_branch"] == "codex/development-190"
    assert task["retest_required"] and not task["review_needed"]
    assert select_tasks([task], b.policy)["next_action"]["kind"] == "execute"
    history[-1]["run_id"] = b.run_id
    recovery_state(b, task, history, "c"*40, history[:1])
    assert select_tasks([task], b.policy)["next_action"] is None


@pytest.mark.parametrize("change", [
    None, "no_refresh", "wrong_ancestor", "missing_proof", "new_head", "new_base", "new_main",
    "paused", "dependency", "expired", "main_after_draft",
])
def test_pony_refresh_claim_allows_only_original_draft(monkeypatch, change):
    """#190 的实际版本。把正式派工和退草稿串起来，不能用旧复核直接交付。"""
    from scripts import development_delivery as delivery
    from scripts.validate_development_delivery import github_gate

    main = "7ce974f4ddfe2ef900486416f642e812b6d9f851"
    head = "60cacb18f7b0ce60378f04fe7976a2dad139a5e5"
    old = "de6c5e96c72dfa9d9eaaffeea6d0ff1a32de5dcc"
    b = Board(190)
    b.lane = "fault"
    b.main_sha = lambda: main
    b.row.update(lane="fault", type="Bug", status="待验证", assignees=1, labels=["robtaxi-repair"])
    branch = "codex/development-190"
    contract = dict(schema_version="robtaxi-execution-v1", issue=190, version=3,
                    base_sha="b9055d501a2d627778865f87e08ebbbfab0c8e32",
                    goal="恢复小马新闻", acceptance=["连续两次非空"], allowed_paths=["sources.json"],
                    relevant_paths=["sources.json"], risk="Medium", risk_reason="单源", dependencies=[],
                    tests=["新闻卡片回放"], rollback_conditions=["采集为空"], reserved_decisions=[],
                    production=dict(kind="source", source_id="pony_news_structured", checks=["连续两次健康"]))
    b.append(dict(event="contract", producer="codex-scheduled", contract=contract), 190)
    b.append(dict(event="run_failed", reason="ci_failed", head_sha=head, changed=False), 190)
    b.append(dict(event="run_started", run_id=b.run_id, key="run:" + b.run_id,
                  at=datetime.now(timezone.utc).isoformat(), deadline=b.budget.deadline.isoformat()))
    b.append(dict(event="health_queue_updated", run_id=b.run_id, global_state_valid=True))
    pr = dict(number=191, node_id="pr191", body="Primary task: Refs #190", state="open",
              merged=False, draft=False, base=dict(ref="main", sha=old),
              head=dict(ref=branch, sha=head, repo=dict(full_name=b.repo)))
    mutations = []
    reads = []

    def api(path, **kwargs):
        if path == f"repos/{b.repo}/compare/{head}...{main}":
            return dict(status="diverged", ahead_by=10, behind_by=5,
                        base_commit=dict(sha=head), merge_base_commit=dict(sha=old))
        if path == "graphql":
            assert "convertPullRequestToDraft" in kwargs["payload"]["query"]
            mutations.append(kwargs["payload"]["variables"]["pr"])
            pr["draft"] = True
            return {}
        assert path == f"repos/{b.repo}/pulls/191"
        reads.append(path)
        if len(reads) == 2:
            if change == "new_head":
                pr["head"]["sha"] = "a" * 40
            if change == "new_base":
                pr["base"]["sha"] = main
            if change == "new_main":
                b.main_sha = lambda: "b" * 40
        if change == "main_after_draft" and pr["draft"]:
            b.main_sha = lambda: "c" * 40
        return deepcopy(pr)

    b.api = api
    monkeypatch.setattr(cycle, "assert_trusted_checkout", lambda client: client.main_sha())
    monkeypatch.setattr(delivery, "assert_trusted_checkout", cycle.assert_trusted_checkout)
    task = dict(b.row, contract=contract, contract_digest=digest(contract), ci_failed=True,
                open_pr=dict(number=191, headRefName=branch, headRefOid=head))
    assert recovery_state(b, task, b.events(190), main, b.events(190)[-1:])
    assert task["refresh_required"]
    state = dict(select_tasks([task], b.policy), tasks=[task], main_sha=main, events=b.events())
    if change == "no_refresh":
        del task["refresh_required"]
    lease = cycle.claim(b, b.policy, state)["claim"]
    if change == "wrong_ancestor":
        pr["base"]["sha"] = "d" * 40
    elif change == "missing_proof":
        b.api = lambda path, **kw: {} if "/compare/" in path else api(path, **kw)
    elif change == "paused":
        b.row["labels"].append("automation:paused")
    elif change == "dependency":
        b.row["blockers"] = [123]
    elif change == "expired":
        lease["lease_until"] = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
    if change:
        with pytest.raises(DevelopmentError):
            delivery.prepare_repair(b, b.policy, 191)
        assert mutations == (["pr191"] if change == "main_after_draft" else [])
        return
    for _ in range(2):
        result = delivery.prepare_repair(b, b.policy, 191)
        assert result["draft"] and result["base_sha"] == main and result["head_sha"] == head
    assert mutations == ["pr191"]
    with pytest.raises(DevelopmentError, match="主分支已变化"):
        github_gate(b, b.policy, pr, main, head)


def test_only_conflicting_product_waits():
    b = Board(221)
    b.api = lambda _: {"state":"open", "labels":[{"name":"robtaxi-repair"}]}
    b.paginate = lambda _: [{"filename":"app/feed.py", "previous_filename":"app/old_feed.py"}]
    reserved = reserved_paths(b, {"entries":[{"issue":190, "actionable":True}]}, {190:[{"number":191}]})
    for name, blocked in [("app/feed.py", True), ("app/old_feed.py", True), ("app/render.py", False)]:
        task = {"contract":{"allowed_paths":[name]}}
        defer_conflicts(task, reserved)
        assert bool(task.get("blocked_reason")) == blocked


def test_catchup_order_and_dedup(monkeypatch):
    def run(n):
        return {"workflow_id":99, "head_branch":"main", "event":"schedule", "status":"completed",
                "id":n, "run_attempt":1, "created_at":f"2026-12-{n}T01:00:00Z"}
    monkeypatch.setattr(health, "latest_normal_run", lambda b: [run(13)])
    monkeypatch.setattr(health, "pages", lambda *a: [run(n) for n in (13,12,11,10)])
    consumed = {("10",1):{"production_date":"2026-12-10"}}
    assert [r["id"] for r in health.missed_sources(Board(210), consumed)] == [11,12,13]


def test_two_failures_pause_until_evidence_changes():
    b = Board(250)
    b.row.update(body="## 验收标准\n- [ ] 准确", type="需求", risk="Low", assignees=1, status="开发中")
    for n in range(2):
        b.append({"event":"run_failed", "changed": True, "reason":"tests_failed", "key":str(n),
                  "at":f"2026-12-1{n}T01:00:00Z", "evidence_digest":digest(b.row["body"])}, 250)
    assert cycle.snapshot(b, b.policy)["next_action"] is None
    b.row["body"] += "\n "
    assert cycle.snapshot(b, b.policy)["next_action"] is None
    b.row["body"] += "\n复现输入已补全"
    assert cycle.snapshot(b, b.policy)["next_action"]["kind"] == "plan"


def test_health_without_notify_uses_matching_base_only(monkeypatch):
    b = Board(250)
    run = {"id":7, "head_sha":"a" * 40, "run_attempt":2, "_artifacts":[]}
    report = {"run":{"event_name":"schedule", "github_run_id":"7", "github_run_attempt":"2",
                     "commit_sha":run["head_sha"], "repository":b.repo},
              "source_report":{"available":True, "sha256":"original"}, "findings":[]}
    rows = {"robtaxi-base":({"stage_status":{}}, "original"), "robtaxi-health":(report,"health")}
    monkeypatch.setattr(health, "artifact_json", lambda c, r, a, name, f: rows.get(name,(None,None)))
    assert health.source_inputs(b, run)[0] == report
    report["source_report"]["sha256"] = "different"
    with pytest.raises(DevelopmentError):
        health.source_inputs(b, run)


@pytest.mark.parametrize("label", ["automation:human", "automation:paused"])
def test_manual_hold_added_during_execution_survives_checkpoint(label):
    policy = cycle.load_policy()
    client = cycle.GitHub(policy)
    client.lane = "product"
    state = {"tasks":[{**new_task(902), "labels":[label]}]}
    client.api = lambda _: {"labels":[{"name":label}]}
    client.gh = lambda *a: pytest.fail("人工保留期间不得修改标签")
    with pytest.raises(DevelopmentError, match="暂停"):
        cycle.checkpoint(client, policy, state, 902, {"event":"contract"})
    with pytest.raises(DevelopmentError, match="暂停"):
        client.label(902, "ready")


def test_interrupted_merge_requires_new_lease_clean_open_original_pr_then_only_once():
    from scripts.development_delivery import merge_attempt_key
    client = Board(250)
    result = {"issue":250, "contract_digest":"contract"}
    key = merge_attempt_key(client, [], 300, "head", "base", result)
    old = {**result, "event":"merge_attempt", "key":key, "pr":300, "base_sha":"base", "head_sha":"head",
           "lane":"product", "run_id":"older"}
    history = [old, {"event":"run_expired", "run_id":"older"}]
    live = {"state":"open", "head":{"sha":"head"}, "base":{"sha":"base"}, "mergeable":True,
            "auto_merge":None, "draft":False, "mergeable_state":"clean", "merged":False,
            "body":"Primary task: Refs #250"}
    client.api = lambda _: live
    for invalid in (history[:1], history+[old], [dict(old, run_id=client.run_id), history[1]]):
        with pytest.raises(DevelopmentError):
            merge_attempt_key(client, invalid, 300, "head", "base", result)
    assert merge_attempt_key(client, history, 300, "head", "base", result) == key+":resume"
    for field, value in (("merged",True), ("auto_merge",{}), ("mergeable",None), ("state","closed")):
        client.api = lambda _: {**live, field:value}
        with pytest.raises(DevelopmentError):
            merge_attempt_key(client, history, 300, "head", "base", result)


def planned_board(monkeypatch, n=75):
    b = Board(n)
    b.row.update(type="优化", target="本月", risk="High", priority="P2", status="待办",
                 body="## 验收标准\n- [ ] 同批状态准确", assignees=1)
    b.run_started = {"event":"run_started", "run_id": b.run_id, "key":"run:" + b.run_id,
                     "at":datetime.now(timezone.utc).isoformat(), "deadline":b.budget.deadline.isoformat()}
    b.append(b.run_started)
    b.changed_since = lambda *args: []
    b.api = lambda path: {"state": "open"}
    monkeypatch.setattr(cycle, "assert_trusted_checkout", lambda client: client.main_sha())
    contract = {"schema_version": "robtaxi-execution-v1", "issue": n, "version": 1,
                "base_sha": b.main_sha(), "goal": "传递业务状态", "acceptance": ["不猜测业务结果"],
                "allowed_paths": ["app/report.py"], "relevant_paths": ["app/report.py"],
                "risk": "High", "risk_reason": "共同路线", "dependencies": [], "tests": ["pytest"],
                "production": {"kind": "task", "checks": ["同批可核对"], "required_runs": 2},
                "rollback_conditions": ["误报"], "reserved_decisions": []}
    b.append({"event": "contract", "producer": "codex-scheduled", "contract": contract, "key": "v1"}, n)
    return b, contract


def submit(b, payload, stage):
    n = b.row["number"]
    state = lambda: cycle.snapshot(b, b.policy, n)
    cycle.checkpoint(b, b.policy, state(), n, payload)
    result = cycle.release_task(b, b.policy, state(), n, stage)
    assert result == cycle.release_task(b, b.policy, state(), n, stage)


def test_scope_repair_same_run_keeps_branch_budget_and_stops_after_two(monkeypatch, tmp_path):
    b, contract = planned_board(monkeypatch)
    dispatch = lambda: worker.dispatch_work(b, b, b.policy, tmp_path)
    for version in (2, 3, 4):
        handoff = dispatch()["handoff"]
        assert handoff["claim"]["action"] == "execute" and b.row["status"] == "开发中"
        assert handoff["task"]["contract"]["version"] == version - 1
        submit(b, {"event":"run_failed", "reason":"replan_required", "stage":"blocked",
                   "summary":"方案缺少同批状态传递文件", "changed":False}, "blocked")
        assert b.row["status"] == "待办"
        if version == 4:
            break
        action = dispatch()["handoff"]
        assert action["claim"]["action"] == "plan" and action["task"]["replan_attempt"] == version - 1
        assert dispatch()["handoff"]["resumed"]
        contract = dict(contract, version=version, allowed_paths=contract["allowed_paths"] + [f"app/status{version}.py"])
        for bad in ({"production": dict(contract["production"], required_runs=1)},
                    {"acceptance": ["直接通过"]}, {"risk": "Low"}, {"allowed_paths":["app/self_check.py"]}):
            with pytest.raises(DevelopmentError):
                cycle.checkpoint(b, b.policy, cycle.snapshot(b, b.policy, 75), 75,
                                 {"event":"contract", "contract":dict(contract, **bad)})
        submit(b, {"event":"contract", "contract":contract}, "planned")
    state = cycle.snapshot(b, b.policy)
    assert not state["next_action"] and "已修订两次" in state["tasks"][0]["hold_reason"]
    assert len([e for e in b.events(75) if e["event"] == "contract"]) == 3


def test_previous_unmodified_block_restore_and_protected_handoff(monkeypatch, tmp_path):
    b, contract = planned_board(monkeypatch)
    contract["allowed_paths"].append("app/self_check.py")
    b.append({"event":"task_claimed", "action":"execute", "key":"old"}, 75)
    b.append({"event":"run_failed", "key":"stop", "claim_key":"old", "reason":"blocked", "changed":False,
              "contract_digest":digest(contract), "stage":"blocked", "summary":"未允许修改 app/industry_agent/import_events.py"}, 75)
    b.append({"event":"task_released", "claim_key":"old", "stage":"blocked", "run_id":"old",
              "evidence_key":"stop", "evidence_digest":digest(contract)}, 75)
    handoff = worker.dispatch_work(b, b, b.policy, tmp_path)["handoff"]
    assert handoff["task"]["protected_paths"] == ["app/self_check.py"]
    assert handoff["claim"]["action"] == "plan"
    revised = dict(contract, version=2, reserved_decisions=["automation_policy"])
    submit(b, {"event":"contract", "contract":revised}, "planned")
    assert not cycle.snapshot(b, b.policy)["next_action"]
    assert "automation:human" in b.row["labels"] and b.row["status"] == "待办"


def test_real_failures_survive_plan_change(monkeypatch, tmp_path):
    b, contract = planned_board(monkeypatch)
    for version in (1, 2):
        assert worker.dispatch_work(b, b, b.policy, tmp_path)["next_action"]["kind"] == "execute"
        submit(b, {"event":"run_failed", "reason":"replan_required", "stage":"blocked",
                   "summary":"改码失败且遗漏重要业务文件", "changed":True}, "blocked")
        if version == 1:
            assert worker.dispatch_work(b, b, b.policy, tmp_path)["next_action"]["kind"] == "plan"
            submit(b, {"event":"contract", "contract":dict(contract, version=2)}, "planned")
    state = cycle.snapshot(b, b.policy)
    assert not state["next_action"] and state["tasks"][0]["repair_attempts"] == 2


@pytest.mark.parametrize("kind", ["related", "partial", "required"])
def test_evidence_required_to_reclassify_dependencies(monkeypatch, tmp_path, kind):
    b, contract = planned_board(monkeypatch, 61)
    contract["dependencies"] = [62]
    b.row["blockers"] = [62]
    assert not cycle.snapshot(b, b.policy)["next_action"]
    b.row["blockers"] = []
    assert worker.dispatch_work(b, b, b.policy, tmp_path)["next_action"]["kind"] == "plan"
    revised = dict(contract, version=2, dependencies=[] if kind == "related" else [62])
    event = {"event":"contract", "contract":revised}
    with pytest.raises(DevelopmentError, match="依赖"):
        cycle.checkpoint(b, b.policy, cycle.snapshot(b, b.policy, 61), 61, event)
    revised["dependency_evidence"] = {"62": {"kind": kind, "path":"app/report.py",
                                               "reason":"可独立记录日期", "quote":"def report_date("}}
    monkeypatch.setattr(cycle, "run", lambda *a, **kw: "def report_date(row):")
    submit(b, event, "planned")
    state = cycle.snapshot(b, b.policy)
    if kind == "required":
        assert not state["next_action"] and state["tasks"][0]["blockers"] == [62]
    else:
        assert state["next_action"] == {"issue":61, "kind":"execute"}
        if kind == "partial":
            assert state["tasks"][0]["partial_dependencies"] == [62] and state["tasks"][0]["draft_only"]
        else:
            assert not state["tasks"][0].get("partial_dependencies")


def test_ready_task_precedes_intake_and_plans_without_health(monkeypatch, tmp_path):
    b, _ = planned_board(monkeypatch, 65)
    b.tasks = lambda: [deepcopy(b.row), new_task(999), dict(deepcopy(b.row), number=66, priority="P1")]
    def history(n=None):
        return b.log.get(n, [])
    b.events = history
    action = worker.dispatch_work(b, b, b.policy, tmp_path)
    assert action["next_action"] == {"issue":65, "kind":"execute"}
    submit(b, {"event":"checkpoint", "stage":"pr_created", "summary":"已提交审核"}, "waiting_review")
    assert b.row["status"] == "待验证"


@pytest.mark.parametrize("reason", ["reserved_decision", "replan_required"])
@pytest.mark.parametrize("expired", [False, True])
def test_interrupted_after_checkpoint_before_release(monkeypatch, tmp_path, reason, expired):
    b, _ = planned_board(monkeypatch)
    worker.dispatch_work(b, b, b.policy, tmp_path)
    cycle.checkpoint(b, b.policy, cycle.snapshot(b, b.policy), 75,
                     {"event": "run_failed", "stage": "blocked", "changed": False, "reason": reason,
                      "summary": "原执行说明未包括 app/missing.py", "missing_path": "app/missing.py"})
    if expired:
        b.append({"event": "run_expired", "run_id": b.run_id})
        b.run_id = "next-run"
    elif reason == "replan_required":
        result = worker.dispatch_work(b, b, b.policy, tmp_path)
        assert result["next_action"] == {"kind":"plan", "issue":75}
        assert len([e for e in b.events(75) if e["event"] == "task_released"]) == 1
    else:
        assert cycle.snapshot(b, b.policy)["next_action"]["kind"] == "release"
        cycle.release_task(b, b.policy, cycle.snapshot(b, b.policy), 75, "blocked")
    state = cycle.snapshot(b, b.policy)
    if reason == "reserved_decision":
        assert not state["next_action"] and "app/missing.py" in state["tasks"][0]["hold_reason"]
    else:
        assert state["next_action"] == {"kind":"plan", "issue":75}


def test_committed_files_decide_conflicts_and_partial_cannot_deliver(monkeypatch):
    from app.development_replan import recover_plan
    b, contract = planned_board(monkeypatch, 61)
    task = dict(b.row, contract=contract, contract_digest=digest(contract), open_pr={"number":45})
    contract["allowed_paths"].append("app/source.py")
    b.paginate = lambda path: [{"filename":"app/report.py"}]
    recover_plan(task, [], b.policy, b, {190: {"app/source.py"}})
    assert select_tasks([task], b.policy)["next_action"]["kind"] == "delivery"
    assert not select_tasks([dict(task, partial_dependencies=[62])], b.policy)["next_action"]
    recover_plan(task, [], b.policy, b, {190: {"app/report.py"}})
    assert not select_tasks([task], b.policy)["next_action"]


def test_bad_existing_dependencies_are_local(monkeypatch):
    b, contract = planned_board(monkeypatch, 61)
    b.append({"event": "contract", "producer": "codex-scheduled", "contract": dict(contract, issue=65), "key": "65"}, 65)
    contract["dependencies"] = [61]
    b.tasks = lambda: [deepcopy(b.row), dict(deepcopy(b.row), number=65)]
    state = cycle.snapshot(b, b.policy)
    assert state["next_action"]["issue"] == 65 and "自身" in state["excluded"][0]["reason"]
    contract["dependencies"] = [9999]
    b.api = lambda path: {"state": "open", "pull_request": {}}
    assert cycle.snapshot(b, b.policy)["next_action"]["issue"] == 65


def test_dependency_cannot_be_self(monkeypatch, tmp_path):
    b, old = planned_board(monkeypatch)
    b.changed_since = lambda *_: ["app/report.py"]
    assert worker.dispatch_work(b, b, b.policy, tmp_path)["next_action"]["kind"] == "plan"
    with pytest.raises(DevelopmentError, match="依赖自己"):
        cycle.checkpoint(b, b.policy, cycle.snapshot(b, b.policy), 75,
                         {"event": "contract", "contract": dict(old, version=2, dependencies=[75])})


def test_different_missing_paths_are_distinct_but_claim_is_not_a_reset(monkeypatch):
    from app.development_replan import recover_plan
    b, contract = planned_board(monkeypatch)
    task = dict(b.row, contract=contract, contract_digest=digest(contract))
    events = [{"event":"task_claimed", "key":"old", "action":"execute"},
              {"event":"run_failed", "claim_key":"old", "stage":"blocked", "reason":"replan_required",
               "summary":"遗漏文件", "contract_digest":digest(contract), "missing_path":"app/first.py"}]
    first = deepcopy(task)
    recover_plan(first, events, b.policy, b, {})
    events.extend({"event":"contract", "producer":"codex-scheduled", "key":k, "replan_key":first["replan_key"]}
                  for k in ("first", "second"))
    same = deepcopy(task)
    recover_plan(same, events, b.policy, b, {})
    assert "两次" in same["hold_reason"]
    events[1]["missing_path"] = "app/another.py"
    recover_plan(task, events, b.policy, b, {})
    assert task["replan_attempt"] == 1
