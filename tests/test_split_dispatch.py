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
    assert result["handoff"]["claim"]["issue"] == number and b.row["status"] == "开发中"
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
    b.row["body"] += "\n复现输入已补全"
    assert cycle.snapshot(b, b.policy)["next_action"]["kind"] == "plan"
