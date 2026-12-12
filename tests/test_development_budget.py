"""弹性吞吐不放宽并发、预算、恢复与相关交付验收边界。"""
from datetime import datetime, timedelta, timezone
import copy

import pytest

from app.development_budget import daily_seconds, remaining_seconds, impact_from_diff, conflicts, require_independent, pending_deliveries, verifier_for_task
from app.development_cycle import active_claim, claim, release_task, load_policy, initialize_run, checkpoint
from app.development_runtime import GitHub
from app.development_policy import DevelopmentError, reserve, select_tasks, validate_policy, digest


def policy():
    return {**load_policy(), "schema_version": "robtaxi-autonomy-policy-v3", "throughput": "budgeted",
            "daily_tasks": None, "daily_merges": None, "daily_runtime_seconds": 5400,
            "queue_order": "critical_then_priority_then_stage",
            "stop_conditions": load_policy()["stop_conditions"] + ["daily_budget_exhausted"]}


def run_event(run, at, minutes):
    return {"event": "run_started", "key": f"run:{run}", "run_id": run, "at": at.isoformat(),
            "deadline": (at + timedelta(minutes=minutes)).isoformat()}


def test_preview_checks_source_binding_pending_scope_and_recovery():
    from app.development_budget import delivery_preview
    task = {"state": "OPEN", "number": 57, "health_source": "zoox"}
    pending = [{"issue": 73, "impact_keys": ["shared:production"], "merge_sha": "a"},
               {"issue": 58, "impact_keys": ["source:lta"], "merge_sha": "b"}]
    rows = delivery_preview(None, task, pending, [])
    assert [(row["issue"], row["blocking"]) for row in rows] == [(73, True)]
    assert delivery_preview(None, task, pending[1:], []) == []
    assert all(not row["blocking"] for row in delivery_preview(None, {**task, "health_source": None}, pending, []))
    same = [{**pending[0], "issue": 57, "adoption_key": "revision2"}]
    failure = {"event": "historical_production_requeue", "issue": 57, "merge_sha": "a", "adoption_key": "revision2"}
    assert delivery_preview(None, task, same, [failure]) == []
    assert delivery_preview(None, task, same, [{**failure, "adoption_key": "revision1"}])


def test_preview_preserves_both_sides_of_a_rename():
    from app.development_budget import delivery_preview
    class Client:
        repo = "test/repo"
        def api(self, endpoint):
            assert endpoint.endswith("/base...head")
            return {"files": [{"filename": "docs/moved.md", "previous_filename": "app/shared.py"}]}
    task = {"number": 57, "state": "OPEN", "open_pr": {"number": 2, "baseRefOid": "base", "headRefOid": "head"}}
    assert delivery_preview(Client(), task, [{"issue": 73, "impact_keys": ["source:lta"]}], [])[0]["blocking"]


def test_daily_budget_rebuilds_completed_and_interrupted_reservations():
    now = datetime(2026, 10, 29, 4, tzinfo=timezone.utc)
    start = now - timedelta(hours=2)
    rows = [run_event("finished", start, 90),
            {"event": "run_finished", "run_id": "finished", "at": (start + timedelta(minutes=20)).isoformat()},
            run_event("interrupted", now - timedelta(minutes=40), 30)]
    assert daily_seconds(rows, now) == 3000
    assert remaining_seconds(rows, policy(), now) == 2400
    rows += [run_event("current", now - timedelta(minutes=5), 40)]
    assert daily_seconds(rows, now) == 5400
    assert remaining_seconds(rows, policy(), now, active_run_id="current") == 2100


def test_midnight_does_not_refresh_existing_deadline():
    now = datetime(2026, 10, 29, 16, 10, tzinfo=timezone.utc)
    start = now - timedelta(minutes=30)
    rows = [run_event("cross-day", start, 90)]
    assert daily_seconds(rows, now, active_run_id="cross-day") == 600
    assert daily_seconds(rows, now) == 4200
    assert rows[0]["deadline"] == (start + timedelta(minutes=90)).isoformat()


def test_v3_removes_count_gate_but_requires_real_run_and_budget():
    p = policy(); validate_policy(p)
    now = datetime.now(timezone.utc); rows = [run_event("real-run", now - timedelta(minutes=1), 30)]
    first = reserve(rows, p, now, "merge", "merge-one"); rows.append(first)
    assert reserve(rows, p, now, "merge", "merge-two")["kind"] == "merge"
    with pytest.raises(DevelopmentError): reserve(rows, p, now, "merge", "merge-one")
    with pytest.raises(DevelopmentError): reserve([], p, now, "task", "orphan")
    p["daily_tasks"] = 3
    with pytest.raises(DevelopmentError): validate_policy(p)


def task(n, **kwargs):
    return {"number": n, "state": "OPEN", "status": "待办", "priority": "P1", "type": "Bug",
            "target": "本周", "labels": [], "blockers": [], "assignees": 1, "contract": None,
            "risk": "Medium", "events": [], **kwargs}


def test_actionable_critical_precedes_p0_and_blocked_critical_does_not_starve_queue():
    p = {**policy(), "mode": "active"}
    rows = [task(1, priority="P0"), task(2, health_actionable=True, health_severity="critical"),
            task(3, health_actionable=True, health_severity="critical", blocked_reason="限流未解除")]
    result = select_tasks(rows, p)
    assert result["next_action"] == {"kind": "plan", "issue": 2}
    assert {"issue": 3, "reason": "限流未解除"} in result["excluded"]
    rows[1]["repair_attempts"] = 2
    assert select_tasks(rows, p)["next_action"]["issue"] == 1


def test_only_actual_single_source_diff_proves_independence():
    before = {"defaults": {"limit": 4}, "sources": [{"id": "x", "url": "old"}, {"id": "y", "url": "same"}]}
    after = copy.deepcopy(before); after["sources"][0]["url"] = "new"
    assert impact_from_diff(["sources.json", "tests/test_x.py"], before=before, after=after) == ["source:x"]
    after["defaults"]["limit"] = 3
    assert impact_from_diff(["sources.json"], before=before, after=after) == ["shared:production"]
    assert impact_from_diff(["app/filter.py"]) == ["shared:production"]
    assert impact_from_diff(["docs/guide.md", "tests/test_x.py"]) == []
    assert conflicts(None, []) and conflicts(["shared:production"], ["source:x"])
    assert not conflicts(["source:x"], ["source:y"])


def test_pending_deliveries_block_only_related_scope_and_retire_verified_regression_chain():
    delivery = {"event": "delivery", "issue": 1, "contract_digest": "contract", "merge_sha": "old", "impact_keys": ["source:x"], "production": {"kind": "source"}}
    rows = [delivery]
    require_independent(["source:y"], rows, 2)
    with pytest.raises(DevelopmentError): require_independent(["source:x"], rows, 2)
    with pytest.raises(DevelopmentError): require_independent(["source:x"], rows, 1)
    rows += [{"event": "production_requeue", "issue": 1, "merge_sha": "old", "contract_digest": "contract"}]
    require_independent(["source:x"], rows, 1)
    rows += [{**delivery, "merge_sha": "new", "supersedes": ["old"]}, {"event": "production_verified", "issue": 1, "merge_sha": "new", "contract_digest": "contract"}]
    assert pending_deliveries(rows) == []


def test_historical_unknown_impact_blocks_until_verified_or_bound_regression():
    rows = [{"event": "historical_delivery_adopted", "issue": 46, "key": "adoption", "facts": {
        "merge_sha": "old", "production": {"kind": "task"}}}]
    with pytest.raises(DevelopmentError): require_independent(["source:x"], rows, 57)
    with pytest.raises(DevelopmentError): require_independent(["shared:production"], rows, 46)
    rows.append({"event": "historical_production_requeue", "issue": 46, "merge_sha": "old", "adoption_key": "wrong"})
    with pytest.raises(DevelopmentError): require_independent(["shared:production"], rows, 46)
    rows.append({"event": "historical_production_requeue", "issue": 46, "merge_sha": "old", "adoption_key": "adoption"})
    require_independent(["shared:production"], rows, 46)
    rows.append({"event": "historical_production_verified", "issue": 46, "merge_sha": "old", "adoption_key": "adoption"})
    require_independent(["source:x"], rows, 57)


class Client:
    def __init__(self):
        self.policy = policy(); self.run_id = "budgeted-run"; self.control = []
        self.history = {1: [], 2: []}; now = datetime.now(timezone.utc)
        self.run_started = run_event(self.run_id, now, 30); self.control.append(self.run_started)
        self.control.append({"event": "health_queue_updated", "run_id": self.run_id, "global_state_valid": True})
        self.budget = type("Budget", (), {"check": lambda self: None, "remaining": lambda self: 1800})()
        self.budget.deadline = now + timedelta(minutes=30)
    def events(self, issue=None): return self.control if issue is None else self.history[issue]
    def append(self, event, issue=None): self.events(issue).append(event)
    def set_project_status(self, issue, status): pass


def test_release_then_claim_another_task_same_day_and_reject_stale_evidence(monkeypatch):
    client = Client(); p = {**client.policy, "mode": "active"}; client.policy = p
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "a" * 40)
    rows = [task(1), task(2)]
    def state(n): return {"main_sha": "a" * 40, "tasks": rows, "events": client.control, "conflicting_running": [], "next_action": {"kind": "plan", "issue": n}}
    first = claim(client, p, state(1), issue=1)["claim"]
    with pytest.raises(DevelopmentError): claim(client, p, state(2), issue=2)
    with pytest.raises(DevelopmentError): release_task(client, p, state(1), 1, "planned")
    client.append({"event": "contract", "key": "saved-plan", "claim_key": first["key"]}, 1)
    release_task(client, p, state(1), 1, "planned")
    release_task(client, p, state(1), 1, "planned")
    assert active_claim(client.control, 1, datetime.now(timezone.utc)) is None
    second = claim(client, p, state(2), issue=2)["claim"]
    assert first["key"] != second["key"] and second["issue"] == 2
    assert len([e for e in client.control if e.get("event") == "task_released"]) == 1
    # 即使任务侧评论落后，控制记录中的释放也必须禁止旧任务继续写。
    rows[0]["events"] = [first]
    with pytest.raises(DevelopmentError, match="有效"):
        checkpoint(client, p, state(1), 1, {"event": "checkpoint", "stage": "blocked", "summary": "旧上下文"})


def test_v3_claim_cannot_reuse_old_run_health_proof(monkeypatch):
    client = Client(); p = {**client.policy, "mode": "active"}; client.policy = p
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "a" * 40)
    for row in client.control:
        if row.get("event") == "health_queue_updated": row["run_id"] = "yesterday"
    state = {"main_sha": "a" * 40, "tasks": [task(1)], "events": client.control,
             "conflicting_running": [], "next_action": {"kind": "plan", "issue": 1}}
    with pytest.raises(DevelopmentError, match="本轮尚无可信"):
        claim(client, p, state, issue=1)


def test_insufficient_remaining_budget_cannot_start_another_issue(monkeypatch):
    client = Client(); p = {**client.policy, "mode": "active"}
    client.budget.remaining = lambda: 899
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "a" * 40)
    state = {"main_sha": "a" * 40, "tasks": [task(1)], "events": client.control,
             "conflicting_running": [], "next_action": {"kind": "plan", "issue": 1}}
    with pytest.raises(DevelopmentError, match="15分钟"):
        claim(client, p, state, issue=1)
    assert not any(e.get("event") == "task_claimed" for e in client.control)


def test_new_run_only_receives_reconstructed_remaining_daily_time(monkeypatch, tmp_path):
    now = datetime.now(timezone.utc).replace(hour=2, minute=40, second=0, microsecond=0)
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None): return now.astimezone(tz or timezone.utc)
    monkeypatch.setattr("app.development_cycle.datetime", FrozenDatetime)
    monkeypatch.setattr("app.development_recovery.datetime", FrozenDatetime)
    earlier = now - timedelta(minutes=30)
    rows = [run_event("earlier-run", earlier, 90),
            {"event": "run_finished", "run_id": "earlier-run", "at": (earlier + timedelta(minutes=20)).isoformat()}]
    client = GitHub(policy())
    monkeypatch.setattr(client, "events", lambda: rows)
    monkeypatch.setattr(client, "append", rows.append)
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "a" * 40)
    monkeypatch.setattr("app.development_cycle.ROOT", tmp_path)
    event = initialize_run(client, client.policy, "new-budgeted-run", start=True)
    duration = (datetime.fromisoformat(event["deadline"]) - datetime.fromisoformat(event["at"])).total_seconds()
    assert 4199 <= duration <= 4200


def test_health_queries_use_recoverable_transport_but_mutations_do_not():
    from app.health_loop_sync import GhMetadataClient
    calls = []
    class Transport:
        def gh_read(self, *args): calls.append("read"); return "{}"
        def gh(self, *args): calls.append("write"); return "{}"
    client = GhMetadataClient(); client.transport = Transport()
    client._run(["api", "graphql", "-f", "query=query { viewer { login } }"])
    client._run(["api", "graphql", "-f", "query=mutation { change }"])
    client._run(["issue", "comment", "1", "--body", "正式事件"])
    assert calls == ["read", "write", "write"]


def test_old_policy_context_cannot_be_upgraded_to_get_new_budget(monkeypatch, tmp_path):
    now = datetime.now(timezone.utc); rows = [run_event("old-v2-run", now - timedelta(minutes=5), 90)]
    client = GitHub(policy()); monkeypatch.setattr(client, "events", lambda: rows)
    monkeypatch.setattr("app.development_cycle.ROOT", tmp_path)
    with pytest.raises(DevelopmentError, match="旧策略"):
        initialize_run(client, client.policy, "old-v2-run", start=True)
    assert len(rows) == 1


def test_source_verifier_requires_completed_formal_health_link_not_contract_claim():
    p = {**policy(), "automatic_source_verifiers": True}
    binding = {"issue": 150, "source_id": "src", "incident_key": "source:src:empty", "kind": "source", "name": "source_health_v1", "required_runs": 3}
    event = {"event": "source_verifier_bound", "binding": binding, "key": f"source-verifier:{digest(binding)}", "health_queue_key": "health-proof", "production_run_id": "100"}
    proof = {"event": "health_queue_updated", "key": "health-proof", "complete": True, "production_run_id": "100",
             "entries": [{"issue": 150, "source_id": "src", "incident_key": "source:src:empty", "actionable": True}]}
    assert verifier_for_task(p, 150, [event]) == {}
    assert verifier_for_task(p, 150, [proof, event])["required_runs"] == 3
    assert verifier_for_task(p, 151, [proof, event]) == {}
    proof["complete"] = False
    assert verifier_for_task(p, 150, [proof, event]) == {}


def test_v3_new_health_task_has_all_assessment_fields():
    from app.health_loop_sync import GhMetadataClient
    client = GhMetadataClient(); client.transport = type("Transport", (), {"policy": policy()})()
    fields = client._task_fields({"source_id": "src", "risk": "Medium"})
    assert {"Status", "Priority", "Task Type", "Change Risk", "Area", "Impact", "Urgency", "Reach", "Recurrence",
            "Effort", "Priority Score", "Target", "Remedy", "Route"} <= fields.keys()

@pytest.mark.parametrize("hour,minute,expected", [(10, 29, 0), (10, 30, 5400), (11, 45, 900), (12, 0, 0)])
def test_window_bounds(hour, minute, expected):
    from app.development_budget import BEIJING, window_seconds
    assert window_seconds(datetime(2026, 11, 9, hour, minute, tzinfo=BEIJING)) == expected


def test_scheduled_host_can_wake_before_window():
    from app.development_budget import BEIJING, scheduled_start_delay
    for hour, minute, result in [(10, 28, 120), (10, 30, 0), (12, 5, 0)]:
        assert scheduled_start_delay(datetime(2026, 11, 9, hour, minute, tzinfo=BEIJING)) == result


@pytest.fixture
def afternoon_run(monkeypatch, tmp_path):
    client = GitHub(policy())
    rows = []
    class Clock(datetime):
        instant = datetime(2026, 11, 11, 8, tzinfo=timezone.utc)  # 北京时间 16:00

        @classmethod
        def now(cls, tz=None):
            return cls.instant.astimezone(tz or timezone.utc)

    monkeypatch.setattr("app.development_cycle.datetime", Clock)
    monkeypatch.setattr("app.development_recovery.datetime", Clock)
    monkeypatch.setattr("app.development_cycle.ROOT", tmp_path)
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "a" * 40)
    monkeypatch.setattr(client, "events", lambda: rows)
    monkeypatch.setattr(client, "append", rows.append)
    return client, rows, Clock


@pytest.mark.parametrize("offset,trigger,opt_in", [
    (-1, "manual", True), (30 * 60, "manual", True), (24 * 3600, "manual", True),
    (0, "schedule", True), (0, None, True), (0, "manual", False),
    (28 * 60, "manual", True),  # 仅余两分钟，只允许已有租约收尾。
])
def test_one_off_window_rejects_invalid_start(afternoon_run, offset, trigger, opt_in):
    client, rows, clock = afternoon_run
    clock.instant += timedelta(seconds=offset)
    with pytest.raises(DevelopmentError):
        initialize_run(client, client.policy, "one-off-run", start=True, trigger=trigger, one_off_test=opt_in)
    assert rows == []


@pytest.mark.parametrize("morning_minutes,expected", [(0, 30), (68, 22)])
def test_one_off_lease_uses_original_budget_and_can_only_be_used_once(afternoon_run, morning_minutes, expected):
    client, rows, clock = afternoon_run
    morning = clock.instant.replace(hour=2, minute=30)
    rows.extend([run_event("morning-run", morning, 90),
                 {"event": "run_finished", "run_id": "morning-run",
                  "at": (morning + timedelta(minutes=morning_minutes)).isoformat()}])
    first = initialize_run(client, client.policy, "one-off-run", start=True, trigger="manual", one_off_test=True)
    assert first["one_off_test_at"] == "2026-11-11T16:00:00+08:00" and first["trigger"] == "manual"
    assert datetime.fromisoformat(first["deadline"]) == clock.instant + timedelta(minutes=expected)
    clock.instant += timedelta(minutes=1)
    assert initialize_run(client, client.policy, "one-off-run")["deadline"] == first["deadline"]
    with pytest.raises(DevelopmentError):
        initialize_run(client, client.policy, "another-run", start=True, trigger="manual", one_off_test=True)
    rows.append({"event": "run_finished", "run_id": "one-off-run", "at": clock.instant.isoformat()})
    with pytest.raises(DevelopmentError, match="已登记"):
        initialize_run(client, client.policy, "another-run", start=True, trigger="manual", one_off_test=True)
    assert len([e for e in rows if "one_off_test_at" in e]) == 1


def test_release_when_another_delivery_blocks_claimed_source(monkeypatch):
    from app.development_budget import delivery_preview, pending_deliveries
    client = Client()
    p = client.policy
    p["mode"] = "active"
    monkeypatch.setattr("app.development_cycle.set_status", lambda *args: None)
    row = task(1, health_source="zoox")
    state = {"events": client.control, "tasks": [row], "next_action": {"kind": "plan", "issue": 1}, "conflicting_running": False, "main_sha": "a"*40}
    monkeypatch.setattr("app.development_cycle.assert_trusted_checkout", lambda _: "a"*40)
    claim(client, p, state, issue=1)
    prior = {"event": "delivery", "key": "delivery:73", "issue": 73, "merge_sha": "abc",
             "contract_digest": "contract73", "production": {"kind": "task"}, "impact_keys": ["source:lta"]}
    client.control.append(prior)
    with pytest.raises(DevelopmentError, match="证据"):
        release_task(client, p, state, 1, "waiting_production")
    prior["impact_keys"] = ["shared:production"]
    # 已有其他交付不能让尚无代码的来源任务直接释放再反复领取。
    with pytest.raises(DevelopmentError, match="证据"):
        release_task(client, p, state, 1, "waiting_production")
    row["open_pr"] = {"number": 4, "baseRefOid": "base", "headRefOid": "head"}
    client.repo = "test/repo"
    client.api = lambda path: {"files": [{"filename": "app/parser.py"}]}
    result = release_task(client, p, state, 1, "waiting_production")
    assert result["evidence_key"] == prior["key"] and result["waiting_on_deliveries"][0]["issue"] == 73
    assert active_claim(client.control, 1, datetime.now(timezone.utc)) is None
    client.control.append({"event": "production_verified", "issue": 73, "merge_sha": "abc", "contract_digest": "contract73"})
    assert delivery_preview(client, row, pending_deliveries(client.control), client.control) == []


def test_snapshot_can_plan_five_sources_beside_shared_historical_delivery():
    from app.development_cycle import snapshot
    client = Client()
    p = {**client.policy, "mode": "active"}
    issues = [57, 58, 146, 172, 175]
    client.tasks = lambda: [task(n) for n in issues] + [task(200, blockers=[73])]
    client.history.update({n: [] for n in [*issues, 200]})
    client.pulls = client.merged_pulls = lambda: []
    client.main_sha = lambda: "a" * 40
    client.control += [{"event": "historical_delivery_adopted", "issue": 73, "key": "scope-73",
                        "facts": {"pr": 86, "merge_sha": "old", "production": {"kind": "task"},
                                  "impact_keys": ["shared:production"]}},
                       {"event": "health_queue_updated", "production_run_id": "432", "complete": True,
                        "entries": [{"issue": n, "source_id": f"src-{n}", "severity": "critical",
                                     "actionable": True} for n in issues]}]
    state = snapshot(client, p)
    assert [(row["issue"], row["kind"]) for row in state["queue"]] == [(n, "plan") for n in issues]
    for row in state["tasks"][:5]:
        assert [r["issue"] for r in row["pending_delivery_conflicts"]] == [73]
    assert {row["issue"] for row in state["excluded"]} == {200}


@pytest.mark.parametrize(("stage", "kind"), [({}, "plan"), ({"contract": {"a": 1}}, "execute"),
    ({"open_pr": {"number": 2}, "review_needed": True}, "review"),
    ({"open_pr": {"number": 2}, "ci_failed": True}, "execute")])
def test_non_delivery_stages_proceed_beside_held_pr(stage, kind):
    p = {**policy(), "mode": "active"}
    conflict = [{"issue": 73, "blocking": True}]
    queue = select_tasks([task(57, pending_delivery_conflicts=conflict, **stage),
                          task(58, open_pr={"number": 3}, pending_delivery_conflicts=conflict)], p)
    assert queue["next_action"] == {"kind": kind, "issue": 57}
    assert queue["excluded"][0]["issue"] == 58 and "#73" in queue["excluded"][0]["reason"]


def test_related_child_may_ship_only_registered_work_parent_still_pending():
    adoption = {"event": "historical_delivery_adopted", "issue": 73, "key": "reg1", "facts": {
        "merge_sha": "parent", "production": {"kind": "task"}, "impact_keys": ["shared:production"],
        "remaining_scope": ["修复历史格式"], "remaining_issue": 152}}
    rows = [adoption]
    require_independent(["shared:production"], rows, 152)
    with pytest.raises(DevelopmentError):
        require_independent(["source:z"], rows, 153)
    rows.append({"event": "production_verified", "issue": 152, "merge_sha": "child"})
    assert [d["adoption_key"] for d in pending_deliveries(rows)] == ["reg1"]
    rows.append({**adoption, "key": "reg2", "facts": {**adoption["facts"], "remaining_scope": []}})
    with pytest.raises(DevelopmentError):
        require_independent(["shared:production"], rows, 152)


def test_repair_cannot_replace_another_binding_or_reduce_observations():
    from app.development_budget import superseded_deliveries
    production = {"kind": "source", "source_id": "zoox", "required_runs": 3}
    prior = {"event": "delivery", "issue": 57, "merge_sha": "old", "contract_digest": "oldcontract",
             "production": production}
    failure = {**prior, "event": "production_requeue"}
    for changed in [{"kind": "none"}, {**production, "source_id": "lta"}, {**production, "required_runs": 2}]:
        with pytest.raises(DevelopmentError):
            superseded_deliveries([prior, failure], 57, changed)
    with pytest.raises(DevelopmentError):
        superseded_deliveries([prior, {**failure, "issue": 58}], 57, production)
    with pytest.raises(DevelopmentError):
        superseded_deliveries([prior, failure, {**prior, "merge_sha": "other"}], 57, production)


def test_successive_bound_repair_can_finish_only_one_linear_chain():
    from app.development_budget import delivery_token, superseded_deliveries
    production = {"kind": "source", "source_id": "zoox", "required_runs": 3}
    first = {"event": "delivery", "issue": 58, "merge_sha": "A", "contract_digest": "ca", "production": production}
    second = {**first, "merge_sha": "B", "contract_digest": "cb", "supersedes_tokens": [delivery_token(first)]}
    failures = [{**d, "event": "production_requeue"} for d in (first, second)]
    rows = [first, failures[0], second]
    with pytest.raises(DevelopmentError, match="失败证据"):
        superseded_deliveries(rows, 58, production)
    rows.append(failures[1])
    require_independent(["source:zoox"], rows, 58)
    tokens = superseded_deliveries(rows, 58, production)
    assert tokens == [delivery_token(second)]
    third = {**first, "merge_sha": "C", "contract_digest": "cc", "supersedes_tokens": tokens}
    verified = {**third, "event": "production_verified"}
    assert len(pending_deliveries([*rows, third])) == 3
    assert pending_deliveries([*rows, third, verified]) == []
    sibling = {**first, "merge_sha": "sibling", "supersedes_tokens": [delivery_token(first)]}
    back_edge = {**first, "supersedes_tokens": [delivery_token(second)]}
    for invalid_chain in ([*rows, sibling], [back_edge, failures[0], second, failures[1]]):
        with pytest.raises(DevelopmentError):
            superseded_deliveries(invalid_chain, 58, production)


def test_unique_legacy_sha_parent_is_resumable_but_late_or_ambiguous_proof_is_not():
    from app.development_budget import superseded_deliveries, delivery_token
    production = {"kind": "source", "source_id": "zoox", "required_runs": 3}
    old = {"event": "delivery", "issue": 58, "merge_sha": "A", "contract_digest": "ca", "production": production}
    repair = {**old, "merge_sha": "B", "contract_digest": "cb", "supersedes": ["A"]}
    failure_a = {**old, "event": "production_requeue"}
    failure_b = {**repair, "event": "production_requeue"}
    rows = [old, failure_a, repair, failure_b]
    assert superseded_deliveries(rows, 58, production) == [delivery_token(repair)]
    assert pending_deliveries([*rows, {**repair, "event": "production_verified"}]) == []
    ambiguous = {**old, "contract_digest": "other"}
    for bad in ([old, repair, failure_a, failure_b], [ambiguous, *rows]):
        with pytest.raises(DevelopmentError):
            superseded_deliveries(bad, 58, production)


def test_review_rejection_release_requires_the_current_lease_version_and_contract():
    client = Client()
    now = datetime.now(timezone.utc)
    claim = {"event": "task_claimed", "issue": 1, "run_id": client.run_id, "key": "current-review",
             "action": "review", "lease_until": (now + timedelta(minutes=20)).isoformat()}
    client.control.append(claim)
    state = {"main_sha": "base", "tasks": [{"number": 1, "open_pr": {"headRefOid": "head"}, "contract_digest": "plan"}]}
    review = {"event": "review", "key": "review-request", "producer": "codex-scheduled", "verdict": "changes_requested",
              "claim_key": claim["key"], "head_sha": "head", "base_sha": "base", "contract_digest": "plan"}
    for key in ("claim_key", "head_sha", "base_sha", "contract_digest", "producer", "verdict"):
        client.history[1] = [{**review, key: "incorrect"}]
        with pytest.raises(DevelopmentError, match="缺少"):
            release_task(client, client.policy, state, 1, "changes_requested")
    client.history[1] = [review]
    assert release_task(client, client.policy, state, 1, "changes_requested")["evidence_key"] == "review-request"
    assert active_claim(client.control, 1, now) is None
