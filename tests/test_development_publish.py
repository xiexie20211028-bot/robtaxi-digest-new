from types import SimpleNamespace

import pytest
from scripts import development_publish as p


def test_recover_local_and_remote(tmp_path):
    remote = tmp_path / "remote.git"
    p.git(tmp_path, "init", "--bare", str(remote))
    root = tmp_path / "task"
    p.git(tmp_path, "init", "-b", "task", str(root))
    p.git(root, "config", "user.name", "Test")
    p.git(root, "config", "user.email", "test@example.org")
    p.git(root, "remote", "add", "origin", str(remote))
    p.git(root, "commit", "--allow-empty", "-m", "base")
    (root / "fix.py").write_text("value = 1\n")
    contract = dict(allowed_paths=["fix.py"], risk="Medium", reserved_decisions=[])
    policy = dict(protected_paths=[".github/**"], high_impact_paths=[])
    head = p.save(root, contract, policy, "fix")
    assert p.save(root, contract, policy, "fix") == head
    assert p.ensure_uploaded(root, "task", None, head, lambda: None) == "uploaded"
    assert p.ensure_uploaded(root, "task", None, head, pytest.fail) == "verified"
    with pytest.raises(p.DevelopmentError):
        p.ensure_uploaded(root, "task", None, "a"*40, pytest.fail)
    (root / "unrelated").write_text("leave")
    with pytest.raises(p.DevelopmentError):
        p.save(root, contract, policy, "fix")
    assert (root / "unrelated").read_text() == "leave"


def test_lost_push_response(monkeypatch):
    versions = iter([None, "new", "new"])
    monkeypatch.setattr(p, "remote", lambda *a: next(versions))
    def lost(*args):
        raise p.DevelopmentError("unknown")
    monkeypatch.setattr(p, "git", lost)
    assert p.ensure_uploaded(None, "branch", None, "new", lambda: None) == "uploaded"


def test_lost_draft_response():
    rows = []
    def create(*args, **kwargs):
        rows.append(dict(draft=True, state="open", number=191, base={"ref":"main"},
                         head=dict(repo=dict(full_name="a/b"), sha="new", ref="branch"),
                         body="Primary task: Refs #190", labels=[{"name":"label"}]))
        raise p.DevelopmentError("response lost")
    client = SimpleNamespace(repo="a/b", policy=dict(pull_request_label="label"),
                             paginate=lambda path: rows, api=create)
    assert p.draft(client, 190, "branch", "new", lambda: None) == 191
    assert p.draft(client, 190, "branch", "new", pytest.fail) == 191
    assert len(rows) == 1


def test_two_repairs_do_not_restart_with_new_shift():
    policy = dict(max_repair_attempts=2)
    task = dict(repair_attempts=1,contract_digest="c",events=[
        dict(event="run_failed",reason="tests_failed",head_sha="bad",contract_digest="c")])
    with pytest.raises(p.DevelopmentError):
        p.repair_allowed(task,"bad",policy)
    p.repair_allowed(task,"changed",policy)
    with pytest.raises(p.DevelopmentError):
        p.repair_allowed(dict(task,repair_attempts=2),"changed",policy)


@pytest.mark.parametrize("interrupted", ["after_draft", "after_proof"])
def test_saved_publication_resumes_once_without_new_checkpoint(monkeypatch, tmp_path, interrupted):
    from test_split_dispatch import planned_board
    from app import development_cycle as cycle
    from app.development_dispatch import dispatch_work
    b, _ = planned_board(monkeypatch, 65)
    lease = dispatch_work(b, b, b.policy, tmp_path)["handoff"]["claim"]
    head = "b" * 40
    payload = dict(event="checkpoint", summary="已测试并提交原草稿", head_sha=head)
    for stage in ("tests_passed", "pr_created"):
        if stage != "pr_created" or interrupted == "after_proof":
            cycle.checkpoint(b, b.policy, cycle.snapshot(b, b.policy,65), 65, dict(payload, stage=stage))
    pr = dict(number=238,body="Primary task: Refs #65",headRefName=b.policy["branch_prefix"]+"65",
              headRefOid=head,baseRefName="main",isDraft=True,createdAt=lease["at"],state="OPEN")
    b.pulls = lambda: [pr]
    b.issue_pulls = lambda _: [pr]
    state = cycle.snapshot(b,b.policy)
    if interrupted == "after_proof":
        assert state["next_action"] == {"kind":"release","issue":65}
        assert state["tasks"][0]["resume_release"] == "waiting_review"
    else:
        assert state["next_action"] == {"kind":"execute","issue":65}
        assert state["tasks"][0]["resume_publish"]
    b.api = lambda path: dict(number=238,state="open",draft=True,body=pr["body"],
        head=dict(repo=dict(full_name=b.repo),sha=head,ref=pr["headRefName"]),
        base=dict(ref="main",sha=b.main_sha()),labels=[{"name":b.policy["pull_request_label"]}])
    monkeypatch.setattr(p, "assert_trusted_checkout", lambda _: b.main_sha())
    for _ in range(2):
        receipt = p.publish(b,b.policy,65,False)
        assert receipt["released"] == "release:"+lease["key"]
        assert receipt["pr"] == 238 and receipt["upload"] == "verified"
    assert b.row["status"] == "待验证"
    for book in (b.events(), b.events(65)):
        assert sum(e["event"]=="task_released" for e in book)==1
    before = len(b.events(65))
    for stage in ("tests_passed","pr_created"):
        assert cycle.checkpoint(b,b.policy,cycle.snapshot(b,b.policy,65),65,dict(payload,stage=stage))["skipped"]
    assert len(b.events(65)) == before
    pr["headRefOid"] = "d"*40
    with pytest.raises(p.DevelopmentError):
        p.publish(b,b.policy,65,False)
    with pytest.raises(p.DevelopmentError):
        cycle.checkpoint(b,b.policy,cycle.snapshot(b,b.policy,65),65,dict(payload,stage="pr_created"))

@pytest.mark.parametrize("case", [
    "missing", "lost_response", "not_saved", "refused", "permission_read", "wrong_head",
    "new_base", "switched_issue", "expired", "paused", "changed_after_write", "next_shift",
    "paused_after_write", "expired_after_write", "budget", "frozen", "fork", "not_draft",
])
def test_resume_unlabelled_draft_without_recreating_or_pushing(monkeypatch, tmp_path, case):
    from datetime import datetime, timezone
    from test_split_dispatch import planned_board
    from app import development_cycle as cycle
    from app.development_dispatch import dispatch_work
    from app.development_recovery import RequestFailure

    b, contract = planned_board(monkeypatch, 65)
    # 已绑定验收的任务才能在新班次进入审核队列。
    contract["production"].update(verifier="feature_v1", assertions={"brief_fields": ["title"]})
    lease = dispatch_work(b, b, b.policy, tmp_path)["handoff"]["claim"]
    head = "b" * 40
    cycle.checkpoint(b, b.policy, cycle.snapshot(b, b.policy, 65), 65,
                     dict(event="checkpoint", stage="tests_passed", summary="原提交测试通过", head_sha=head))
    pr = dict(number=238, body="Primary task: Refs #65", headRefName=b.policy["branch_prefix"]+"65",
              headRefOid=head, baseRefName="main", isDraft=True, createdAt=lease["at"], state="OPEN")
    b.pulls = lambda: [pr]
    b.issue_pulls = lambda _: [pr]
    monkeypatch.setattr(p, "assert_trusted_checkout", lambda _: b.main_sha())
    monkeypatch.setattr(p, "ensure_uploaded", lambda *a: pytest.fail("不应重新上传"))
    monkeypatch.setattr(p, "draft", lambda *a: pytest.fail("不能再次创建草稿"))
    row = dict(number=238, state="open", draft=True, body=pr["body"],
               head=dict(repo=dict(full_name=b.repo), sha=head, ref=pr["headRefName"]),
               base=dict(ref="main", sha=b.main_sha()), labels=[])
    writes = []
    label = b.policy["pull_request_label"]

    def api(path, *, payload=None):
        if payload is None:
            assert path == f"repos/{b.repo}/pulls/238"
            if case == "permission_read":
                raise RequestFailure(["gh","api"], "HTTP 403", 1, 0)
            return row
        assert path == f"repos/{b.repo}/issues/238/labels" and payload == {"labels":[label]}
        writes.append(path)
        if case == "refused":
            raise RequestFailure(["gh","api"], "HTTP 403", 1, 0)
        if case != "not_saved":
            row["labels"].append({"name":label})
        if case == "changed_after_write":
            row["head"]["sha"] = "c"*40
        if case == "paused_after_write":
            b.row["labels"].append(b.policy["labels"]["paused"])
        if case == "expired_after_write":
            b.append(dict(event="run_expired", run_id=b.run_id, at=datetime.now(timezone.utc).isoformat()))
        if case in {"lost_response", "not_saved"}:
            raise RequestFailure(["gh","api"], "network timeout", 1, 0)
        return row["labels"]

    b.api = api
    if case == "next_shift":
        b.append(dict(event="run_expired", run_id=b.run_id, at=datetime.now(timezone.utc).isoformat()))
        b.run_id = "fresh-run"
        b.run_started = dict(b.run_started, run_id=b.run_id, key="run:"+b.run_id,
                             at=datetime.now(timezone.utc).isoformat())
        b.append(b.run_started)
        state = cycle.snapshot(b, b.policy)
        assert state["next_action"] == {"kind":"execute", "issue":65}
        assert state["tasks"][0]["retest_required"]
        assert not writes
        fresh = cycle.claim(b, b.policy, state, issue=65)["claim"]
        assert fresh["key"] != lease["key"] and fresh["repair_pr"] == 238
        cycle.checkpoint(b, b.policy, cycle.snapshot(b, b.policy, 65), 65,
                         dict(event="checkpoint", stage="tests_passed", summary="新班次重测通过", head_sha=head))
        assert p.publish(b, b.policy, 65, False)["released"] == "release:"+fresh["key"]
        assert len(writes) == 1
        return
    if case == "budget":
        b.budget.remaining = lambda: 130
    if case == "frozen":
        b.append(dict(event="release_freeze"))
    if case == "fork":
        row["head"]["repo"]["full_name"] = "someone/another"
    if case == "not_draft":
        row["draft"] = False
    if case == "wrong_head":
        row["head"]["sha"] = "c"*40
    if case == "new_base":
        row["base"]["sha"] = "c"*40
    if case == "switched_issue":
        row["body"] = "Primary task: Refs #66"
    if case == "expired":
        b.append(dict(event="run_expired", run_id=b.run_id, at=datetime.now(timezone.utc).isoformat()))
    if case == "paused":
        b.row["labels"].append(b.policy["labels"]["paused"])
    if case in {"missing", "lost_response"}:
        for _ in range(2):
            result = p.publish(b, b.policy, 65, False)
            assert result["pr"] == 238 and result["released"] == "release:"+lease["key"]
        assert len(writes) == 1 and b.row["status"] == "待验证"
        assert sum(e.get("stage") == "pr_created" for e in b.events(65)) == 1
        assert sum(e.get("stage") == "waiting_review" for e in b.events()) == 1
    else:
        with pytest.raises(p.DevelopmentError):
            p.publish(b, b.policy, 65, False)
        assert len(writes) == int(case in {"refused", "not_saved", "changed_after_write",
                                            "paused_after_write", "expired_after_write"})
        assert not any(e.get("stage") in {"pr_created","waiting_review"} for e in b.events(65))
