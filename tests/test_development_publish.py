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
