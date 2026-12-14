from copy import deepcopy

import pytest

from app import development_project_gate as gate
from app.development_policy import DevelopmentError


class Client:
    repo = "owner/repo"
    policy = {"branch_prefix": "codex/development-"}

    def __init__(self):
        repo = {"full_name": self.repo}
        self.probe = {"id": 91, "run_attempt": 1, "path": f".github/workflows/{gate.WORKFLOW}",
                      "head_sha": "main", "head_branch": "main", "repository": repo, "head_repository": repo,
                      "event": "workflow_dispatch", "conclusion": "success", "status": "completed",
                      "updated_at": "2026-12-01T01:10:10Z"}
        self.run = {**self.probe, "id": 81, "head_sha": "head", "event": "pull_request",
                    "display_title": "Project gate PR 191 ready_for_review ready",
                    "pull_requests": [{"number": 191, "head": {"sha": "head"}, "base": {"sha": "main", "ref": "main"}}]}
        self.check = {"id": 45, "conclusion": "failure", "status": "completed",
                      "completed_at": "2026-12-01T01:00:00Z", "name": gate.GATE, "head_sha": "head",
                      "app": {"slug": "github-actions"}, "details_url": "https://github.com/owner/repo/actions/runs/81/job/45"}
        self.task = {"number": 190, "contract_digest": "contract",
                     "open_pr": {"number": 191, "headRefOid": "head", "isDraft": False}}
        self.pr = {"state": "open", "merged": False, "draft": False, "node_id": "pr-node",
                   "head": {"sha": "head", "repo": repo, "ref": "codex/development-190"},
                   "base": {"sha": "main", "ref": "main"}}
        self.job = {"id": 65, "run_id": 91, "run_attempt": 1, "name": gate.GATE, "conclusion": "success",
                    "steps": [{"name": gate.VERIFY_STEP, "conclusion": "success"}]}
        self.log = ('project-task-gate\tVerify Project task governance\t'
                    '2026-12-01T01:10:00.1234567Z {"issue": 190, "phase": "postflight", "status": "待验证"}')
        self.comparison = {"status": "ahead", "files": [{"filename": "app/development_cycle.py"}]}
        self.history, self.posts = [], []
        self.failure = True

    def context(self, *_):
        return {"head_sha": "head", "current_check": self.check, "current_run": self.run,
                "covered_failure_keys": ["old-ci"], "original_check_id": 45, "current_read_failure": self.failure}

    def api(self, path, *, payload=None, read_only=True):
        if "/workflows/" in path:
            return {"workflow_runs": [self.probe]}
        if path.endswith("attempts/1/jobs?per_page=100"):
            return {"total_count": 1, "jobs": [self.job]}
        if "/compare/" in path:
            return self.comparison
        if path.endswith("pulls/191"):
            return self.pr
        if path.endswith("actions/runs/81"):
            return self.run
        if path == "graphql":
            assert not read_only and payload["variables"] == {"pr": "pr-node"}
            self.posts.append("draft")
            self.pr["draft"] = True
            return {"data": {"convertPullRequestToDraft": {"pullRequest": {"id": "pr-node", "isDraft": True}}}}
        raise AssertionError(path)

    def events(self, issue):
        assert issue == 190
        return self.history

    def append(self, event, issue):
        assert issue == 190
        self.history.append(event)

    def gh_read(self, *args):
        assert args == ("run", "view", "--repo", self.repo, "--job", "65",
                        "--attempt", str(self.probe["run_attempt"]), "--log")
        return self.log

    def gh(self, *args):
        assert args == ("api", "--method", "POST", "repos/owner/repo/actions/jobs/45/rerun")
        self.posts.append("rerun")

    def snapshot(self):
        return gate.project_gate_recovery(self, self.task, self.history, "main")


@pytest.fixture
def client(monkeypatch):
    client = Client()
    monkeypatch.setattr(gate, "read_failure_context", client.context)
    return client


@pytest.mark.parametrize("change", ["newer_red", "old", "fork", "other_issue", "echo", "bad_step",
                                    "other_attempt", "other_run", "changed_project"])
def test_probe_requires_trusted_success_and_exact_read(client, change):
    if change == "newer_red":
        client.probe["conclusion"] = "failure"
    elif change == "old":
        client.probe["updated_at"] = client.check["completed_at"]
    elif change == "fork":
        client.probe["head_repository"] = {"full_name": "other/repo"}
    elif change == "other_issue":
        client.log = client.log.replace("190", "57")
    elif change == "echo":
        client.log = client.log.replace("Z {", "Z echo {")
    elif change == "bad_step":
        client.job["steps"][0]["conclusion"] = "skipped"
    elif change == "other_attempt":
        client.job["run_attempt"] = 2
    elif change == "other_run":
        client.job["run_id"] = 92
    else:
        client.probe["head_sha"] = "old"
        client.comparison["files"] = [{"filename": ".github/robtaxi-project-governance.json"}]
    assert client.snapshot()["state"] == "blocked"
    assert client.posts == []


def test_one_retry_then_wait_for_real_new_gate(client):
    expected = client.snapshot()
    assert expected["action"] == "rerun_job" and expected["covered_failure_keys"] == ["old-ci"]
    gate.retry_project_gate(client, client.task, expected)
    assert client.snapshot()["state"] == "pending" and client.posts == ["rerun"]
    with pytest.raises(DevelopmentError):
        gate.retry_project_gate(client, client.task, expected)
    assert client.posts == ["rerun"]
    client.check.update(id=46, conclusion="success")
    assert client.snapshot()["state"] == "recovered"


def test_unknown_post_result_cannot_repeat_after_restart(client, monkeypatch):
    recovery = client.snapshot()
    def lost(*_):
        raise DevelopmentError("remote result unknown")
    monkeypatch.setattr(client, "gh", lost)
    with pytest.raises(DevelopmentError, match="unknown"):
        gate.retry_project_gate(client, client.task, recovery)
    assert len(client.history) == 1 and client.snapshot()["state"] == "pending"


def test_interrupted_before_draft_needs_a_new_operator_probe(client, monkeypatch):
    client.run["pull_requests"][0]["base"]["sha"] = "old"
    recovery = client.snapshot()
    original_api = client.api
    def interrupt(path, **kwargs):
        if path == "graphql":
            raise DevelopmentError("interrupted before conversion")
        return original_api(path, **kwargs)
    monkeypatch.setattr(client, "api", interrupt)
    with pytest.raises(DevelopmentError, match="interrupted"):
        gate.retry_project_gate(client, client.task, recovery)
    client.history[-1]["at"] = "2020-01-01T00:00:00Z"
    waiting = client.snapshot()
    assert waiting["state"] == "pending" and "#190" in waiting["reason"] and not client.posts
    client.probe["run_attempt"] = 2
    client.job["run_attempt"] = 2
    def new_probe_jobs(path, **kwargs):
        return original_api(path.replace("attempts/2/jobs", "attempts/1/jobs"), **kwargs)
    monkeypatch.setattr(client, "api", new_probe_jobs)
    resumed = client.snapshot()
    assert resumed["action"] == "refresh_ready" and resumed["evidence_key"] != recovery["evidence_key"]


def test_new_product_failure_and_changed_pr_cannot_be_retried(client):
    recovery = client.snapshot()
    client.pr["head"]["sha"] = "changed"
    with pytest.raises(DevelopmentError):
        gate.retry_project_gate(client, client.task, recovery)
    assert not client.history
    client.failure = False
    assert client.snapshot() == {}


@pytest.mark.parametrize("message", ["HTTP 410", "failed to get run log: log not found", "log not found"])
def test_expired_log_holds_only_its_pr(client, monkeypatch, message):
    def missing(*_):
        raise gate.RequestFailure(["gh", "run", "view", "--job", "45", "--attempt", "1", "--log-failed"], message, 1, 0.1)
    monkeypatch.setattr(gate, "read_failure_context", missing)
    assert client.snapshot()["state"] == "unverified"


@pytest.mark.parametrize("message", ["HTTP 403", "unexpected failure"])
def test_permission_and_unknown_errors_propagate(client, monkeypatch, message):
    def denied(*_):
        raise gate.RequestFailure(["gh", "run", "view", "--job", "45", "--attempt", "1", "--log-failed"], message, 1, 0.1)
    monkeypatch.setattr(gate, "read_failure_context", denied)
    with pytest.raises(gate.RequestFailure):
        client.snapshot()


def test_refresh_checks_current_base_and_never_accepts_draft_green(client):
    client.run["pull_requests"][0]["base"]["sha"] = "old"
    client.probe["head_sha"] = "old"
    recovery = client.snapshot()
    assert recovery["action"] == "refresh_ready"
    gate.retry_project_gate(client, client.task, recovery)
    client.task["open_pr"]["isDraft"] = True
    resumed = client.snapshot()
    assert resumed["action"] == "resume_ready"
    gate.retry_project_gate(client, client.task, resumed)
    client.task["open_pr"]["isDraft"] = False
    client.run["pull_requests"][0]["base"]["sha"] = "main"
    client.run["display_title"] = "Project gate PR 191 converted_to_draft draft"
    client.check.update(id=46, conclusion="success")
    assert client.snapshot()["state"] == "pending" and client.posts == ["draft"]
    client.run["display_title"] = "Project gate PR 191 ready_for_review ready"
    assert client.snapshot()["state"] == "recovered"


def test_ready_check_rejects_other_head_base_pr_or_draft(client):
    assert gate.is_ready_gate_check(client, client.check, 191, "head", "main")
    for args in [(190, "head", "main"), (191, "old", "main"), (191, "head", "old")]:
        assert not gate.is_ready_gate_check(client, client.check, *args)
    client.run["display_title"] = "Project gate PR 191 converted_to_draft draft"
    assert not gate.is_ready_gate_check(client, client.check, 191, "head", "main")
    fake = deepcopy(client.check)
    fake["details_url"] = fake["details_url"].replace("/81/", "/999/").replace("owner/repo", "other/repo")
    assert not gate.is_ready_gate_check(client, fake, 191, "head", "main")
