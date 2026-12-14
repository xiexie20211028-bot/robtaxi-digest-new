from copy import deepcopy
from urllib.parse import parse_qs, urlsplit

import pytest

from app.development_project_checks import read_failure_context
from app.development_project_gate import project_gate_recovery


HEAD = "0003bb1320076991f1d48488c3e2df042dfd4761"
BASE = "b" * 40
LEASE = "task:01a215b0-f35c-7ec1-940a-56d541fa590d:190:5"
OLD_KEY = f"ci-failed:{LEASE}:{HEAD}"
BLOCKED_KEY = f"run_failed:{LEASE}:blocked:{HEAD}"
GATE = "project-task-gate"
WORKFLOW = "robtaxi-project-governance.yml"
VERIFY = "Verify Project task governance"
OLD_ERROR = "[project-task-gate] FAIL: 无法读取 GitHub Project；为避免绕过门禁，已停止校验"


def at(minute):
    return f"2026-11-26T03:{minute:02}:00Z"


class EvidenceClient:
    repo = "owner/repo"
    policy = {"required_checks": ["validate", GATE], "branch_prefix": "codex/development-"}

    def __init__(self):
        repo = {"id": 1, "full_name": self.repo}
        self.pr = {"number": 191, "state": "open", "draft": False, "merged": False,
                   "body": "Primary task: Fixes #190", "head": {"sha": HEAD, "ref": "codex/development-190", "repo": repo},
                   "base": {"sha": BASE, "ref": "main", "repo": repo}}
        self.task = {"number": 190, "open_pr": {"number": 191, "headRefOid": HEAD, "isDraft": False}}
        self.checks, self.jobs, self.runs, self.logs = [], {}, {}, {}
        self.history = [
            {"event": "run_failed", "issue": 190, "at": at(15), "key": OLD_KEY, "head_sha": HEAD,
             "reason": "ci_failed", "changed": False, "stage": "blocked"},
            {"event": "run_failed", "issue": 190, "at": at(16), "key": BLOCKED_KEY, "head_sha": HEAD,
             "changed": False, "stage": "blocked", "claim_key": LEASE, "run_id": "schedule-26"},
            {"event": "task_released", "issue": 190, "at": at(17), "stage": "blocked", "evidence_key": BLOCKED_KEY,
             "claim_key": LEASE, "run_id": "schedule-26", "key": "release:190:1"}]
        self.add(11, "validate", "success", 6)
        self.add(12, GATE, "failure", 10)

    def add(self, job, name, conclusion, minute):
        run = 100 + job
        workflow = WORKFLOW if name == GATE else "robtaxi-pr-checks.yml"
        root = f"https://github.com/{self.repo}/actions/runs/{run}/job/{job}"
        self.checks.append({"id": job, "name": name, "details_url": root, "head_sha": HEAD, "status": "completed",
                            "started_at": at(minute), "completed_at": at(minute+1), "conclusion": conclusion,
                            "app": {"id": 15368, "slug": "github-actions"}})
        self.runs[run] = {"id": run, "run_attempt": 1, "workflow_id": 17 if name == GATE else 18,
                          "path": f".github/workflows/{workflow}", "head_sha": HEAD, "event": "pull_request",
                          "head_branch": self.pr["head"]["ref"], "repository": self.pr["base"]["repo"],
                          "head_repository": self.pr["head"]["repo"], "conclusion": conclusion, "status": "completed",
                          "pull_requests": [deepcopy(self.pr)]}
        self.jobs[job] = {"id": job, "run_id": run, "run_attempt": 1, "name": name, "head_sha": HEAD,
                          "html_url": root, "status": "completed", "conclusion": conclusion,
                          "steps": [{"number": 5, "name": VERIFY, "status": "completed", "conclusion": conclusion,
                                     "started_at": at(minute), "completed_at": at(minute+1)}]}
        self.logs[job] = f"{GATE}\t{VERIFY}\t{at(minute)[:-1]}.1000000Z {OLD_ERROR}\n"

    def api(self, path):
        uri = urlsplit(path)
        route = uri.path.removeprefix(f"repos/{self.repo}/")
        if route == "pulls/191":
            return self.pr
        if route == f"commits/{HEAD}/check-runs":
            params = parse_qs(uri.query)
            assert params.get("filter") == ["all"]
            page = int(params.get("page", [1])[0])
            rows = self.checks[(page - 1)*100:page*100]
            return {"total_count": len(self.checks), "check_runs": rows}
        if route.startswith("actions/workflows/"):
            name = route.split("/")[-1]
            assert name in (WORKFLOW, "17", "robtaxi-pr-checks.yml", "18")
            workflow = WORKFLOW if name in (WORKFLOW, "17") else "robtaxi-pr-checks.yml"
            return {"id": 17 if workflow == WORKFLOW else 18, "path": f".github/workflows/{workflow}"}
        parts = route.split("/")
        if parts[:2] == ["actions", "runs"]:
            run = self.runs[int(parts[2])]
            if parts[-1] == "jobs":
                jobs = [job for job in self.jobs.values() if job["run_id"] == run["id"]]
                return {"total_count": len(jobs), "jobs": jobs}
            return run
        if parts[:2] == ["actions", "jobs"]:
            return self.jobs[int(parts[2])]
        raise AssertionError(path)

    def gh_read(self, *args):
        job_id = int(args[5])
        assert args == ("run", "view", "--repo", self.repo, "--job", str(job_id),
                        "--attempt", str(self.jobs[job_id]["run_attempt"]), "--log-failed")
        return self.logs[job_id]


def evidence(client):
    return read_failure_context(client, client.task, client.history)


def test_reconstruct_legacy_single_read_failure_then_new_green():
    client = EvidenceClient()
    old = evidence(client)
    assert set(old["covered_failure_keys"]) == {OLD_KEY, BLOCKED_KEY}
    assert old["original_check_id"] == old["current_check"]["id"] == 12
    assert old["current_read_failure"] and old["other_required_ok"]
    client.add(13, GATE, "success", 20)
    new = evidence(client)
    assert set(new["covered_failure_keys"]) == {OLD_KEY, BLOCKED_KEY}
    assert new["current_check"]["id"] == 13 and new["current_run"]["id"] == 113
    assert new["head_sha"] == HEAD and not new["current_read_failure"]


def test_rerunning_the_same_workflow_preserves_its_first_failure():
    client = EvidenceClient()
    client.add(13, GATE, "success", 20)
    # GitHub 保留 run 112 的旧作业，同时给第二次尝试分配新作业。
    run_id = client.jobs[12]["run_id"]
    client.runs[run_id].update(run_attempt=2, conclusion="success")
    client.jobs[13].update(run_id=run_id, run_attempt=2)
    client.checks[-1]["details_url"] = f"https://github.com/{client.repo}/actions/runs/{run_id}/job/13"
    client.logs[13] = "第二次通过，没有第一次的错误"
    del client.runs[113]
    result = project_gate_recovery(client, client.task, client.history, BASE)
    assert result["state"] == "recovered" and result["attempt"] == 2
    assert set(result["covered_failure_keys"]) == {OLD_KEY, BLOCKED_KEY}


@pytest.mark.parametrize("change", ["echo", "wrong_step", "wrong_workflow", "fork", "wrong_pr",
                                    "wrong_base_branch", "wrong_head", "dispatch", "other_failed_then",
                                    "other_failed_now", "structured_mismatch", "different_step_output", "wrong_workflow_id",
                                    "missing_attempt"])
def test_ambiguous_or_untrusted_evidence_keeps_failure(change):
    client = EvidenceClient()
    if change == "echo":
        client.logs[12] = client.logs[12].replace("Z [", "Z echo [")
    elif change == "different_step_output":
        client.logs[12] = (f"{GATE}\tCheckout trusted governance rules\t{at(10)} {OLD_ERROR}\n"
                           f"{GATE}\t{VERIFY}\t{at(10)} [project-task-gate] FAIL: 任务表字段校验失败\n")
    elif change == "wrong_step":
        client.jobs[12]["steps"][0]["name"] = "Fetch candidate object without executing candidate rules"
    elif change == "wrong_workflow":
        client.runs[112]["path"] = ".github/workflows/other.yml"
    elif change == "wrong_workflow_id":
        client.runs[112]["workflow_id"] = 999
    elif change == "missing_attempt":
        del client.jobs[12]["run_attempt"]
    elif change == "fork":
        client.runs[112]["head_repository"] = {"full_name": "other/repo"}
    elif change == "wrong_pr":
        client.runs[112]["pull_requests"][0]["number"] = 999
    elif change == "wrong_base_branch":
        client.runs[112]["pull_requests"][0]["base"]["ref"] = "release"
    elif change == "wrong_head":
        client.runs[112]["head_sha"] = "c" * 40
    elif change == "dispatch":
        client.runs[112]["event"] = "workflow_dispatch"
    elif change == "other_failed_then":
        client.checks[0]["conclusion"] = "failure"
        client.add(14, "validate", "success", 18)
    elif change == "other_failed_now":
        client.add(14, "validate", "failure", 18)
    elif change == "structured_mismatch":
        client.history[0]["failed_checks"] = [{"name": GATE, "id": 999, "details_url": client.checks[1]["details_url"]}]
    assert not evidence(client)


def test_another_lease_checkpoint_is_not_cleared():
    client = EvidenceClient()
    client.history[1]["claim_key"] = "other"
    proof = evidence(client)
    assert BLOCKED_KEY not in proof.get("covered_failure_keys", [])


def test_only_checkpoint_explicitly_bound_to_new_failure_is_covered():
    client = EvidenceClient()
    claim = "task:schedule-next:190:1"
    failure = client.history[0]
    key = f"ci-failed:{claim}:{HEAD}"
    failure.update(key=key, claim_key=claim, pr=191,
                   failed_checks=[{k: client.checks[1][k] for k in ("name", "id", "details_url")}])
    checkpoint = client.history[1]
    checkpoint.update(key=f"run_failed:{claim}:blocked:{HEAD}", claim_key=claim, cause_key=key)
    assert set(evidence(client)["covered_failure_keys"]) == {key, checkpoint["key"]}
    del checkpoint["cause_key"]
    assert evidence(client)["covered_failure_keys"] == [key]


def test_latest_failure_with_other_cause_is_not_a_read_failure():
    client = EvidenceClient()
    client.add(14, GATE, "failure", 18)
    client.logs[14] = f"{GATE}\t{VERIFY}\t{at(18)} [project-task-gate] FAIL: 总盘字段未填写\n"
    proof = evidence(client)
    assert proof["original_check_id"] == 12
    assert proof["current_check"]["id"] == 14
    assert not proof["current_read_failure"]


def test_new_typed_read_error_is_recognized_only_in_its_official_step():
    client = EvidenceClient()
    message = "[project-task-gate] FAIL: [project-read-error] kind=authentication status=401 无法读取 GitHub Project"
    client.logs[12] = f"{GATE}\t{VERIFY}\t{at(10)} {message}\n"
    assert evidence(client)["current_read_failure"]


def test_check_was_still_running_when_the_original_failure_was_recorded():
    client = EvidenceClient()
    client.checks[0]["completed_at"] = at(18)
    assert not evidence(client)
