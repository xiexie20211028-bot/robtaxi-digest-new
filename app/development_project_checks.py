"""从 GitHub 的 PR 检查、作业及原日志还原一次真实的总盘读取失败。"""
from __future__ import annotations

import re

from app.development_policy import timestamp
from app.development_recovery import latest_required_checks

GATE = "project-task-gate"
WORKFLOW = "robtaxi-project-governance.yml"
WORKFLOW_PATH = f".github/workflows/{WORKFLOW}"
VERIFY_STEP = "Verify Project task governance"
# 旧版将交付器的 ci_failed 与执行者的封存回执分别写入。此条已在 #190 与 Actions 逐项核对。
PONY_CLAIM = "task:01a215b0-f35c-7ec1-940a-56d541fa590d:190:5"
PONY_HEAD = "0003bb1320076991f1d48488c3e2df042dfd4761"
READ_ERROR = re.compile(
    r"^\d{4}-\d\d-\d\dT[\d:.]+Z \[project-task-gate\] FAIL: "
    r"(?:无法读取 GitHub Project；为避免绕过门禁，已停止校验|"
    r"\[project-read-error\] kind=(?:authentication|permission|rate_limit|connection|timeout|service|"
    r"invalid_response|missing_data|unknown)(?: status=[45]\d\d)? 无法读取 GitHub Project)$", re.M
)


def read_job_log(client, job: dict, *, failed_only: bool) -> str:
    # 只传 job ID 时，gh 仍默认下载整条运行最新一次的日志包。
    return client.gh_read("run", "view", "--repo", client.repo, "--job", str(job["id"]),
                          "--attempt", str(job["run_attempt"]), "--log-failed" if failed_only else "--log")


def is_legacy_pony_failure(issue: int, pr: int, head: str, ci: dict, sealed: dict) -> bool:
    return (issue == 190 and pr == 191 and head == PONY_HEAD and ci.get("key") == f"ci-failed:{PONY_CLAIM}:{head}"
            and sealed.get("claim_key") == PONY_CLAIM and sealed.get("key") == f"run_failed:{PONY_CLAIM}:blocked:{head}")


def read_failure_context(client, task: dict, history: list[dict]) -> dict:
    pr = task.get("open_pr") or {}
    number, head = task["number"], pr.get("headRefOid")
    failures = [e for e in history if e.get("event") == "run_failed" and e.get("issue") == number
                and e.get("head_sha") == head and e.get("reason") == "ci_failed" and e.get("changed") is False
                and e.get("key") and e.get("at")]
    if not failures or not head:
        return {}
    prefix = f"repos/{client.repo}"
    required = client.policy["required_checks"]
    response = client.api(f"{prefix}/commits/{head}/check-runs?per_page=100&filter=all")
    rows = response.get("check_runs")
    if not isinstance(rows, list) or response.get("total_count") != len(rows) or len(rows) > 100:
        return {}
    rows = [c for c in rows if c.get("head_sha") == head and c.get("app", {}).get("slug") == "github-actions"]
    latest = latest_required_checks(rows, required)

    def others_passed(checks):
        return all(checks.get(name, {}).get("conclusion") == "success"
                   and checks[name].get("status") == "completed" for name in required if name != GATE)

    if GATE not in latest or not others_passed(latest):
        return {}
    workflow = client.api(f"{prefix}/actions/workflows/{WORKFLOW}")
    if workflow.get("path") != WORKFLOW_PATH or type(workflow.get("id")) is not int or workflow["id"] <= 0:
        return {}
    run_cache, failure_cache = {}, {}

    def trusted_run(check):
        match = re.fullmatch(rf"https://github\.com/{re.escape(client.repo)}/actions/runs/(\d+)/job/{check['id']}",
                             check.get("details_url") or "")
        if not match:
            return {}
        run_id = int(match[1])
        if run_id not in run_cache:
            run = client.api(f"{prefix}/actions/runs/{run_id}")
            trusted = (run.get("id") == run_id and run.get("path") == WORKFLOW_PATH and run.get("workflow_id") == workflow["id"]
                       and run.get("event") == "pull_request" and run.get("head_sha") == head
                       and run.get("repository", {}).get("full_name") == client.repo
                       and run.get("head_repository", {}).get("full_name") == client.repo
                       and (not pr.get("headRefName") or run.get("head_branch") == pr["headRefName"])
                       and any(p.get("number") == pr["number"] and p.get("base", {}).get("ref") == "main"
                               and p.get("head", {}).get("sha") == head for p in run.get("pull_requests", [])))
            run_cache[run_id] = run if trusted else {}
        return run_cache[run_id]

    def is_read_failure(check):
        job_id = check["id"]
        if job_id not in failure_cache:
            run = trusted_run(check)
            if not run or check.get("conclusion") != "failure":
                return False
            job = client.api(f"{prefix}/actions/jobs/{job_id}")
            failed_steps = [s.get("name") for s in job.get("steps", []) if s.get("conclusion") == "failure"]
            valid = (job.get("id") == job_id and job.get("run_id") == run["id"] and job.get("name") == GATE
                     and type(job.get("run_attempt")) is int and job["run_attempt"] > 0
                     and job.get("conclusion") == "failure" and failed_steps == [VERIFY_STEP])
            if valid:
                log = read_job_log(client, job, failed_only=True)
                step = f"{GATE}\t{VERIFY_STEP}\t"
                valid = any(line.startswith(step) and READ_ERROR.fullmatch(line[len(step):])
                            for line in log.splitlines())
            failure_cache[job_id] = valid
        return failure_cache[job_id]

    covered = set()
    original = None
    for failure in sorted(failures, key=lambda e: timestamp(e["at"])):
        at = timestamp(failure["at"])
        previous = latest_required_checks([c for c in rows if c.get("started_at") and timestamp(c["started_at"]) <= at], required)
        check = previous.get(GATE, {})
        if (not check or not check.get("completed_at") or timestamp(check["completed_at"]) > at
                or not others_passed(previous) or any(not c.get("completed_at") or timestamp(c["completed_at"]) > at
                                                     for c in previous.values())):
            continue
        if "failed_checks" in failure:
            recorded = [{k: check.get(k) for k in ("name", "id", "details_url")}]
            if failure.get("pr") != pr["number"] or failure["failed_checks"] != recorded:
                continue
        if not is_read_failure(check):
            continue
        covered.add(failure["key"])
        original = (check["id"], failure["at"])
        for sealed in history:
            if (sealed.get("event") != "run_failed" or sealed.get("stage") != "blocked"
                    or sealed.get("issue") != number or sealed.get("head_sha") != head
                    or sealed.get("changed") is not False or not sealed.get("key")):
                continue
            legacy = is_legacy_pony_failure(number, pr["number"], head, failure, sealed)
            if legacy or (sealed.get("cause_key") == failure["key"] and failure.get("claim_key")
                          and sealed.get("claim_key") == failure["claim_key"]):
                covered.add(sealed["key"])
    current = latest[GATE]
    run = trusted_run(current) if covered else {}
    if not run:
        return {}
    return {"covered_failure_keys": sorted(covered), "head_sha": head, "failed_at": original[1],
            "original_check_id": original[0], "current_check": current, "current_run": run,
            "current_read_failure": is_read_failure(current), "other_required_ok": True}
