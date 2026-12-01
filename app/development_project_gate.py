"""只以正式 Actions 运行接续一次被总盘读取中断的 PR 检查。"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone

from app.development_policy import require, timestamp
from app.development_project_checks import GATE, VERIFY_STEP, WORKFLOW, WORKFLOW_PATH, read_failure_context, read_job_log
from app.development_recovery import RequestFailure

RESERVATION = "project_gate_retry_reserved"


def _ready_title(run: dict, pr_number: int) -> bool:
    return run.get("display_title") in {
        f"Project gate PR {pr_number} {action} ready"
        for action in ("opened", "edited", "synchronize", "reopened", "ready_for_review")
    }


def is_ready_gate_check(client, check: dict, pr_number: int, head_sha: str, main_sha: str) -> bool:
    """剔除转为 Draft 触发的检查；它可能晚于重新 Ready 才执行完。"""
    if check.get("name") != GATE or check.get("app", {}).get("slug") != "github-actions":
        return False
    match = re.fullmatch(rf"https://github\.com/{re.escape(client.repo)}/actions/runs/(\d+)/job/{check['id']}",
                         check.get("details_url", ""))
    if not match or check.get("head_sha") != head_sha:
        return False
    run = client.api(f"repos/{client.repo}/actions/runs/{match[1]}")
    return (run.get("path") == WORKFLOW_PATH and run.get("event") == "pull_request"
            and run.get("repository", {}).get("full_name") == client.repo
            and run.get("head_repository", {}).get("full_name") == client.repo
            and run.get("head_sha") == head_sha and _ready_title(run, pr_number)
            and any(pr.get("number") == pr_number and pr.get("base", {}).get("ref") == "main"
                    and pr["base"].get("sha") == main_sha and pr.get("head", {}).get("sha") == head_sha
                    for pr in run.get("pull_requests", [])))


def _successful_probe(client, issue: int, main_sha: str, failed_at: str) -> dict:
    """检查最近一次 main 手动校验，包括校验器输出的实际 Issue 和阶段。"""
    actions = f"repos/{client.repo}/actions"
    runs = client.api(f"{actions}/workflows/{WORKFLOW}/runs?branch=main&event=workflow_dispatch&per_page=20")
    # 新工作流按输入工单命名；其他工单的字段校验不会覆盖本次凭证复验。
    # 旧工作流没有工单名，只能以最近一条真实校验输出核对。
    run = next((r for r in runs.get("workflow_runs", [])
                if not str(r.get("display_title", "")).startswith("Project gate postflight ")
                or r.get("display_title") == f"Project gate postflight {issue}"), None)
    if not run:
        return {}
    if (run.get("path") != WORKFLOW_PATH
            or run.get("repository", {}).get("full_name") != client.repo
            or run.get("head_repository", {}).get("full_name") != client.repo
            or run.get("event") != "workflow_dispatch" or run.get("head_branch") != "main"
            or type(run.get("run_attempt")) is not int or run["run_attempt"] < 1
            or not run.get("head_sha") or run.get("conclusion") != "success"
            or run.get("status") != "completed" or not run.get("updated_at")
            or timestamp(run["updated_at"]) <= timestamp(failed_at)):
        return {}
    if run["head_sha"] != main_sha:
        comparison = client.api(f"repos/{client.repo}/compare/{run['head_sha']}...{main_sha}")
        files = comparison.get("files")
        protected = {".github/robtaxi-project-governance.json"}
        if (comparison.get("status") != "ahead" or not isinstance(files, list) or len(files) >= 300
                or any(p.get("filename") in protected or p.get("previous_filename") in protected for p in files)):
            return {}
    jobs = client.api(f"{actions}/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100")
    if jobs.get("total_count") != 1 or len(jobs.get("jobs", [])) != 1:
        return {}
    job, = jobs["jobs"]
    if (job.get("run_id") != run["id"] or type(job.get("run_attempt")) is not int or job["run_attempt"] != run["run_attempt"]
            or job.get("name") != GATE or job.get("conclusion") != "success"
            or not any(s.get("name") == VERIFY_STEP and s.get("conclusion") == "success" for s in job.get("steps", []))):
        return {}
    log = read_job_log(client, job, failed_only=False)
    step = f"{GATE}\t{VERIFY_STEP}\t"
    for line in log.splitlines():
        if not line.startswith(step):
            continue
        match = re.fullmatch(r"\d{4}-\d\d-\d\dT[\d:.]+Z (\{.*\})", line[len(step):])
        if match:
            try:
                result = json.loads(match[1])
            except ValueError:
                continue
            if (isinstance(result, dict) and result.get("issue") == issue
                    and result.get("phase") == "postflight" and result.get("status") in {"待验证", "观察中"}):
                return run
    return {}


def project_gate_recovery(client, task: dict, history: list[dict], main_sha: str) -> dict:
    """只读。旧失败无法还原、后来的失败原因变化时维持原有门禁。"""
    try:
        context = read_failure_context(client, task, history)
    except RequestFailure as exc:
        if exc.status not in {404, 410}:
            raise
        return {"state": "unverified", "reason": "原云端检查或日志已不可读取，需核对该 PR 的失败原因"}
    if not context:
        return {}
    issue, pr = task["number"], task["open_pr"]
    head = context["head_sha"]
    check, run = context["current_check"], context["current_run"]
    refs = [p for p in run.get("pull_requests", []) if p.get("number") == pr["number"]]
    if len(refs) != 1:
        return {}
    current_base = refs[0].get("base", {}).get("sha") == main_sha
    covered = context["covered_failure_keys"]
    common = {"covered_failure_keys": covered, "head_sha": head, "base_sha": main_sha,
              "issue": issue, "pr": pr["number"], "run_id": run["id"], "attempt": run["run_attempt"],
              "blocker_job_id": check["id"]}
    reservations = [e for e in history if e.get("event") == RESERVATION and e.get("issue") == issue
                    and e.get("pr") == pr["number"] and e.get("head_sha") == head and e.get("base_sha") == main_sha]
    refreshed = reservations and reservations[-1].get("action") == "refresh_ready"
    if pr.get("isDraft") and refreshed:
        return {**common, "state": "retry", "action": "resume_ready", "evidence_key": reservations[-1]["key"]}
    awaiting_ready = refreshed and not _ready_title(run, pr["number"])
    if check.get("status") != "completed":
        return {**common, "state": "pending", "evidence_key": f"project-check:{check['id']}"}
    if (check.get("conclusion") == "success" and current_base and not awaiting_ready
            and check["id"] > context["original_check_id"]):
        return {**common, "state": "recovered", "evidence_key": f"project-check:{check['id']}"}
    if check.get("conclusion") != "success" and not context["current_read_failure"] and not awaiting_ready:
        return {}
    try:
        probe = _successful_probe(client, issue, main_sha, check["completed_at"])
    except RequestFailure as exc:
        if exc.status not in {404, 410}:
            raise
        probe = {}
    if not probe:
        if awaiting_ready:
            return {**common, "state": "pending", "evidence_key": reservations[-1]["key"]}
        return {**common, "state": "blocked", "evidence_key": f"project-check:{check['id']}"}
    key = f"project-gate-retry:{issue}:{head}:{probe['id']}:{probe['run_attempt']}"
    prior = next((e for e in reservations if e.get("key") == key), None)
    if prior:
        result = {**common, "state": "pending", "evidence_key": key}
        age = (datetime.now(timezone.utc) - timestamp(prior["at"])).total_seconds()
        if check["id"] == prior.get("job_id") and age >= client.policy.get("ci_wait_seconds", 900):
            result["reason"] = (f"已预留重查，但 GitHub 仍只有原检查。请核对 PR #{pr['number']}，"
                                f"确认请求未生效后，从 main 对 #{issue} 再做一次只读 postflight")
        return result
    return {**common, "state": "retry", "action": "rerun_job" if current_base and not awaiting_ready else "refresh_ready",
            "evidence_key": key, "probe_id": probe["id"], "probe_attempt": probe["run_attempt"]}


def retry_project_gate(client, task: dict, recovery: dict) -> None:
    """调用方已持有交付租约并通过当前版本门禁。未知写结果留待核对。"""
    require(recovery.get("state") == "retry", "总盘门禁缺少可重试证据")
    if recovery["action"] == "resume_ready":
        return
    number, pr_number = task["number"], task["open_pr"]["number"]
    pr = client.api(f"repos/{client.repo}/pulls/{pr_number}")
    require(pr["state"] == "open" and pr.get("merged") is False
            and pr["head"]["repo"]["full_name"] == client.repo and pr["base"]["ref"] == "main"
            and pr["head"]["ref"].startswith(client.policy["branch_prefix"])
            and pr["head"]["sha"] == recovery["head_sha"] and pr["base"]["sha"] == recovery["base_sha"]
            and recovery["issue"] == number and recovery["pr"] == pr_number, "重试前 PR 身份或版本已经变化")
    action = recovery["action"]
    require(action in {"rerun_job", "refresh_ready"}, "总盘门禁恢复动作无效")
    history = client.events(number)
    # 防止从旧快照重启写入，也重新核验管理员手动校验之后出现的其他失败。
    fresh = project_gate_recovery(client, {**task, "open_pr": {**task["open_pr"], "isDraft": pr["draft"]}},
                                  history, recovery["base_sha"])
    require(fresh == recovery, "检查结果或重试记录已经变化，等待重新核对")
    client.append({"event": RESERVATION, "key": recovery["evidence_key"], "issue": number, "pr": pr_number,
                   "head_sha": recovery["head_sha"], "base_sha": recovery["base_sha"], "action": action,
                   "job_id": recovery["blocker_job_id"], "run_id_checked": recovery["run_id"],
                   "covered_failure_keys": recovery["covered_failure_keys"], "contract_digest": task["contract_digest"],
                   "attempt": recovery["attempt"], "probe_id": recovery["probe_id"],
                   "probe_attempt": recovery["probe_attempt"], "at": datetime.now(timezone.utc).isoformat()}, number)
    if action == "rerun_job":
        client.gh("api", "--method", "POST", f"repos/{client.repo}/actions/jobs/{recovery['blocker_job_id']}/rerun")
    elif not pr["draft"]:
        # 旧运行重跑仍使用旧 base。利用现有的 ready_for_review 入口取得新基线的真实检查。
        mutation = "mutation($pr:ID!){convertPullRequestToDraft(input:{pullRequestId:$pr}){pullRequest{id isDraft}}}"
        data = client.api("graphql", payload={"query": mutation, "variables": {"pr": pr["node_id"]}}, read_only=False)
        changed = ((data.get("data") or {}).get("convertPullRequestToDraft") or {}).get("pullRequest") or {}
        require(changed.get("id") == pr["node_id"] and changed.get("isDraft") is True, "转换结果未知，保留重试预留")
