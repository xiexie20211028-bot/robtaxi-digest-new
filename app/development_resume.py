"""从同一工程单的正式历史判断能否继续。这里只恢复工作资格，不放行交付。"""
from .development_policy import matches


def recovery_state(client, task, history, main, failures):
    pr = task.get("open_pr") or {}
    head = pr.get("headRefOid")
    releases = [e for e in history if e.get("event") == "task_released"]
    last = releases[-1] if releases else {}
    if last.get("run_id") == client.run_id and last.get("stage") in {"blocked", "waiting_ci", "changes_requested"}:
        task["blocked_reason"] = "本轮已交回，下一轮沿原任务接续"
    evidence = next((e for e in reversed(history) if e.get("key") == last.get("evidence_key")
                     and e.get("event") == "run_failed"), {})
    retry = (last.get("stage") != "blocked" or evidence.get("changed") is True
             or evidence.get("reason") in {"network", "interrupted", "tests_failed"})
    if not head or not task.get("contract"):
        return retry
    tests = [e for e in history if e.get("stage") == "tests_passed" and e.get("event") == "checkpoint"
             and e.get("issue") == task["number"] and e.get("head_sha") == head and e.get("run_id")
             and e.get("contract_digest") == task["contract_digest"]]
    if not tests:
        task["retest_required"] = True
        task["review_needed"] = False
        retry = True
    # 仅当前提交存在的旧审核、旧测试或 CI 失败能触发同步。更新后仍需全套测试、复核和 CI。
    related = [e for e in history if e.get("head_sha") == head
               and e.get("event") in {"review", "checkpoint"} and e.get("base_sha")]
    refresh = any(e.get("refresh_required") and e.get("pr") == pr["number"] for e in failures)
    if not refresh and (failures or (related and related[-1]["base_sha"] != main)):
        comparison = client.api(f"repos/{client.repo}/compare/{head}...{main}")
        refresh = comparison.get("status") in {"ahead", "diverged"} and comparison.get("ahead_by", 0) > 0
    if refresh:
        task["refresh_required"] = True
        task["review_needed"] = False
        task["resume_branch"] = pr.get("headRefName")
        retry = True
    if task.get("changes_requested"):
        retry = True
    if any(e.get("stage") == "tests_passed" and e.get("event") == "checkpoint" and e.get("head_sha") == head
           and e.get("contract_digest") == task["contract_digest"] and e.get("at", "") > last.get("at", "")
           for e in history):
        retry = True
    return retry


def reserved_paths(client, queue, by_issue):
    """只保留有实际改动、可继续的故障。暂停或外部观察不占用文件。"""
    result = {}
    for row in queue.get("entries", []):
        number = row.get("issue")
        if not row.get("actionable") or not by_issue.get(number):
            continue
        issue = client.api(f"repos/{client.repo}/issues/{number}")
        labels = {v["name"] for v in issue["labels"]}
        if ("robtaxi-repair" not in labels or labels.intersection({"automation:paused", "automation:human"})
                or issue.get("state") != "open"):
            continue
        for pr in by_issue[number]:
            files = client.paginate(f"repos/{client.repo}/pulls/{pr['number']}/files?per_page=100")
            result[number] = {v[k] for v in files for k in ("filename", "previous_filename") if v.get(k)}
    return result


def defer_conflicts(task, reserved):
    paths = (task.get("contract") or {}).get("allowed_paths", [])
    for number, files in reserved.items():
        if any(matches(path, paths) for path in files):
            task["blocked_reason"] = f"同一文件优先修复故障 #{number}，保留需求进度"
            return
