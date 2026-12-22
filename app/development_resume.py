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
    # 草稿已建但上传流程没有完成。新班次用新认领重测并复用原申请，不借旧认领补写。
    tested = tests[-1] if tests else {}
    incomplete = (pr.get("isDraft") and tested.get("base_sha") == main and tested.get("claim_key")
                  and tested.get("run_id") != client.run_id
                  and not any(e.get("event") == "checkpoint" and e.get("stage") == "pr_created"
                              and e.get("claim_key") == tested["claim_key"] and e.get("head_sha") == head
                              and e.get("contract_digest") == task["contract_digest"] for e in history))
    if not tests or incomplete:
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


def defer_conflicts(task, reserved, *, client=None, revising=False):
    """实际撞文件时故障优先。只在预留范围内相交则允许收窄方案。"""
    paths = (task.get("contract") or {}).get("allowed_paths", [])
    conflicts = {path: n for n, files in reserved.items() for path in files if matches(path, paths)}
    if not conflicts:
        return
    if client is None:
        task["blocked_reason"] = f"同一文件优先修复故障 #{next(iter(conflicts.values()))}，保留需求进度"
        return
    if task.get("open_pr"):
        pr = task["open_pr"]
        rows = client.paginate(f"repos/{client.repo}/pulls/{pr['number']}/files?per_page=100")
        actual = {row[k] for row in rows for k in ("filename", "previous_filename") if row.get(k)}
        overlap = actual.intersection(path for files in reserved.values() for path in files)
        if overlap or not actual or len(rows) >= 3000:
            task["blocked_reason"] = "有实际文件冲突或变更清单不完整，故障优先"
            return
        if not revising and not any(task.get(k) for k in ("changes_requested", "ci_failed", "refresh_required",
                                                          "retest_required", "stale")):
            return  # 只复核或交付已经证实互不相交的差异。
    task["reserved_conflicts"] = conflicts
