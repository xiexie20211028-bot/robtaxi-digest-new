#!/usr/bin/env python3
"""自动交付最后一步：从最新可信主分支重查门禁、预留每日配额并锁定提交合并。"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from app.development_cycle import active_claim, assert_trusted_checkout, initialize_run, load_policy, require_owner, set_status
from app.development_policy import DevelopmentError, digest, periods, require, reserve, timestamp, validate_contract
from app.development_runtime import GitHub, repository_lock, run
from app.development_recovery import RequestFailure, latest_checks, latest_required_checks
from app.development_product import current_fault_events, fault_target_matches
from app.development_budget import budgeted, impact_from_diff, require_independent, superseded_deliveries
from scripts.validate_development_delivery import github_gate
from scripts.validate_project_task import primary_task_reference_from_pr_body


def _append_once(client: GitHub, event: dict, events: list[dict], issue: int | None = None) -> None:
    if not any(row.get("event") == event["event"] and row.get("key") == event["key"] for row in events):
        client.append(event, issue)


def record_delivery(client: GitHub, policy: dict, merged: dict, issue: int, production: dict,
                    contract_digest: str, key: str, control_events: list[dict], issue_events: list[dict]) -> dict:
    receipt = {"event": "delivery", "issue": issue, "pr": merged["number"], "key": key,
               "day": periods(timestamp(merged["merged_at"]))[0], "head_sha": merged["head"]["sha"],
               "merge_sha": merged["merge_commit_sha"], "at": merged["merged_at"],
               "production": production, "contract_digest": contract_digest}
    if budgeted(policy):
        reservation = next((e for e in control_events if e.get("key") == key and e.get("event") == "reserve"), {})
        receipt["impact_keys"] = reservation.get("impact_keys")
        require(production["kind"] != "none" or receipt["impact_keys"] == [], "旧交付缺少可免生产观察的实际范围证据，先迁移对账")
        if "supersedes_tokens" in reservation:
            receipt["supersedes_tokens"] = reservation["supersedes_tokens"]
        else:
            # 旧预留缺少精确身份；保留当时已经记在另一侧的回执，不推断新的替代关系。
            existing = next((e for e in [*issue_events, *control_events]
                             if e.get("event") == "delivery" and e.get("key") == key), {})
            receipt["supersedes"] = existing.get("supersedes", [])
    for existing in [*issue_events, *control_events]:
        if existing.get("event") == "delivery" and existing.get("key") == key:
            saved = {k: v for k, v in existing.items() if not k.startswith("_")}
            require({**receipt, "day": saved.get("day")} == saved, "合并登记与现有回执不一致，停止补账")
            receipt = saved
    _append_once(client, receipt, issue_events, issue)
    _append_once(client, receipt, control_events)
    if production["kind"] == "none":
        verified = {"event": "production_verified", "issue": issue,
                    "lane": getattr(client, "lane", "legacy"), "run_id": getattr(client, "run_id", None),
                    "key": f"production:{merged['merge_commit_sha']}", "merge_sha": merged["merge_commit_sha"],
                    "result": "no_observation_required", "at": merged["merged_at"],
                    "contract_digest": contract_digest}
        verified = next(({k: v for k, v in e.items() if not k.startswith("_")} for e in issue_events
                         if e.get("event") == "production_verified" and e.get("issue") == issue
                         and e.get("key") == verified["key"] and e.get("contract_digest") == contract_digest), verified)
        _append_once(client, verified, issue_events, issue)
        _append_once(client, verified, control_events)
        # 免生产观察仅验证本次交付。混合登记统一由正常验收入口逐份核验。
        from app.development_production import mixed_delivery_state
        _, remaining, problem = mixed_delivery_state(issue, [*issue_events, receipt],
                                                      [*control_events, receipt], verified)
        if problem or remaining:
            set_status(client, issue, "观察中")
            return receipt
        client.gh("issue", "close", str(issue), "--repo", policy["repository"], "--reason", "completed")
        set_status(client, issue, "已完成")
    else:
        set_status(client, issue, "观察中")
    return receipt


def recover_merged(client: GitHub, policy: dict, pr: dict, current_main: str) -> dict:
    require(pr["head"]["ref"].startswith(policy["branch_prefix"]), "不是 Codex 自动研发分支")
    require(pr.get("base", {}).get("ref") == "main", "恢复交付只接受主分支 PR")
    require(pr.get("head", {}).get("repo", {}).get("full_name") == policy["repository"],
            "恢复交付不接受 fork")
    issue, _ = primary_task_reference_from_pr_body(pr.get("body", ""))
    require(policy["mode"] != "pilot" or issue == policy["pilot_issue"], "不在唯一试点范围")
    control_events = client.events()
    claim_event = active_claim(control_events, issue, datetime.now(timezone.utc))
    require(bool(claim_event), "恢复交付需要当前有效租约")
    require_owner(client, claim_event)
    task = {}
    if getattr(client, "lane", "legacy") in {"product", "fault"}:
        task = client.task(issue)
        require(task.get("lane") == client.lane, "禁止跨流程恢复交付")
        require(not task.get("blockers") and not {policy["labels"]["human"], policy["labels"]["paused"]}.intersection(
                task.get("labels", [])), "恢复期间任务已暂停、待决策或有新依赖")
        require(not task.get("reopened_at") or timestamp(pr["merged_at"]) >= timestamp(task["reopened_at"]),
                "复发前的旧交付不能用作本轮修复")
    pending = next((event for event in reversed(control_events)
                    if event.get("event") == "reserve" and event.get("kind") == "merge"
                    and event.get("pr") == pr["number"] and event.get("head_sha") == pr["head"]["sha"]
                    and (not task or event.get("issue") == issue and event.get("contract_digest") == claim_event.get("contract_digest"))), None)
    require(bool(pending), "没有可信合并预留，不能把手工合并登记为自动交付")
    from app.development_transfer import check_recovery
    check_recovery(pr, pending, control_events)
    transfers = [e for e in control_events if e.get("event") == "cloud_handoff"
                 and e.get("reservation") == pending["key"]]
    if transfers:
        commit = client.api(f"repos/{client.repo}/commits/{pr['merge_commit_sha']}")
        require(commit["sha"] == pr["merge_commit_sha"] and
                [p["sha"] for p in commit["parents"]] == [pending["base_sha"]]
                and any("Digest-Handoff: " + e["key"] in commit["commit"]["message"].splitlines()
                        and e.get("head_sha") == pr["head"]["sha"]
                        and timestamp(e["at"]) <= timestamp(pr["merged_at"]) <= timestamp(e["until"])
                        for e in transfers), "实际合并版本未绑定原交接或主分支已变化")
    if task:
        expected = {"issue": issue, "pr": pr["number"], "head_sha": pr["head"]["sha"],
                    "key": pending["key"], "merge_sha": pr["merge_commit_sha"],
                    "contract_digest": pending["contract_digest"]}
        require(claim_event.get("action") == "delivery" and claim_event.get("recover_delivery") == expected,
                "恢复领取和实际合并身份不符")
    issue_events = current_fault_events(task, client.events(issue))
    contracts = [event for event in issue_events if event.get("event") == "contract"
                 and event.get("producer") in {"codex-exec", "codex-scheduled"}
                 and (not pending.get("contract_digest") or digest(event["contract"]) == pending["contract_digest"])]
    require(bool(contracts), "已合并任务缺少执行说明")
    contract = contracts[-1]["contract"]
    validate_contract(contract, issue)
    require(fault_target_matches(task, contract["production"]), "故障单恢复交付时必须按原始告警目标验收")
    comparison = client.api(f"repos/{policy['repository']}/compare/{pr['merge_commit_sha']}...{current_main}")
    require(comparison.get("status") in {"ahead", "identical"}, "已合并版本不在当前主分支历史中")
    return record_delivery(client, policy, pr, issue, contract["production"], digest(contract),
                           pending["key"], control_events, issue_events)


def delivery_lease(client: GitHub, events: list[dict], issue: int) -> dict:
    lease = active_claim(events, issue, datetime.now(timezone.utc))
    require(bool(lease), "没有当前有效的任务租约")
    require_owner(client, lease)
    if budgeted(getattr(client, "policy", {})):
        require(client.budget.remaining() > 120, "剩余预算只允许收尾，停止合并")
    require(not any(e.get("event") == "release_freeze" and not e.get("resolved") for e in events), "生产严重异常尚未解除，发布冻结")
    return lease


def prepare_repair(client: GitHub, policy: dict, number: int) -> dict:
    """仅退回已领取的原 PR。对账后再续写原分支，不能在复核前推送 Ready 提交。"""
    require(policy.get("split_dispatch") and policy["mode"] == "active"
            and client.lane in {"fault", "product"}, "退修仅限已启用的分流定时任务")
    base = assert_trusted_checkout(client)
    endpoint = f"repos/{policy['repository']}/pulls/{number}"
    pr = client.api(endpoint)
    issue, _ = primary_task_reference_from_pr_body(pr["body"])
    lease = delivery_lease(client, client.events(), issue)
    require(lease.get("action") == "execute" and lease.get("repair_pr") == number
            and lease.get("repair_base_sha") == base and lease.get("repair_branch", "").startswith(policy["branch_prefix"])
            and lease.get("repair_head_sha"), "不是本次领取的原 PR 或代码基线已经变化")

    pr_base = pr["base"]["sha"]

    def check_identity(current):
        require(current["number"] == number and current["node_id"] == pr["node_id"]
                and current["state"] == "open" and current.get("merged") is False
                and current["head"]["repo"]["full_name"] == policy["repository"]
                and current["head"]["ref"] == lease["repair_branch"] and current["head"]["sha"] == lease["repair_head_sha"]
                and current["base"]["ref"] == "main" and current["base"]["sha"] == pr_base
                and primary_task_reference_from_pr_body(current["body"])[0] == issue,
                "原 PR、主任务、分支或提交已经变化，停止退修")

    check_identity(pr)
    if pr_base != base:
        # 只为本次同步退回原草稿。旧版本必须是这两份代码的共同基线，交付仍只认最新 main。
        head = lease["repair_head_sha"]
        require(lease.get("refresh_required") is True and re.fullmatch(r"[0-9a-f]{40}", pr_base or "")
                and re.fullmatch(r"[0-9a-f]{40}", head), "未认领版本同步或版本无效，停止退修")
        comparison = client.api(f"repos/{policy['repository']}/compare/{head}...{base}")
        require(comparison.get("status") == "diverged" and comparison.get("ahead_by", 0) > 0
                and comparison.get("behind_by", 0) > 0 and comparison.get("base_commit", {}).get("sha") == head
                and comparison.get("merge_base_commit", {}).get("sha") == pr_base,
                "原 PR 基准不是当前提交与主分支的共同基线，停止退修")
    task = client.task(issue)
    require(task["number"] == issue and task.get("lane") == client.lane and task["state"] == "OPEN"
            and task["status"] == "开发中" and task.get("assignees") and not task.get("blockers")
            and not set(task["labels"]).intersection({policy["labels"]["paused"], policy["labels"]["human"],
                                                      "robtaxi-health", "health-alert"}), "任务已暂停或本次不可退修")
    plans = [e["contract"] for e in current_fault_events(task, client.events(issue)) if e.get("event") == "contract"
             and e.get("producer") in {"codex-exec", "codex-scheduled"}]
    require(plans and digest(plans[-1]) == lease.get("contract_digest") and not plans[-1]["reserved_decisions"],
            "退修合同已变化或有人工保留事项")
    validate_contract(plans[-1], issue)
    require(delivery_lease(client, client.events(), issue)["key"] == lease["key"], "退修租约已变化")
    current = client.api(endpoint)
    check_identity(current)
    require(assert_trusted_checkout(client) == base, "退修期间主分支已变化")
    if not current["draft"]:
        mutation = "mutation($pr:ID!){convertPullRequestToDraft(input:{pullRequestId:$pr}){pullRequest{id isDraft}}}"
        try:
            client.api("graphql", payload={"query": mutation, "variables": {"pr": pr["node_id"]}}, read_only=False)
        except RequestFailure:
            # 请求超时可能已经写入，只读回查，不在同轮重发。
            pass
        current = client.api(endpoint)
        check_identity(current)
        require(assert_trusted_checkout(client) == base, "退修期间主分支已变化")
    require(current["draft"] is True, "尚未确认原 PR 转为草稿，禁止推送退修提交")
    return {"action": "prepare-repair", "issue": issue, "pr": number, "draft": True, "claim_key": lease["key"],
            "head_sha": lease["repair_head_sha"], "base_sha": base, "branch": lease["repair_branch"]}


def waiting_for_ci(client, issue: int, pr: dict, lease: dict) -> dict:
    head = pr["head"]["sha"]
    receipt = {"event": "checkpoint", "stage": "waiting_ci", "issue": issue, "pr": pr["number"],
               "key": f"waiting-ci:{lease['key']}:{head}", "head_sha": head, "claim_key": lease["key"],
               "at": datetime.now(timezone.utc).isoformat(), "summary": "必要检查尚未完成；下次从同一 PR 继续"}
    _append_once(client, receipt, client.events(issue), issue)
    return receipt


def check_delivery_base(client: GitHub, pr: dict, issue: int, lease: dict, base: str | None, observed: str | None) -> None:
    if not base or observed == base:
        return
    head = pr["head"]["sha"]
    event = {"event": "run_failed", "stage": "blocked", "issue": issue,
             "key": f"ci-failed:{lease['key']}:{head}", "head_sha": head,
             "claim_key": lease["key"], "pr": pr["number"], "base_sha": base,
             "observed_base_sha": observed, "refresh_required": True,
             "failed_checks": [], "reason": "ci_failed", "changed": False,
             "at": datetime.now(timezone.utc).isoformat(),
             "summary": "主分支已变化，保留原 PR 并同步代码、重新测试和独立复核"}
    _append_once(client, event, client.events(issue), issue)
    require(False, event["summary"])


def wait_for_ci(client: GitHub, policy: dict, pr: dict, issue: int, lease: dict, *, ready_at: str | None = None,
                previous_gate_id: int = 0, base_sha: str | None = None, only_ready_gate: bool = False) -> bool:
    deadline = min(time.monotonic() + policy.get("ci_wait_seconds", 900),
                   time.monotonic() + max(0, (datetime.fromisoformat(lease["lease_until"]) - datetime.now(timezone.utc)).total_seconds()
                                          - (120 if budgeted(policy) else 0)))
    while True:
        if getattr(client, "budget", None):
            client.budget.check()
        current = client.api(f"repos/{policy['repository']}/pulls/{pr['number']}")
        require(current["head"]["sha"] == pr["head"]["sha"], "等待CI期间PR提交变化，旧复核失效")
        check_delivery_base(client, current, issue, lease, base_sha, current["base"].get("sha", base_sha))
        checks = client.api(f"repos/{policy['repository']}/commits/{pr['head']['sha']}/check-runs?per_page=100")
        require(checks.get("total_count", 0) <= 100, "检查列表不完整")
        rows = [c for c in checks.get("check_runs", []) if c.get("head_sha") == pr["head"]["sha"]]
        if previous_gate_id:
            rows = [c for c in rows if c.get("name") != "project-task-gate" or int(c["id"]) > previous_gate_id]
        if ready_at:
            rows = [c for c in rows if c.get("name") != "project-task-gate" or not c.get("started_at")
                    or timestamp(c["started_at"]) >= timestamp(ready_at)]
        if only_ready_gate or (base_sha and getattr(client, "lane", None) in {"fault", "product"}):
            from app.development_project_gate import is_ready_gate_check
            rows = [c for c in rows if c.get("name") != "project-task-gate"
                    or is_ready_gate_check(client, c, pr["number"], pr["head"]["sha"], base_sha)]
        status = latest_checks(rows, policy["required_checks"])
        if status == "failed":
            latest = latest_required_checks(rows, policy["required_checks"])
            failed = [{k: row.get(k) for k in ("name", "id", "details_url")} for row in latest.values()
                      if row.get("status") == "completed" and row.get("conclusion") != "success"]
            event = {"event": "run_failed", "stage": "blocked", "issue": issue,
                     "key": f"ci-failed:{lease['key']}:{pr['head']['sha']}", "head_sha": pr["head"]["sha"],
                     "claim_key": lease["key"], "pr": pr["number"], "base_sha": base_sha,
                     "failed_checks": failed, "reason": "ci_failed", "changed": False, "at": datetime.now(timezone.utc).isoformat(),
                     "summary": "当前提交必要检查失败，转入修复，不重复等待交付"}
            _append_once(client, event, client.events(issue), issue)
        require(status != "failed", "必要检查最新运行失败；保留PR并进入修复，不用旧成功覆盖")
        if status == "success":
            return True
        remaining = deadline - time.monotonic()
        if remaining <= policy.get("ci_poll_seconds", 30):
            waiting_for_ci(client, issue, pr, lease)
            return False
        time.sleep(min(30, policy.get("ci_poll_seconds", 30), remaining))


def merge_attempt_key(client, events, number, head, base, result):
    """只允许在后续正式运行重核门禁后接续一次，不能盲重发未确认的合并。"""
    key = f"merge-attempt:{number}:{head}"
    attempts = [e for e in events if e.get("event") == "merge_attempt" and e.get("pr") == number
                and e.get("head_sha") == head]
    if not attempts:
        return key
    previous = attempts[0]
    require(len(attempts) == 1 and previous.get("key") == key and previous.get("run_id")
            and previous["run_id"] != getattr(client, "run_id", None)
            and getattr(client, "lane", None) in {"fault", "product"}
            and previous.get("lane") == client.lane and previous.get("base_sha") == base
            and previous.get("issue") == result["issue"]
            and previous.get("contract_digest") == result["contract_digest"]
            and any(e.get("run_id") == previous["run_id"] and e.get("event") in {"run_finished", "run_expired"}
                    for e in events), "已有合并尝试且缺少接续依据，禁止重复合并")
    live = client.api(f"repos/{client.repo}/pulls/{number}")
    require(live.get("state") == "open" and live.get("merged") is False and live.get("draft") is False
            and live.get("mergeable") is True and live.get("mergeable_state") == "clean"
            and "auto_merge" in live and live["auto_merge"] is None
            and live["head"]["sha"] == head and live["base"]["sha"] == base
            and primary_task_reference_from_pr_body(live["body"])[0] == result["issue"],
            "合并结果或当前版本未确认，禁止重复合并")
    return key + ":resume"


def merge(client: GitHub, policy: dict, number: int) -> dict:
    require(policy["mode"] in {"pilot", "active"}, "模拟阶段禁止自动合并")
    base = assert_trusted_checkout(client)
    pr = client.api(f"repos/{policy['repository']}/pulls/{number}")
    if pr.get("merged") is True:
        return recover_merged(client, policy, pr, base)
    require(pr["state"] == "open" and not pr.get("merged"), "PR 已关闭或已经合并")
    require(pr["head"]["ref"].startswith(policy["branch_prefix"]), "不是 Codex 自动研发分支")
    head = pr["head"]["sha"]
    run(["git", "fetch", "--no-tags", "origin", head], cwd=ROOT)
    result = github_gate(client, policy, pr, base, head)
    require(policy["mode"] != "pilot" or result["issue"] == policy["pilot_issue"], "不在唯一试点范围")
    events = client.events()
    claim_event = delivery_lease(client, events, result["issue"])
    ready_at = None
    recovery = {}
    history = client.events(result["issue"])
    ci_failures = [e for e in history if e.get("event") == "run_failed" and e.get("reason") == "ci_failed"
                   and e.get("head_sha") == head]
    task = {"number": result["issue"], "contract_digest": result["contract_digest"],
            "open_pr": {"number": number, "headRefOid": head, "headRefName": pr["head"]["ref"], "isDraft": pr["draft"]}}
    failure_keys = set(claim_event.get("project_gate_failure_keys", []))
    failure_keys.update(e.get("key") for e in ci_failures)
    if budgeted(policy) and failure_keys:
        from app.development_project_gate import project_gate_recovery, retry_project_gate
        recovery = project_gate_recovery(client, task, history, base)
        require(recovery.get("state") in {"retry", "pending", "recovered"}
                and failure_keys.issubset(recovery.get("covered_failure_keys", [])),
                "当前提交的历史 CI 失败缺少对应恢复证据，保留原 PR")
        if recovery["state"] == "pending":
            return waiting_for_ci(client, result["issue"], pr, claim_event)
        if recovery["state"] == "retry":
            require(claim_event.get("action") in {"review", "delivery"}, "本次认领不允许恢复 PR 交付")
            retry_project_gate(client, task, recovery)
            pr = client.api(f"repos/{policy['repository']}/pulls/{number}")
            require(pr["state"] == "open" and pr["head"]["sha"] == head and client.main_sha() == base,
                    "恢复操作期间 PR 或主分支变化，等待重新复核")
    from app.development_transfer import active, review_key, submit
    cloud = policy.get("cloud_merge") is True
    require(not active(events, result["issue"], datetime.now(timezone.utc)) or cloud, "云端已占用交付")
    if cloud:
        require(client.lane in {"fault", "product"} and client.run_started.get("trigger") == "schedule",
                "只有正式的分班调度可交接")
        require(run(["git", "merge-base", base, head], cwd=ROOT).strip() == base, "主分支已前进，先同步并重测")
        review_key(history, events, result)
        require(claim_event["action"] in {"review", "delivery"}, "缺少审核或交付认领")
    if pr["draft"]:
        # 只有范围、独立复核、定向测试证据与当前有效租约均通过才能Ready。
        require(any(e.get("event") == "checkpoint" and e.get("stage") == "tests_passed" and e.get("head_sha") == head
                    for e in history), "草稿缺少绑定当前提交的测试证据")
        ready_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        try:
            client.gh("pr", "ready", str(number), "--repo", policy["repository"])
        except RequestFailure:
            require(client.api(f"repos/{policy['repository']}/pulls/{number}").get("draft") is False,
                    "Ready结果不确定；先对账，不重复写入")
    if not cloud and not wait_for_ci(client, policy, pr, result["issue"], claim_event, ready_at=ready_at,
                       previous_gate_id=recovery["blocker_job_id"] if recovery.get("state") == "retry" else 0,
                       base_sha=base, only_ready_gate=recovery.get("action") in {"refresh_ready", "resume_ready"}):
        return {"event": "checkpoint", "stage": "waiting_ci", "issue": result["issue"], "pr": number}
    # 等待后重新核对正式授权和复核，不能用等待前的快照合并。
    pr = client.api(f"repos/{policy['repository']}/pulls/{number}")
    require(pr["head"]["sha"] == head and not pr["draft"], "PR已变化或恢复草稿")
    check_delivery_base(client, pr, result["issue"], claim_event, base, client.main_sha())
    result = github_gate(client, policy, pr, base, head)
    if recovery:
        task["open_pr"]["isDraft"] = pr["draft"]
        verified = project_gate_recovery(client, task, client.events(result["issue"]), base)
        if verified.get("state") == "pending":
            return waiting_for_ci(client, result["issue"], pr, claim_event)
        require(verified.get("state") == "recovered"
                and failure_keys.issubset(verified.get("covered_failure_keys", [])),
                "尚无当前版本的可信 PR 门禁成功回执，保留原 PR")
    events = client.events()
    delivery_lease(client, events, result["issue"])
    now = datetime.now(timezone.utc)
    # 不使用 --admin / --auto。严格分支保护仍需由启用验收确认，不能绕过未解决讨论/最新基线要求。
    readiness = json.loads(client.gh_read("pr", "view", str(number), "--repo", policy["repository"], "--json", "mergeStateStatus,headRefOid"))
    check_delivery_base(client, pr, result["issue"], claim_event, base, client.main_sha())
    require(readiness["headRefOid"] == head and (cloud or readiness["mergeStateStatus"] == "CLEAN"), "PR变化或合并门禁尚未满足")
    day, _ = periods(now)
    impact = None
    if budgeted(policy):
        before = after = None
        if "sources.json" in result["paths"]:
            before = json.loads(run(["git", "show", f"{base}:sources.json"], cwd=ROOT))
            after = json.loads(run(["git", "show", f"{result['merge_tree']}:sources.json"], cwd=ROOT))
        impact = impact_from_diff(result["paths"], before=before, after=after,
                                  split_outputs=getattr(client, "lane", None) in {"fault", "product"})
        require(result["production"]["kind"] != "none" or not impact, "业务改动不能以免生产观察合同关闭")
        require_independent(impact, events, result["issue"])
        supersedes = superseded_deliveries(events, result["issue"], result["production"])
    key = f"merge:{day}:{number}:{head}"
    attempt_key = None if cloud else merge_attempt_key(client, events, number, head, base, result)
    pending = next((event for event in events if event.get("event") == "reserve" and event.get("key") == key), None)
    if pending is None:
        client.append({**reserve(events, policy, now, "merge", key), "issue": result["issue"], "pr": number,
                       "head_sha": head, "base_sha": base, "contract_digest": result["contract_digest"],
                       **({"impact_keys": impact, "supersedes_tokens": supersedes} if budgeted(policy) else {})})
    else:
        require(pending.get("head_sha") == head and pending.get("base_sha") == base,
                "已有合并预留与当前提交不一致")
        if budgeted(policy):
            require(pending.get("supersedes_tokens", []) == supersedes, "预留的续修目标已变化，停止合并")
            require(pending.get("impact_keys") == impact, "已有预留与实际交付影响不一致，停止合并")
    if cloud:
        delivery_lease(client, client.events(), result["issue"])
        accepted = submit(client, claim_event, pr, result, key)
        # 云端已确认接收。交付占用持续到最初截止时间，本地可以处理其他独立任务。
        from app.development_cycle import release_task
        waiting = waiting_for_ci(client, result["issue"], pr, claim_event)
        released = release_task(client, policy, {"tasks": [task]}, result["issue"], "waiting_ci")
        return {**waiting, "cloud": accepted, "released": released["key"]}
    client.append({"event": "merge_attempt", "key": attempt_key, "pr": number,
                   "issue": result["issue"], "base_sha": base, "contract_digest": result["contract_digest"],
                   "run_id": getattr(client, "run_id", None), "lane": getattr(client, "lane", "legacy"),
                   "head_sha": head, "at": now.isoformat()})
    delivery_lease(client, client.events(), result["issue"])
    try:
        client.gh("pr", "merge", str(number), "--repo", policy["repository"], "--squash", "--match-head-commit", head)
    except RequestFailure:
        require(client.api(f"repos/{policy['repository']}/pulls/{number}").get("merged") is True,
                "合并结果不确定；保留尝试记录，不重复合并")
    merged = client.api(f"repos/{policy['repository']}/pulls/{number}")
    require(merged.get("merged") is True and merged["head"]["sha"] == head, "合并结果不确定；下一轮查询 PR，不重试合并")
    return record_delivery(client, policy, merged, result["issue"], result["production"],
                           result["contract_digest"], key, client.events(), client.events(result["issue"]))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pr", required=True, type=int)
    parser.add_argument("--prepare-repair", action="store_true", help="只将本次 execute 认领的原 PR 转为草稿，供后续退修")
    parser.add_argument("--run-id", default=os.environ.get("CODEX_THREAD_ID", ""))
    args = parser.parse_args()
    try:
        policy = load_policy()
        with repository_lock(policy["repository"]):
            client = GitHub(policy)
            initialize_run(client, policy, args.run_id)
            action = prepare_repair if args.prepare_repair else merge
            print(json.dumps(action(client, policy, args.pr), ensure_ascii=False))
        return 0
    except (DevelopmentError, OSError, ValueError, KeyError) as exc:
        print(f"[development-delivery] STOP: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
