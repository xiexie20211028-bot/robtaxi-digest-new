"""Codex 定时研发的确定性状态入口；模型负责开发，脚本负责授权与证据。"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from app.development_policy import (DevelopmentError, RISK_LEVELS, check_fresh, digest, effective_risk, heartbeat_transition,
                                    periods, require, reserve, safe_path, select_tasks, task_exclusion_reason, timestamp, validate_contract,
                                    validate_contract_fields, validate_policy, verify_review)
from app.development_runtime import GitHub, repository_lock, run
from app.development_recovery import RecoveryBudget, RequestFailure
from app.development_intake import is_product, needs_intake, intake_key, prepare_product
from app.development_replan import dependency_blocks, recover_plan, revision_metadata
from app.development_resume import recovery_state, reserved_paths
from app.development_lease import isolated_output, require_exclusive_run, run_directory, unfinished_runs, validate_health_receipt, expired_receipts
from app.development_budget import (ONE_OFF_TEST_START, budgeted, one_off_test_seconds, remaining_seconds,
                                    scheduled_start_delay, scheduled_window, window_seconds, verifier_for_task, queue_entry_verified)
from scripts.validate_project_task import primary_task_reference_from_pr_body

ROOT = Path(__file__).resolve().parent.parent
POLICY = ROOT / ".github/robtaxi-autonomy.json"
CHECKPOINT_STAGES = {"planned", "code_changed", "tests_passed", "pr_created", "waiting_ci", "blocked"}


# 这两条既有失败记录已逐项核对，仅代表更新 PR 后等待下一天复核。
# 只迁移对应的精确回执；真实错误和后续阻塞继续按原证据处理。
LEGACY_REVIEW_WAITS = {
    "run_failed:task:01a1f6c5-dd75-7241-ba42-90213677cddb:57:3:blocked:499fde7e49dd6394b57ef1a50280f48a8fae0a13",
    "run_failed:task:01a1f6c5-dd75-7241-ba42-90213677cddb:58:6:blocked:5e13398fc7c69ad7f0d8f159634f577e06854520",
}


# #58 早期只支持 blocked 释放；已核对该次释放正是独立复核退修。
# 只迁移这一对正式回执，不从摘要文字或同日其他阻塞推断原因。
LEGACY_REJECTED_REVIEW = {
    "run_failed:task:01a215b0-f35c-7ec1-940a-56d541fa590d:58:2:blocked:8dc5b534129ab9ea518dddcc60abbabe88eb96dd":
        "review:58:ca798db176bef671ba6539481d2227930d7c93134f19494838cd696d66dd2557:changes_requested",
}


def released_for_review_changes(release: dict, history: list[dict]) -> bool:
    review_key = LEGACY_REJECTED_REVIEW.get(release.get("evidence_key"))
    if not review_key:
        return False
    failure = next((e for e in history if e.get("key") == release["evidence_key"] and e.get("event") == "run_failed"), {})
    review = next((e for e in history if e.get("key") == review_key and e.get("event") == "review"), {})
    return (failure.get("changed") is False and failure.get("claim_key") == release.get("claim_key")
            and review.get("verdict") == "changes_requested" and review.get("producer") == "codex-scheduled"
            and bool(review.get("evidence")) and all(review.get(k) and review[k] == failure.get(k)
            for k in ("head_sha", "run_id", "contract_digest")))


def tested_replacement_for_gate(task: dict, release: dict, history: list[dict]) -> bool:
    """只有旧读盘故障和新代码测试均已写入同一任务，才用新提交接续。"""
    pr = task.get("open_pr") or {}
    key, contract = release.get("evidence_key"), task.get("contract_digest")
    if not key or not contract or not pr:
        return False
    failure = next((e for e in history if e.get("event") == "run_failed" and e.get("key") == key
                    and e.get("issue") == task["number"] and e.get("stage") == "blocked"), {})
    old_head, new_head = failure.get("head_sha"), pr.get("headRefOid")
    if not old_head or not new_head or old_head == new_head:
        return False
    from app.development_project_handoff import reviewed_replacement
    if reviewed_replacement(task, release, failure, history):
        return True
    reservation = next((e for e in reversed(history) if e.get("event") == "project_gate_retry_reserved"
                        and e.get("issue") == task["number"] and e.get("pr") == pr["number"]
                        and e.get("head_sha") == old_head and e.get("contract_digest") == contract
                        and key in e.get("covered_failure_keys", [])), {})
    if not reservation.get("at") or not release.get("at"):
        return False
    after = max(timestamp(reservation["at"]), timestamp(release["at"]))
    claims = {(e["key"], e["run_id"]) for e in history if e.get("event") == "task_claimed"
              and e.get("issue") == task["number"] and e.get("action") == "execute" and e.get("key") and e.get("run_id")
              and e.get("contract_digest") == contract}
    return any(e.get("event") == "checkpoint" and e.get("stage") == "tests_passed" and e.get("issue") == task["number"]
               and e.get("head_sha") == new_head and e.get("contract_digest") == contract
               and (e.get("claim_key"), e.get("run_id")) in claims and e.get("at") and timestamp(e["at"]) > after
               for e in history)


def review_available_after(pr, history):
    """取当前提交最近一次正式开发日期，兼容只有 PR 创建时间的旧记录。"""
    dates = [timestamp(pr["createdAt"])]
    dates.extend(timestamp(e["at"]) for e in history if e.get("event") == "checkpoint"
                 and e.get("stage") in {"tests_passed", "pr_created"} and e.get("at")
                 and e.get("head_sha") == pr["headRefOid"])
    return periods(max(dates))[0]


def load_policy() -> dict:
    policy = json.loads(POLICY.read_text())
    legacy_path = ROOT / ".github/robtaxi-health-autofix.json"
    validate_policy(policy, json.loads(legacy_path.read_text()) if legacy_path.exists() else {})
    return policy


def saved_publication(task, claim, base, policy, *, allow_test_only=False):
    """只复用同一执行认领已测试并上传的原草稿。不能据此放行审核或合并。"""
    pr = task.get("open_pr") or {}
    head = pr.get("headRefOid")
    if (not claim or claim.get("action") != "execute" or claim.get("issue") != task["number"]
            or not claim.get("contract_digest") or claim["contract_digest"] != task.get("contract_digest")
            or not head or not pr.get("isDraft") or not pr.get("number")
            or pr.get("baseRefName") != "main" or pr.get("headRefName") != policy["branch_prefix"] + str(task["number"])
            or task.get("state") != "OPEN" or task.get("blockers") or task.get("stale")
            or set(task.get("labels", [])) & {policy["labels"]["paused"], policy["labels"]["human"]}):
        return {}
    rows = [e for e in task.get("events", []) if e.get("claim_key") == claim["key"]
            and e.get("event") in {"checkpoint","run_failed"}]
    if not rows or rows[-1].get("stage") not in ({"tests_passed","pr_created"} if allow_test_only else {"pr_created"}):
        return {}
    saved = {}
    for e in rows:
        stage = e.get("stage")
        if stage not in {"tests_passed","pr_created"}:
            continue
        if (stage in saved or e.get("event") != "checkpoint" or e.get("head_sha") != head
                or e.get("base_sha") != base or e.get("issue") != task["number"]
                or e.get("contract_digest") != claim["contract_digest"] or e.get("run_id") != claim["run_id"]
                or e.get("key") != f"checkpoint:{claim['key']}:{stage}:{head}"):
            return {}
        saved[stage] = e
    if allow_test_only and list(saved) == ["tests_passed"]:
        return saved
    return saved if list(saved) == ["tests_passed", "pr_created"] else {}


def snapshot(client: GitHub, policy: dict, issue: int | None = None) -> dict:
    from app.development_budget import delivery_preview, pending_deliveries, failure_matches
    events = client.events()
    health_queues = [e for e in events if e.get("event") == "health_queue_updated"]
    health_queue = max(health_queues, key=lambda e: (int(e.get("production_run_id", 0)), int(e.get("attempt", 1)), e.get("at", "")), default={})
    health_tasks = {r["issue"]: r for r in health_queue.get("entries", []) if r.get("issue")}
    if issue is None:
        tasks, pulls = client.tasks(), client.pulls()
        merged_pulls = client.merged_pulls()
    else:
        tasks = [client.task(issue)]
        related = client.issue_pulls(issue)
        require(len(related) < 100, "关联PR列表不完整")
        pulls = [p for p in related if p["state"] == "OPEN" and p.get("baseRefName") == "main"]
        merged_pulls = [p for p in related if p["state"] == "MERGED" and p.get("baseRefName") == "main"]
    lane = getattr(client, "lane", "legacy")
    if lane == "product":
        tasks = [t for t in tasks if is_product(t, policy)]
        health_tasks = {}
    if lane == "fault":
        tasks = [t for t in tasks if t.get("lane") == "fault"]
    main = client.main_sha()
    tasks = [task for task in tasks if task["number"] != policy["control_issue"]]
    # 一次拉取开放任务的正式交接，完整分页；本地缓存丢失不会重新消费调用/合并配额。
    eligible = [task for task in tasks if task["state"] == "OPEN" and task["type"] != "Epic"]
    if policy.get("mode") == "pilot":
        eligible = [t for t in eligible if t["number"] == policy["pilot_issue"]]
    records = {t["number"]: client.events(t["number"]) for t in eligible}
    by_issue, merged_by_issue = {}, {}
    for pr in pulls:
        try:
            primary_issue, _ = primary_task_reference_from_pr_body(pr["body"])
        except Exception:
            continue
        by_issue.setdefault(primary_issue, []).append(pr)
    for pr in merged_pulls:
        try:
            primary_issue, _ = primary_task_reference_from_pr_body(pr["body"])
        except Exception:
            continue
        merged_by_issue.setdefault(primary_issue, []).append(pr)
    pending = pending_deliveries(events) if budgeted(policy) else []
    reserved = reserved_paths(client, health_queue, by_issue) if lane == "product" else {}
    if lane == "product":
        health_queue = {}
    for task in tasks:
        if "body" in task:
            task["body"] = task.get("body") or ""
            section = re.search(r"(?ms)^## 验收标准\s*\n(.*?)(?=^## |\Z)", task["body"])
            task["acceptance_clear"] = bool(section and section[1].strip())
        history = records.get(task["number"], [])
        if lane == "fault" and task.get("reopened_at"):
            # 旧交付的验收不能抵扣复发后的修复。关联记录仍在原 Issue 可查。
            reopened = timestamp(task["reopened_at"])
            merged_by_issue[task["number"]] = [pr for pr in merged_by_issue.get(task["number"], [])
                                                if timestamp(pr["mergedAt"]) >= reopened]
            history = [e for e in history if (e.get("_created_at") or e.get("at"))
                       and timestamp(e.get("_created_at") or e["at"]) >= reopened]
        plans = [e for e in history if e.get("event") == "contract" and
                 e.get("producer") in {"codex-exec", "codex-scheduled"}]
        if plans:
            contract = plans[-1]["contract"]
            validate_contract(contract, task["number"])
            task["contract"] = contract
            task["contract_digest"] = digest(contract)
            task["contract_url"] = plans[-1].get("_comment_url")
            changed = client.changed_since(contract["base_sha"], main)
            try:
                check_fresh(contract, changed)
            except DevelopmentError:
                task["stale"] = True
            task["repair_attempts"] = sum(e.get("event") in {"attempt", "run_failed"}
                                          and e.get("changed") is True
                                          and e.get("passed") is not True
                                          and e.get("contract_digest", digest(contract)) == digest(contract)
                                          for e in history)
            for dependency in contract["dependencies"]:
                if dependency == task["number"]:
                    task["blocked_reason"] = "旧方案依赖自身，需核实"
                    break
                actual = next((t for t in tasks if t["number"] == dependency), None)
                try:
                    dep = actual or client.api(f"repos/{policy['repository']}/issues/{dependency}")
                except RequestFailure as exc:
                    if exc.status != 404:
                        raise
                    dep = {}
                dependency_state = str(dep.get("state", "")).upper()
                if dependency_state not in {"OPEN", "CLOSED"} or "pull_request" in dep:
                    task["blocked_reason"] = f"无法核实前置任务 #{dependency}"
                    break
                if dependency_state == "OPEN" and dependency not in task["blockers"]:
                    if lane == "product":
                        dependency_blocks(task, plans[-1], dependency)
                    else:
                        task["blockers"].append(dependency)
        prs = by_issue.get(task["number"], [])
        if lane != "legacy" and len(prs) > 1:
            task["blocked_reason"] = "同一工程单有多个开放主 PR，等待核对"
            task["events"] = history
            continue
        require(len(prs) <= 1, f"Issue #{task['number']} 有多个开放主 PR，请先对账")
        if prs:
            task["open_pr"] = prs[0]
            if lane != "legacy" and (not plans or prs[0].get("headRefName") != policy["branch_prefix"] + str(task["number"])):
                task["blocked_reason"] = "该 PR 缺少对应的自动化合同或属于人工分支，保留原工作"
                task["events"] = history
                continue
            reviews = [e for e in history if e.get("event") == "review"
                       and e.get("producer") == "codex-scheduled"
                       and e.get("head_sha") == prs[0]["headRefOid"] and e.get("base_sha") == main
                       and e.get("contract_digest") == task.get("contract_digest")]
            contract = task.get("contract") or {}
            planned_high = (bool(contract) and task.get("risk") in RISK_LEVELS
                            and effective_risk(contract["risk"], task["risk"], contract["allowed_paths"], policy,
                                               priority=task.get("priority"), route=task.get("route")) == "High")
            if task.get("risk") not in RISK_LEVELS:
                task["exclusion_reason"] = "总盘风险缺失或无效"
            task["changes_requested"] = bool(reviews) and reviews[-1].get("verdict") == "changes_requested"
            ci_failures = [e for e in history if e.get("event") == "run_failed" and e.get("reason") == "ci_failed"
                           and e.get("head_sha") == prs[0]["headRefOid"]]
            task["ci_failed"] = bool(ci_failures)
            business = contract.get("production", {}).get("kind") == "task" and task["number"] != 69
            task["review_needed"] = bool(contract) and (planned_high or business or policy.get("cloud_merge") is True) and not reviews
        elif merged_by_issue.get(task["number"]):
            # 即使进程在合并成功、落回执之前崩溃，也不重新创建 PR。
            task["awaiting_production"] = sorted(merged_by_issue[task["number"]], key=lambda p: p["mergedAt"])[-1]
            merged_pr = task["awaiting_production"]
            if not plans:
                # 历史交付必须先对账范围；不能伪造旧合同，也不能重新开发整个任务。
                task["delivery_adoption_required"] = True
                task["exclusion_reason"] = "历史PR已合并，待登记已交付范围、剩余工作及原验收"
            deliveries = [event for event in history if event.get("event") == "delivery"
                          and event.get("pr") == merged_pr["number"]
                          and event.get("head_sha") == merged_pr["headRefOid"]]
            verified = [event for event in history if event.get("event") == "production_verified"
                        and event.get("merge_sha") == (merged_pr.get("mergeCommit") or {}).get("oid")]
            if plans and (not deliveries or (task.get("contract", {}).get("production", {}).get("kind") == "none" and not verified)):
                task["delivery_recovery"] = True
            if lane != "legacy" and plans:
                # 主任务、控制单和状态是三次独立写入。合并已确认时只补回执，不能重做原改动。
                reservation = next((e for e in reversed(events) if e.get("event") == "reserve"
                                    and e.get("kind") == "merge" and e.get("issue") == task["number"]
                                    and e.get("pr") == merged_pr["number"] and e.get("head_sha") == merged_pr["headRefOid"]
                                    and e.get("contract_digest") == task["contract_digest"]), None)
                if reservation:
                    def recorded(book):
                        return any(e.get("event") == "delivery" and e.get("key") == reservation["key"]
                                   and e.get("merge_sha") == (merged_pr.get("mergeCommit") or {}).get("oid")
                                   and all(e.get(k) == reservation[k] for k in ("issue", "pr", "head_sha", "contract_digest"))
                                   for e in book)
                    if not recorded(deliveries) or not recorded(events) or task.get("status") in {"开发中", "待验证"}:
                        task["delivery_recovery"] = True
                    if task.get("delivery_recovery"):
                        task["stale"] = False
                        task["recover_delivery"] = {"key": reservation["key"], "issue": task["number"],
                                                    "head_sha": merged_pr["headRefOid"], "pr": merged_pr["number"],
                                                    "merge_sha": merged_pr["mergeCommit"]["oid"],
                                                    "contract_digest": task["contract_digest"]}
                elif task.pop("delivery_recovery", False):
                    task["exclusion_reason"] = "找不到对应的自动合并预留，保留人工交付待核对"
            failures = [e for e in history if e.get("event") == "production_requeue"
                        and e.get("merge_sha") == (merged_pr.get("mergeCommit") or {}).get("oid")
                        and (lane == "legacy" or any(failure_matches(prior, e) for prior in deliveries))]
            if failures:
                task["production_rework"] = failures[-1]["key"]
                task.pop("recover_delivery", None)
                task.pop("awaiting_production", None)
                task.pop("delivery_recovery", None)
                task["stale"] = not plans or plans[-1].get("at", "") <= failures[-1]["at"]
            adoptions = [e for e in history if e.get("event") == "historical_delivery_adopted"
                         and e.get("facts", {}).get("merge_sha") == (merged_pr.get("mergeCommit") or {}).get("oid")]
            migrated_failure = [e for e in history if e.get("event") == "historical_production_requeue"
                                and adoptions and e.get("adoption_key") == adoptions[-1].get("key")
                                and e.get("merge_sha") == adoptions[-1]["facts"]["merge_sha"]]
            if migrated_failure:
                for field in ("awaiting_production", "delivery_recovery", "delivery_adoption_required", "exclusion_reason"):
                    task.pop(field, None)
                task["historical_adoption_key"] = adoptions[-1]["key"]
                task["historical_remaining_scope"] = adoptions[-1]["facts"]["remaining_scope"]
                task["stale"] = not plans or plans[-1].get("at", "") <= migrated_failure[-1]["at"]
        task["events"] = history
        if lane == "product" and task.get("status") in {"待办", "Inbox"} and task.get("target") in {"未来", "下周"}:
            task["blocked_reason"] = "保留原排期，尚未进入当前开发范围"
            continue
        if lane == "product" and issue is None and needs_intake(task, policy):
            task["intake_digest"] = intake_key(task)
            task["blocked_reason"] = "整理需求，补齐开工资料"
            continue
        if budgeted(policy):
            resume = False
            if lane != "legacy":
                resume = recovery_state(client, task, history, main, ci_failures if prs else [])
                recover_plan(task, history, policy, client, reserved)
            health = health_tasks.get(task["number"], {})
            if health and not queue_entry_verified(health_queue, health):
                health = {**health, "actionable": False, "blocked_reason": health.get("blocked_reason") or "该事故缺少逐项正式同步证据"}
            task.update(health_severity=health.get("severity"), health_actionable=health.get("actionable", False),
                        health_evidence_digest=health.get("evidence_digest"), health_source=health.get("source_id"))
            if health and not health.get("actionable"):
                task["blocked_reason"] = health.get("blocked_reason") or "来源异常缺少可代码修复证据"
            if lane == "fault" and not health and not any(task.get(k) for k in (
                    "delivery_recovery", "production_rework", "historical_adoption_key")):
                task["blocked_reason"] = "本期未确认该故障可继续修复，保留既有进度"
            passed_at = max((e.get("at", "") for e in history if e.get("event") == "checkpoint" and e.get("stage") == "tests_passed"), default="")
            task["repair_attempts"] = sum(e.get("event") == "run_failed" and e.get("changed") is True
                                          and e.get("passed") is not True and (not e.get("at") or e["at"] > passed_at) for e in history)
            if lane != "legacy" and task["repair_attempts"] >= policy["max_repair_attempts"]:
                failed = [e for e in history if e.get("event") == "run_failed" and e.get("changed") is True
                          and e.get("passed") is not True and (not e.get("at") or e["at"] > passed_at)]
                latest = failed[-1]
                evidence = health.get("evidence_digest") if lane == "fault" else digest((task.get("body") or "").strip())
                # 兼容旧版对未清理首尾空白的正文存下的摘要。
                if lane == "product" and latest.get("evidence_digest") == digest(task.get("body")):
                    evidence = latest["evidence_digest"]
                if (latest.get("evidence_digest") and evidence and latest["evidence_digest"] != evidence
                        and (lane == "product" or health.get("actionable"))):
                    # 新事实才允许重评。不能靠重写合同、换运行 ID 或重复旧报告清零。
                    task["repair_attempts"] = 0
                    task["stale"] = not plans or plans[-1].get("at", "") <= latest.get("at", "")
                elif evidence and evidence == latest.get("evidence_digest"):
                    task["repair_attempts"] = 0
                    for failure in reversed(failed):
                        if failure.get("evidence_digest") and failure["evidence_digest"] != evidence:
                            break
                        task["repair_attempts"] += 1
            if task.get("risk") not in RISK_LEVELS:
                task["blocked_reason"] = "风险尚未评估"
            if (task.get("review_needed") and not task.get("ci_failed") and not task.get("replan_required")
                    and periods(datetime.now(timezone.utc))[0] <= review_available_after(task["open_pr"], history)):
                task["blocked_reason"] = "等待下一天独立复核"
            production = (task.get("contract") or {}).get("production", {})
            blocked_sources = {i.get("source_id") for i in health_queue.get("blocked_incidents", []) if i.get("source_id")}
            if production.get("source_id") in blocked_sources:
                task["blocked_reason"] = "该来源的事故记录阻塞，等待核对"
            if any(d in {r.get("issue") for r in health_queue.get("entries", []) if r.get("source_id") in blocked_sources}
                   for d in (task.get("contract") or {}).get("dependencies", [])):
                task["blocked_reason"] = "依赖任务的事故记录阻塞，等待核对"
            if production.get("kind") in {"source", "task"}:
                registration = verifier_for_task(policy, task["number"], events, task.get("contract"))
                if registration.get("kind") != production["kind"] or (production["kind"] == "source" and registration.get("source_id") != production.get("source_id")):
                    if lane == "product" and production["kind"] == "task" and (
                            not prs or task.get("replan_required") or task.get("stale")):
                        task["draft_only"] = True
                    else:
                        task["blocked_reason"] = "缺少任务绑定的可信生产验收器"
            if not task_exclusion_reason(task, policy):
                releases = [e for e in history if e.get("event") == "task_released" and e.get("stage") == "blocked"]
                release = releases[-1] if releases else {}
                same_block = (not resume and not task.get("replan_required") and bool(release) and release.get("evidence_key") not in LEGACY_REVIEW_WAITS
                              and release.get("evidence_digest") == (task.get("health_evidence_digest") or task.get("contract_digest"))
                              and not released_for_review_changes(release, history)
                              and not tested_replacement_for_gate(task, release, history))
                if prs and not task.get("refresh_required") and (task["ci_failed"] or same_block):
                    from app.development_project_gate import project_gate_recovery
                    recovery = project_gate_recovery(client, task, history, main)
                    covered = set(recovery.get("covered_failure_keys", []))
                    if recovery.get("state") in {"retry", "recovered", "pending"} and covered:
                        task["project_gate_failure_keys"] = sorted(covered)
                        task["ci_failed"] = any(e.get("key") not in covered for e in ci_failures)
                        same_block = same_block and release.get("evidence_key") not in covered
                        if task["ci_failed"]:
                            task["blocked_reason"] = "当前 PR 还有其他 CI 失败，等待分别核实"
                        elif recovery["state"] == "pending":
                            task["blocked_reason"] = recovery.get("reason") or "已申请重新检查，等候当前 PR 的云端结果"
                    elif recovery.get("state") == "blocked":
                        task["blocked_reason"] = ("云端读盘未确认恢复。请管理员核对专用凭证，"
                                                  f"从 main 对 #{task['number']} 运行只读 postflight 校验")
                    elif recovery.get("state") == "unverified":
                        task["blocked_reason"] = recovery["reason"]
                if same_block and not task.get("blocked_reason"):
                    task["blocked_reason"] = "同一证据下任务仍阻塞，等待新证据或明确处理"
            task["pending_delivery_conflicts"] = delivery_preview(client, task, pending, events)
    from app.development_transfer import active as cloud_active
    for task in tasks:
        if cloud_active(events, task["number"], datetime.now(timezone.utc)):
            task["blocked_reason"] = "云端正在交付，等待实际合并结果"
    selection = select_tasks(tasks, policy)
    # 当天已领取的Issue优先恢复，不受新的P0或阶段变化挤占；其他运行不能接管租约。
    day, _ = periods(datetime.now(timezone.utc))
    claimed = [e for e in events if e.get("event") == "task_claimed" and e.get("day") == day]
    active_numbers = {e["issue"] for e in events if e.get("event") == "task_claimed"
                      and active_claim(events, e["issue"], datetime.now(timezone.utc))}
    require(len(active_numbers) <= 1, "多个有效任务租约，需要先对账")
    if active_numbers:
        current = [t for t in tasks if t["number"] in active_numbers]
        selection = select_tasks(current, policy)
        if current and lane != "legacy":
            task = current[0]
            lease = active_claim(events, task["number"], datetime.now(timezone.utc))
            proof = next((e for e in reversed(task.get("events", []))
                          if e.get("claim_key") == lease["key"] and e.get("event") in {"contract", "run_failed"}), None)
            if proof and (proof["event"] == "contract" or proof.get("stage") == "blocked"):
                task["resume_release"] = "planned" if proof["event"] == "contract" else "blocked"
                selection["next_action"] = {"kind": "release", "issue": task["number"]}
            elif lease.get("run_id") == client.run_id:
                saved = saved_publication(task, lease, main, policy, allow_test_only=True)
                if "pr_created" in saved:
                    task["resume_release"] = "waiting_review"
                    selection["next_action"] = {"kind":"release", "issue":task["number"]}
                elif saved:
                    task["resume_publish"] = True
                    selection["next_action"] = {"kind":"execute", "issue":task["number"]}
    elif claimed and not budgeted(policy):
        numbers = {e["issue"] for e in claimed}
        require(len(numbers) == 1, "当天存在多个任务领取，需要对账")
        selection = select_tasks([t for t in tasks if t["number"] in numbers], policy)
    result = {"schema_version": "robtaxi-development-snapshot-v2", "main_sha": main,
              "events": events, "tasks": tasks, **selection}
    if budgeted(policy):
        result["budget_seconds_remaining"] = remaining_seconds(events, policy, datetime.now(timezone.utc), active_run_id=getattr(client, "run_id", None))
    return result


def assert_trusted_checkout(client: GitHub) -> str:
    head = run(["git", "rev-parse", "HEAD"], cwd=ROOT).strip()
    require(head == client.main_sha(), "调度器必须从最新已合并主分支运行；不能从执行分支启用新授权")
    require(not run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT).strip(), "调度器主分支工作区存在修改")
    return head


def set_status(policy: dict | GitHub, issue: int, status: str) -> None:
    client = GitHub(policy) if isinstance(policy, dict) else policy
    client.set_project_status(issue, status)


def active_claim(events: list[dict], issue: int, now: datetime) -> dict | None:
    claims = [event for event in events if event.get("event") == "task_claimed" and event.get("issue") == issue]
    if not claims:
        return None
    claim_event = claims[-1]
    released = {e.get("claim_key") for e in events if e.get("event") == "task_released"}
    ended = {e.get("run_id") for e in events if e.get("event") in {"run_finished", "run_expired"}}
    if claim_event.get("key") in released or (claim_event.get("run_id") and claim_event["run_id"] in ended):
        return None
    owners = [e for e in events if e.get("event") == "lease_adopted" and e.get("claim_key") == claim_event.get("key")]
    if owners:
        claim_event = {**claim_event, "run_id": owners[0]["run_id"]}
    return claim_event if timestamp(claim_event["lease_until"]) >= now else None


def initialize_run(client: GitHub, policy: dict, run_id: str, *, start: bool = False, trigger: str | None = None,
                   lane: str | None = None,
                   entry_at: str | None = None, one_off_test: bool = False) -> dict:
    require(trigger in {None, "manual", "schedule"}, "运行触发方式无效")
    if lane:
        require(lane in {"product", "fault"} and policy.get("split_dispatch") is True
                and budgeted(policy) and policy["mode"] == "active" and not one_off_test, "分流策略未启用")
    if start and trigger == "schedule" and policy.get("split_dispatch"):
        require(bool(lane), "定时运行必须指定 --lane fault 或 product")
    require(not one_off_test or (start and trigger == "manual" and budgeted(policy) and policy["mode"] == "active"),
            "单次实测仅允许在 active v3 下用 manual 显式启动")
    require(bool(re.fullmatch(r"[A-Za-z0-9_-]{8,100}", run_id or "")), "必须提供本次Codex任务ID --run-id")
    events = client.events()
    key = f"run:{run_id}"
    now = datetime.now(timezone.utc)
    require_exclusive_run(events, run_id, now)
    previous = next((e for e in events if e.get("event") == "run_started" and e.get("key") == key), None)
    if one_off_test and previous:
        require(previous.get("one_off_test_at") == ONE_OFF_TEST_START.isoformat(), "已有运行不能改作单次实测")
    created = previous is None
    if previous is None:
        require(start, "本次运行尚未登记；运行开始先inspect --start-run")
        assert_trusted_checkout(client)
        now = datetime.now(timezone.utc)
        if lane:
            slot, window = scheduled_window(now, lane)
            require(bool(slot), "未处于本流程已批准的执行时段")
        else:
            window = one_off_test_seconds(now, events) if one_off_test else window_seconds(now)
        available = min(window, remaining_seconds(events, policy, now))
        require(available > 120, "清醒窗口未开放、每日累计预算耗尽或仅剩收尾时间")
        previous = {"event": "run_started", "key": key, "run_id": run_id, "at": now.isoformat(),
                    "deadline": (now + timedelta(seconds=min(available, policy["task_lease_seconds"]))).isoformat(),
                    "policy_schema": policy["schema_version"],
                    "trigger": trigger or "manual", "entry_at": entry_at or now.isoformat(),
                    "owner": run_id, "expired_predecessors": [e["run_id"] for e in unfinished_runs(events)
                        if timestamp(e["deadline"]) <= now]}
        if lane:
            previous.update(lane=lane, slot=slot)
        if one_off_test:
            previous["one_off_test_at"] = ONE_OFF_TEST_START.isoformat()
        client.append(previous)
    require(not lane or previous.get("lane") == lane, "不能跨流程接管运行")
    client.lane = previous.get("lane", "legacy")
    if client.lane != "legacy":
        require(policy.get("split_dispatch") is True and client.lane in {"fault", "product"},
                "该流程已停用")
        slot, seconds = scheduled_window(timestamp(previous["at"]), client.lane)
        require(slot and slot == previous.get("slot") and
                timestamp(previous["deadline"]) <= timestamp(previous["at"]) + timedelta(seconds=seconds),
                "正式场次与截止时间不符")
    if budgeted(policy):
        require(previous.get("policy_schema") == policy["schema_version"], "旧策略上下文不能升级预算；先结束或等待原租约过期")
    require(timestamp(previous["deadline"]) <= timestamp(previous["at"]) + timedelta(seconds=policy["task_lease_seconds"]), "正式运行预算越界")
    client.run_id, client.run_started = run_id, previous
    client.diagnostics = run_directory(ROOT, run_id) / "diagnostics"
    client.budget = RecoveryBudget(ROOT / ".local/robtaxi-development", run_id, previous["deadline"], policy)
    if not created and not client.budget.path.exists():
        # 正式运行已存在但缓存丢失：不可重新获得额外恢复等待额度。
        client.budget.state = {"spent": client.budget.limit, "rounds": len(client.budget.delays)}
    client.budget.save()
    client.budget.check()
    for receipt in expired_receipts(events, ROOT, run_id, now):
        if client.budget.remaining() <= 120:
            break
        client.budget.check()
        client.append(receipt)
    return previous


def finish_run(client: GitHub, outcome: str, *, events=None) -> dict:
    """结束当前整轮；不把正常退出推断为业务闭环完成。"""
    require(client.run_id and client.budget is not None, "结束运行需要有效整轮租约")
    client.budget.check()
    if budgeted(client.policy):
        if events is None:
            events = client.events()
        for issue in {e["issue"] for e in events if e.get("event") == "task_claimed"}:
            claim_event = active_claim(events, issue, datetime.now(timezone.utc))
            if claim_event and claim_event.get("run_id") == client.run_id:
                released = {"event": "task_released", "key": f"release:{claim_event['key']}",
                            "claim_key": claim_event["key"], "issue": issue, "run_id": client.run_id,
                            "stage": "run_ended", "outcome": outcome, "evidence_key": claim_event["key"],
                            "at": datetime.now(timezone.utc).isoformat()}
                _deduplicated_append(client, released, events, None)
                _deduplicated_append(client, released, client.events(issue), issue)
    event = {"event": "run_finished", "key": f"run-finished:{client.run_id}",
             "run_id": client.run_id, "outcome": outcome, "at": datetime.now(timezone.utc).isoformat()}
    client.append(event)
    return event


def require_owner(client: GitHub, claim_event: dict) -> None:
    owner = claim_event.get("run_id")
    run_id = getattr(client, "run_id", None)
    require((not run_id and not owner) or owner == run_id, "有效租约由另一运行持有或尚未认领，禁止同时接管")
    if getattr(client, "budget", None):
        client.budget.deadline = min(client.budget.deadline, timestamp(claim_event["lease_until"]))
        client.budget.check()


def claim(client: GitHub, policy: dict, state: dict, *, issue: int | None = None) -> dict:
    if budgeted(policy) and getattr(client, "lane", "legacy") != "product":
        require(any(e.get("event") == "health_queue_updated" and e.get("run_id") == client.run_id
                    and e.get("global_state_valid") is True for e in state["events"]),
                "本轮尚无可信健康同步证明，不能用旧队列绕过公共故障")
    require(policy["mode"] in {"pilot", "active"}, "当前模式禁止领取代码任务")
    assert_trusted_checkout(client)
    require(not state["conflicting_running"], "多个开发中任务需要先对账")
    requested = issue or (state.get("next_action") or {}).get("issue")
    task = next((row for row in state["tasks"] if row["number"] == requested), None)
    require(bool(task), "没有可领取的正式任务")
    lane = getattr(client, "lane", "legacy")
    if lane != "legacy":
        require((lane == "fault" and task.get("lane") == "fault") or
                (lane == "product" and is_product(task, policy)), "任务不属于本次运行")
    require(policy["mode"] != "pilot" or requested == policy["pilot_issue"], "试点阶段不能领取其他任务")
    action = (state.get("next_action") or {}).get("kind")
    require((state.get("next_action") or {}).get("issue") == requested, "任务不是当前确定性队列首项")
    require(action != "release", "已有阶段证据，请先释放原认领")
    frozen = any(e.get("event") == "release_freeze" and not e.get("resolved") for e in state["events"])
    require(not frozen or action == "review", "存在发布冻结；只能继续复核，不能开发或交付")
    contract = task.get("contract")
    if action != "plan":
        require(bool(contract), "任务尚无有效执行说明；先记录 contract")
        validate_contract(contract, requested)
        require(not task.get("stale"), "执行说明涉及的代码已变化，需要重新规划")
        require(not contract["reserved_decisions"], "任务含人类保留事项")
    require(task["assignees"] > 0 and not task["blockers"], "负责人或依赖不满足领取条件")
    now = datetime.now(timezone.utc)
    day, _ = periods(now)
    existing = active_claim(state["events"], requested, now)
    if getattr(client, "budget", None):
        require(client.budget.remaining() > 120, "已进入收尾时间")

    def claim_status(stage):
        if lane == "product" and stage == "plan":
            return "待验证" if task.get("open_pr") else "待办"
        return "待验证" if stage in {"review", "delivery"} else "开发中"

    if existing:
        if not existing.get("run_id") and getattr(client, "run_id", None):
            adoption = {"event": "lease_adopted", "key": f"lease-owner:{existing['key']}",
                        "claim_key": existing["key"], "run_id": client.run_id, "at": now.isoformat()}
            client.append(adoption)
            client.append(adoption, requested)
            existing = {**existing, "run_id": client.run_id}
        require_owner(client, existing)
        # 控制Issue已写、任务Issue未写时补齐相同事件，不能再扣额度。
        _deduplicated_append(client, existing, task.get("events", []), requested)
        set_status(client, requested, claim_status(existing["action"]))
        return {"schema_version": "robtaxi-codex-task-v1", "main_sha": state["main_sha"], "task": task, "claim": existing, "resumed": True}
    require(not any(active_claim(state["events"], e["issue"], now) for e in state["events"]
                    if e.get("event") == "task_claimed"), "另一任务仍有有效租约")
    if getattr(client, "budget", None):
        started = any(e.get("event") == "task_claimed" and e.get("issue") == requested and e.get("day") == day for e in state["events"])
        threshold = 900 if lane == "legacy" else 480
        require(started or client.budget.remaining() >= threshold, f"剩余不足{threshold // 60}分钟，不领取新任务")
    if budgeted(policy):
        sequence = sum(e.get("event") == "task_claimed" and e.get("run_id") == client.run_id for e in state["events"]) + 1
        key = f"task:{client.run_id}:{requested}:{sequence}"
    else:
        key = f"task:{day}:{requested}"
    deadline = now + timedelta(seconds=policy["task_lease_seconds"])
    if getattr(client, "run_started", None):
        deadline = min(deadline, timestamp(client.run_started["deadline"]))
    event = {**reserve(state["events"], policy, now, "task", key), "event": "task_claimed",
             "issue": requested, "action": action, "contract_digest": digest(contract) if contract and action != "plan" else None,
             "run_id": getattr(client, "run_id", None), "lease_until": deadline.isoformat()}
    if lane != "legacy" and action == "plan":
        event.update(lane=lane, previous_contract_digest=task.get("contract_digest"),
                     replan_cause=task.get("replan_cause"), replan_key=task.get("replan_key"))
    if task.get("project_gate_failure_keys") and action in {"review", "delivery"}:
        event["project_gate_failure_keys"] = task["project_gate_failure_keys"]
    if action == "delivery" and task.get("recover_delivery"):
        event["recover_delivery"] = task["recover_delivery"]
    if lane != "legacy" and action == "execute" and task.get("open_pr"):
        pr = task["open_pr"]
        event.update(repair_pr=pr["number"], repair_head_sha=pr["headRefOid"],
                     repair_base_sha=state["main_sha"], repair_branch=pr["headRefName"])
        if task.get("refresh_required") is True:
            event["refresh_required"] = True
    set_status(client, requested, claim_status(action))
    client.append(event)
    client.append(event, requested)
    return {"schema_version": "robtaxi-codex-task-v1", "main_sha": state["main_sha"],
            "task": task, "claim": event}


def _deduplicated_append(client: GitHub, event: dict, history: list[dict], issue: int) -> dict:
    if any(row.get("key") == event["key"] and row.get("event") == event["event"] for row in history):
        return {"skipped": "相同检查点已存在", **event}
    client.append(event, issue)
    return event


def release_task(client: GitHub, policy: dict, state: dict, issue: int, stage: str) -> dict:
    """阶段证据先持久化，再释放具体认领；释放不表示整个任务完成。"""
    require(budgeted(policy), "v2仍沿用原单任务规则")
    client.budget.check()
    events = client.events()
    claims = [e for e in events if e.get("event") == "task_claimed" and e.get("issue") == issue
              and e.get("run_id") == client.run_id]
    require(bool(claims), "本轮没有该任务认领记录")
    claimed = claims[-1]; key = f"release:{claimed['key']}"
    previous = next((e for e in events if e.get("key") == key), None)
    if previous:
        require(previous.get("stage") == stage, "同一认领释放阶段冲突")
        _deduplicated_append(client, previous, client.events(issue), issue)
        return previous
    lease = active_claim(events, issue, datetime.now(timezone.utc))
    require(bool(lease) and lease["key"] == claimed["key"], "租约已释放或过期")
    require_owner(client, lease)
    task = next(t for t in state["tasks"] if t["number"] == issue)
    history = client.events(issue)
    related = []
    if stage == "planned":
        proofs = [e for e in history if e.get("event") == "contract" and e.get("claim_key") == claimed["key"]]
    elif stage == "changes_requested":
        require(claimed.get("action") == "review", "仅本次独立复核认领可交回开发")
        proofs = [e for e in history if e.get("event") == "review" and e.get("producer") == "codex-scheduled"
                  and e.get("verdict") == "changes_requested" and e.get("claim_key") == claimed["key"]
                  and e.get("head_sha") == (task.get("open_pr") or {}).get("headRefOid")
                  and e.get("base_sha") == state["main_sha"] and e.get("contract_digest") == task.get("contract_digest")]
    elif stage == "waiting_production":
        proofs = [e for e in history if e.get("event") == "delivery" and e.get("at", "") >= claimed["at"]]
        if claimed.get("recover_delivery"):
            identity = claimed["recover_delivery"]
            def copies(rows):
                return [{k: v for k, v in e.items() if not k.startswith("_")} for e in rows
                        if e.get("event") == "delivery" and all(e.get(k) == v for k, v in identity.items())]
            proofs = copies(history)
            require(len(proofs) == 1 and proofs == copies(events), "补记交付需要两侧同一回执")
        if not proofs and task.get("open_pr"):
            from app.development_budget import delivery_preview, pending_deliveries
            related = [r for r in delivery_preview(client, task, pending_deliveries(events), events)
                       if r["blocking"] and r.get("evidence_key") and r["issue"] != issue]
            keys = {r["evidence_key"] for r in related}
            proofs = [e for e in events if e.get("key") in keys
                      and e.get("event") in {"delivery", "historical_delivery_adopted"}]
    else:
        expected = "pr_created" if stage == "waiting_review" else stage
        proofs = [e for e in history if e.get("event") in {"checkpoint", "run_failed"}
                  and e.get("stage") == expected and e.get("claim_key") == claimed["key"]]
    require(bool(proofs), "缺少与本次认领绑定的正式阶段证据")
    event = {"event": "task_released", "key": key, "claim_key": claimed["key"], "issue": issue,
             "run_id": client.run_id, "stage": stage, "evidence_key": proofs[-1]["key"],
             "evidence_digest": task.get("health_evidence_digest") or task.get("contract_digest"),
             "at": datetime.now(timezone.utc).isoformat()}
    if related:
        event["waiting_on_deliveries"] = related
    if getattr(client, "lane", None) == "fault" and stage == "waiting_review":
        if task.get("status") != "待验证":
            set_status(client, issue, "待验证")
    if getattr(client, "lane", None) == "product":
        proof = proofs[-1]
        status = None
        if stage == "waiting_production":
            status = "待验证" if related else "观察中"
        elif stage in {"pr_created", "waiting_review", "waiting_ci"}:
            status = "待验证"
        elif stage == "changes_requested":
            status = "开发中"
        elif stage == "blocked" and (proof.get("reason") == "reserved_decision" or
                                     (not task.get("open_pr") and not proof.get("changed"))):
            status = "待办"
        elif stage == "planned" and proof["contract"].get("reserved_decisions"):
            status = "待办"
        if status and task.get("state") == "OPEN" and task.get("status") not in {status, "已完成", "已取消"}:
            set_status(client, issue, status)
    _deduplicated_append(client, event, events, None)
    _deduplicated_append(client, event, history, issue)
    return event


def checkpoint_contract(client: GitHub, state: dict, task: dict, contract: dict) -> dict:
    issue = task["number"]
    assert_trusted_checkout(client)
    validate_contract(contract, issue)
    require(contract["base_sha"] == state["main_sha"], "执行说明代码基线错误")
    if task.get("historical_adoption_key"):
        require(contract.get("historical_adoption_key") == task["historical_adoption_key"],
                "剩余修复合同必须绑定已对账的历史交付，不能重新规划整个任务")
    previous = task.get("contract") or {}
    require(set(task["blockers"]).issubset(contract["dependencies"]), "执行说明漏掉实际依赖")
    now = datetime.now(timezone.utc)
    lease = active_claim(state.get("events", []) if budgeted(getattr(client, "policy", {})) else task.get("events", []), issue, now)
    require(bool(lease), "规划必须先领取当天唯一任务")
    require_owner(client, lease)
    if previous and digest(previous) == digest(contract):
        client.label(issue, "human" if contract["reserved_decisions"] else "ready")
        return {"event": "contract", "skipped": "执行说明已保存，恢复标签", "contract": contract}
    require(contract["version"] == previous.get("version", 0) + 1, "执行说明版本必须递增一次")
    require(issue not in contract["dependencies"], "任务不能依赖自己")
    for number in set(contract["dependencies"]) - set(previous.get("dependencies", [])):
        dep = client.api(f"repos/{client.repo}/issues/{number}")
        require(dep.get("state") in {"open", "closed"} and "pull_request" not in dep, "需要真实前置任务")
    metadata = revision_metadata(previous, contract, lease, getattr(client, "policy", {}),
                                 lambda path: run(["git", "show", f"{state['main_sha']}:{path}"], cwd=ROOT))
    event = {**metadata, "event": "contract", "producer": "codex-scheduled", "contract": contract,
             "claim_key": lease["key"], "run_id": getattr(client, "run_id", None),
             "key": f"contract:{issue}:{digest(contract)}", "at": now.isoformat()}
    result = _deduplicated_append(client, event, task.get("events", []), issue)
    client.label(issue, "human" if contract["reserved_decisions"] else "ready")
    return result


def validate_review_input(review: dict) -> None:
    require(isinstance(review, dict), '复核字段须放在 {"event":"review","review":{...}} 内')
    require(review.get("verdict") in ("approve", "changes_requested", "needs_approval"), "review.verdict 须为 approve、changes_requested 或 needs_approval")
    evidence = review.get("evidence")
    require(isinstance(evidence, list) and evidence and all(isinstance(v, str) and v.strip() for v in evidence),
            "review.evidence 须为非空的证据文本数组")


def validate_progress_input(payload: dict) -> None:
    require(payload.get("event") in ("checkpoint", "run_failed"), "不允许的检查点事件")
    stage = payload.get("stage")
    require(isinstance(stage, str) and stage in CHECKPOINT_STAGES, "检查点阶段无效")
    summary = payload.get("summary")
    require(isinstance(summary, str) and 0 < len(summary.strip()) <= 500, "检查点摘要缺失或过长")
    head_sha = payload.get("head_sha")
    require(head_sha is None or (isinstance(head_sha, str) and re.fullmatch(r"[0-9a-f]{40}", head_sha)),
            "检查点提交版本无效")
    if payload["event"] == "run_failed":
        require(type(payload.get("changed")) is bool, "失败检查点必须声明是否有实际代码修改")
        require(payload.get("reason", "blocked") in ("network", "interrupted", "tests_failed", "blocked",
                                                    "reserved_decision", "replan_required"), "未知失败类别")


def read_checkpoint_input(path: Path, *, defer_contract=False) -> dict:
    """只校验本地文件。一次读取，正式提交仍需核对远端状态、版本及授权。"""
    payload = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(payload, dict), "检查点须为 JSON 对象")
    kind = payload.get("event")
    if kind == "review":
        review = payload.get("review")
        validate_review_input(review)
        for key, length in (("head_sha", 40), ("base_sha", 40), ("contract_digest", 64)):
            value = review.get(key)
            require(isinstance(value, str) and len(value) == length and re.fullmatch(r"[0-9a-f]+", value),
                    f"review.{key} 须为 {length} 位小写十六进制值")
    elif kind == "contract":
        contract = payload.get("contract")
        require(isinstance(contract, dict), '执行说明须放在 {"event":"contract","contract":{...}} 内')
        if defer_contract and contract.get("version") != 1 and "rollback_conditions" not in contract:
            validate_contract_fields(dict(contract, rollback_conditions=["待核实原回退条件"]))
        else:
            validate_contract_fields(contract)
    else:
        validate_progress_input(payload)
    return payload


def checkpoint_review(client: GitHub, state: dict, task: dict, claim_event: dict, review: dict) -> dict:
    issue = task["number"]
    validate_review_input(review)
    pr = task["open_pr"]
    expected = {"head_sha": pr["headRefOid"], "base_sha": state["main_sha"], "contract_digest": task["contract_digest"]}
    require(all(review.get(k) == v for k, v in expected.items()), "本地复核证据已过期或未绑定版本；必须重新复核")
    existing = next((e for e in reversed(task.get("events", [])) if e.get("event") == "review"
                     and e.get("producer") == "codex-scheduled" and e.get("verdict") == review["verdict"]
                     and all(e.get(k) == v for k, v in expected.items())), None)
    if existing and review["verdict"] == "needs_approval":
        client.label(issue, "human")
        return existing
    if existing:
        client.label(issue, "review" if review["verdict"] == "approve" else "planning")
        return {**existing, "skipped": "复核已正式保存，恢复标签"}
    require(task.get("review_needed"), "当前任务不是待复核PR")
    review = {**review, "producer": "codex-scheduled", "head_sha": pr["headRefOid"],
              "base_sha": state["main_sha"], "contract_digest": task["contract_digest"]}
    if review["verdict"] == "approve":
        verify_review(review, task["contract"], pr["headRefOid"], state["main_sha"])
    now = datetime.now(timezone.utc)
    require(periods(now)[0] > review_available_after(pr, task.get("events", [])), "高影响PR必须由下一天的独立运行复核")
    authors = {e.get("run_id") for e in task.get("events", []) if e.get("stage") == "tests_passed"
               and e.get("head_sha") == pr["headRefOid"] and e.get("run_id")}
    require(not getattr(client, "run_id", None) or client.run_id not in authors, "执行运行不能复核自己的提交")
    event = {**review, "event": "review", "claim_key": claim_event.get("key"), "run_id": getattr(client, "run_id", None),
             "key": f"review:{issue}:{digest(expected)}:{review['verdict']}", "at": now.isoformat()}
    result = _deduplicated_append(client, event, task.get("events", []), issue)
    client.label(issue, "human" if review["verdict"] == "needs_approval" else
                 "review" if review["verdict"] == "approve" else "planning")
    return result


def checkpoint(client: GitHub, policy: dict, state: dict, issue: int, payload: dict) -> dict:
    require(policy["mode"] in {"pilot", "active"}, "当前模式只允许只读模拟")
    require(policy["mode"] != "pilot" or issue == policy["pilot_issue"], "试点阶段不能写入其他任务")
    task = next((row for row in state["tasks"] if row["number"] == issue), None)
    require(bool(task) and task["state"] == "OPEN", "检查点必须关联开放的正式任务")
    if policy.get("split_dispatch"):
        require(not {policy["labels"]["human"], policy["labels"]["paused"]}.intersection(task.get("labels", [])),
                "已暂停或待决策，保留当前进度")
    kind = payload.get("event")
    if kind == "contract":
        return checkpoint_contract(client, state, task, payload.get("contract"))
    now = datetime.now(timezone.utc)
    claim_event = active_claim(state.get("events", []) if budgeted(policy) else task.get("events", []), issue, now)
    if (not claim_event and kind == "checkpoint" and payload.get("stage") in {"tests_passed","pr_created"}
            and policy.get("split_dispatch") and getattr(client, "run_id", None)):
        validate_progress_input(payload)
        history = state.get("events", [])
        previous = next((e for e in reversed(history) if e.get("event") == "task_claimed"
                         and e.get("issue") == issue and e.get("run_id") == client.run_id), None)
        saved = saved_publication(task, previous, state["main_sha"], policy)
        if (saved and saved["pr_created"]["head_sha"] == payload.get("head_sha")
                and any(e.get("event") == "task_released" and e.get("stage") == "waiting_review"
                        and e.get("claim_key") == previous["key"] and e.get("run_id") == client.run_id
                        and e.get("evidence_key") == saved["pr_created"]["key"] for e in history)):
            return {**saved[payload["stage"]], "skipped":"同一草稿已保存并交回，继续派工"}
    require(bool(claim_event), "没有当前有效的任务租约")
    require_owner(client, claim_event)
    require(claim_event.get("contract_digest") == task.get("contract_digest") or
            any(e.get("event") == "contract" and e.get("claim_key") == claim_event.get("key")
                and digest(e["contract"]) == task.get("contract_digest") for e in task.get("events", [])), "任务租约对应另一版执行说明")
    if kind == "review":
        if policy.get("cloud_merge") is True:
            require(claim_event["action"] == "review" and client.run_started["trigger"] == "schedule",
                    "复核必须由新的独立定时会话执行")
        return checkpoint_review(client, state, task, claim_event, payload.get("review"))
    validate_progress_input(payload)
    stage, summary = payload["stage"], payload["summary"]
    head_sha = payload.get("head_sha")
    changed = payload.get("changed") if kind == "run_failed" else None
    event = {"event": kind, "key": f"{kind}:{claim_event['key']}:{stage}:{head_sha or 'none'}",
             "run_id": getattr(client, "run_id", None),
             "issue": issue, "stage": stage, "summary": summary.strip(), "head_sha": head_sha,
             "claim_key": claim_event["key"], "contract_digest": task["contract_digest"],
             "changed": changed, "at": now.isoformat()}
    if getattr(client, "lane", "legacy") != "legacy":
        event.update(base_sha=state["main_sha"], lane=client.lane)
        if kind == "run_failed":
            reason = payload.get("reason", "blocked")
            if reason == "replan_required":
                require(stage == "blocked" and claim_event.get("action") == "execute"
                        and len(summary.strip()) >= 8, "需要执行阶段的具体规划缺口")
                if "missing_path" in payload:
                    path = payload["missing_path"]
                    require(safe_path(path) and not any(x in path for x in "*?[]") and path in summary
                            and path not in task["contract"]["allowed_paths"], "缺少具体遗漏文件")
                    event["missing_path"] = path
            event.update(reason=reason, evidence_digest=task.get("health_evidence_digest") if client.lane == "fault"
                         else digest((task.get("body") or "").strip()))
    if "cause_key" in payload:
        cause_key = payload["cause_key"]
        pr = task.get("open_pr") or {}
        require(kind == "run_failed" and stage == "blocked" and changed is False and head_sha
                and head_sha == pr.get("headRefOid") and cause_key == f"ci-failed:{claim_event['key']}:{head_sha}",
                "封存说明必须引用当前认领和提交的 CI 失败")
        history = task.get("events", [])
        require(any(e.get("event") == "run_failed" and e.get("reason") == "ci_failed" and e.get("key") == cause_key
                    and e.get("claim_key") == claim_event["key"] and e.get("head_sha") == head_sha
                    and e.get("issue") == issue and e.get("pr") == pr["number"] and e.get("failed_checks")
                    for e in history), "缺少注明同一 PR 失败检查的正式交付回执")
        require(all(e.get("cause_key") == cause_key for e in history if e.get("key") == event["key"]),
                "已有封存说明未绑定此次 CI 失败，不能事后改变原因")
        event["cause_key"] = cause_key
    return _deduplicated_append(client, event, task.get("events", []), issue)


def cloud_heartbeat(client: GitHub, policy: dict, output: Path) -> dict:
    if not policy.get("heartbeat_enabled"):
        return {"skipped": "研发调度尚未启用，不制造离线告警"}
    from app.development_digest import split_heartbeat_transition
    from app.development_notifications import heartbeat_message
    transition = split_heartbeat_transition if policy.get("split_dispatch") else heartbeat_transition
    event = transition(client.events(), datetime.now(timezone.utc), policy["heartbeat_hours"])
    if event is None:
        return {"skipped": "状态无变化"}
    # 状态变化是通知来源；发送器独立按逐渠道回执恢复，不能用此事件代表送达。
    client.append(event)
    message = heartbeat_message(event)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(message, encoding="utf-8")
    return event


def health_heartbeat(client, receipt):
    validate_health_receipt(receipt, client.run_id)
    if getattr(client, "lane", "legacy") != "fault":
        client.task(client.policy["control_issue"])
    key = f"heartbeat:{digest(receipt)}"
    existing = next((e for e in client.events() if e.get("event") == "heartbeat" and e.get("key") == key), None)
    if existing:
        return existing
    event = {"event": "heartbeat", "key": key, "success": True, "at": datetime.now(timezone.utc).isoformat(),
             "health_sync_digest": digest(receipt)}
    client.append(event)
    return event


def main() -> int:
    from app.health_loop_sync import SyncError
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["inspect", "dispatch", "prepare", "claim", "checkpoint", "release", "heartbeat", "cloud-heartbeat", "verify-production", "sync-health", "finish"])
    parser.add_argument("--stage", choices=["planned", "tests_passed", "pr_created", "waiting_ci", "waiting_review", "waiting_production", "changes_requested", "blocked"])
    parser.add_argument("--out", default=None)
    parser.add_argument("--stop-reason", help="失败收尾时已核实的中断原因")
    parser.add_argument("--outcome", choices=["progress", "waiting_production", "needs_approval", "no_eligible_task", "failed"], default="no_eligible_task")
    parser.add_argument("--issue", type=int)
    parser.add_argument("--run-id", default=os.environ.get("CODEX_THREAD_ID", ""), help="本次Codex任务ID，所有阶段复用")
    parser.add_argument("--start-run", action="store_true", help="登记本轮执行窗口与累计预算")
    parser.add_argument("--lane", choices=["fault", "product"], help="故障修复或正式需求，后续按 run-id 恢复")
    parser.add_argument("--one-off-test", action="store_true", help="#169 单次临时窗口，仅供手动归类的实测启动")
    parser.add_argument("--apply", action="store_true", help="生产验收写回正式状态；省略则只读")
    parser.add_argument("--historical-maintenance", action="store_true", help="只验收--issue指定的历史登记，不改变pilot开发授权")
    parser.add_argument("--event", help="contract/review/checkpoint/run_failed 的结构化 JSON 文件")
    parser.add_argument("--check-only", action="store_true", help="仅校验 checkpoint 本地输入，不登记运行或提交")
    parser.add_argument("--health-sync", help="本次 health_loop_sync apply 的完整回执，只有成功后才写成功心跳")
    parser.add_argument("--decision", help="本轮健康判断文件；失败时允许缺失并如实报告")
    parser.add_argument("--trigger", choices=["manual", "schedule"], default=None)
    args = parser.parse_args()
    client = None
    try:
        require(not args.check_only or (args.action == "checkpoint" and not args.start_run and not args.apply),
                "--check-only 仅用于检查 checkpoint 文件")
        require(args.action != "dispatch" or (args.apply and args.run_id and not args.issue),
                "dispatch 必须提供 --apply 和正式 --run-id，不允许指定任务")
        require(not args.one_off_test or (args.action == "inspect" and args.start_run and args.trigger == "manual"),
                "--one-off-test 只能用于 inspect --start-run --trigger manual")
        require(not args.historical_maintenance or (args.action == "verify-production" and args.issue is not None),
                "历史维护只允许verify-production并指定--issue")
        policy = load_policy()
        client = GitHub(policy)
        entry_at = datetime.now(timezone.utc)
        if args.start_run and args.trigger == "schedule":
            # 宿主可能提前唤起。等待期间不占仓库锁，不申请租约或写业务记录。
            require(args.lane or not policy.get("split_dispatch"), "旧单任务入口已停用")
            delay = scheduled_start_delay(entry_at, args.lane)
            if delay:
                time.sleep(delay)
        with repository_lock(policy["repository"]):
            output = (isolated_output(ROOT, args.run_id, args.out, f"{args.action}.json") if args.run_id and args.action != "cloud-heartbeat"
                      else Path(args.out or ".local/robtaxi-development/snapshot.json"))
            if args.action == "checkpoint":
                require(not args.start_run and args.issue and args.event, "checkpoint 需要 --issue 和 --event")
                # initialize_run 可能补写过期回执。只有在此之前的本地输入错误才能原轮纠正。
                try:
                    payload = read_checkpoint_input(Path(args.event), defer_contract=bool(args.run_id and not args.check_only and policy.get("split_dispatch")))
                except (DevelopmentError, ValueError, FileNotFoundError) as exc:
                    print(json.dumps({"action": "checkpoint", "ok": False, "error": "invalid_checkpoint_input",
                                      "submitted": False, "message": str(exc),
                                      "hint": "仅在原任务仍有效且预算充足时，修正输入后用同一运行编号重新提交"},
                                     ensure_ascii=False), file=sys.stderr)
                    return 3
                if args.check_only:
                    print(json.dumps({"action": "checkpoint", "input_valid": True, "submitted": False}))
                    return 0
            if args.start_run:
                require(args.action == "inspect" and policy["mode"] in {"pilot", "active"}, "只能在正式运行起点登记预算")
                if policy.get("split_dispatch"):
                    require(args.lane and args.trigger, "登记运行必须声明流程和触发来源，不能沿用单任务窗口")
                result = initialize_run(client, policy, args.run_id, start=True, trigger=args.trigger,
                                        entry_at=entry_at.isoformat(), one_off_test=args.one_off_test, lane=args.lane)
                print(json.dumps(result, ensure_ascii=False))
                return 0
            if args.run_id and args.action != "cloud-heartbeat":
                initialize_run(client, policy, args.run_id)
                require(not args.lane or client.lane == args.lane, "不能切换已登记运行的流程")
                require(getattr(client, "lane", "legacy") != "product" or args.action not in {"sync-health", "heartbeat"},
                        "需求流程不能写入故障同步和心跳")
            if args.action in {"prepare", "claim", "checkpoint", "release", "heartbeat", "finish"} or (args.action in {"verify-production", "sync-health"} and args.apply):
                require(client.budget is not None, "写操作必须关联已登记的run-id")
                assert_trusted_checkout(client)
            if args.action == "dispatch":
                from app.development_dispatch import dispatch
                result = dispatch(client, policy, output.parent)
            elif args.action == "prepare":
                require(args.issue and args.event and args.apply, "prepare 要求 --apply、--issue 和 --event")
                result = prepare_product(client, args.issue, json.loads(Path(args.event).read_text()))
            elif args.action == "sync-health":
                from app.development_health import sync_health
                result = sync_health(client, policy, output.parent / "health", apply=args.apply)
                if args.apply and result.get("stopped") == "budget_finalization":
                    from app.development_outcomes import finalize_run
                    last = next((r for r in reversed(result["reports"]) if r.get("decision")), {})
                    result["completion"] = finalize_run(client, "waiting_production",
                        decision_path=last.get("decision"), health_sync_path=last.get("receipt"))
            elif args.action == "finish":
                from app.development_outcomes import finalize_run
                if (client.lane in {"product", "fault"} and client.budget.remaining() > 120
                        and args.outcome != "failed"):
                    pending = snapshot(client, policy)
                    action = pending.get("next_action")
                    if action and (client.budget.remaining() >= 480 or active_claim(
                            pending["events"], action["issue"], datetime.now(timezone.utc))):
                        from app.development_input import clock
                        print(json.dumps(dict(error="work_remaining", next_action=action,
                                              **clock(client.budget)), ensure_ascii=False))
                        return 3
                result = finalize_run(client, args.outcome, decision_path=args.decision,
                                      health_sync_path=args.health_sync, trigger=args.trigger,
                                      stop_reason=(args.stop_reason or "")[:300])
            elif args.action == "verify-production":
                from app.development_production import reconcile_production
                result = reconcile_production(client, policy, args.issue, apply=args.apply,
                                              historical_maintenance=args.historical_maintenance)
            elif args.action == "cloud-heartbeat":
                result = cloud_heartbeat(client, policy, output)
            elif args.action == "heartbeat":
                assert_trusted_checkout(client)
                require(bool(args.health_sync), "缺少健康对账回执")
                health = json.loads(Path(args.health_sync).read_text())
                result = health_heartbeat(client, health)
            else:
                # 首次claim必须完整选取；只读单任务inspect/检查点不重复拉整盘。
                state = snapshot(client, policy, args.issue if args.action in {"inspect", "checkpoint", "release"} else None)
                if args.action == "inspect":
                    result = state
                elif args.action == "claim":
                    result = claim(client, policy, state, issue=args.issue)
                elif args.action == "release":
                    require(bool(args.issue) and bool(args.stage), "release需要--issue与--stage")
                    result = release_task(client, policy, state, args.issue, args.stage)
                else:
                    if payload["event"] == "contract" and policy.get("split_dispatch"):
                        for path in payload["contract"]["allowed_paths"] + payload["contract"]["relevant_paths"]:
                            require(safe_path(path), "执行说明包含越界路径")
                        from app.development_input import correction, expand, reject, verify_inputs
                        task = next(t for t in state["tasks"] if t["number"] == args.issue)
                        lease = active_claim(state["events"], args.issue, datetime.now(timezone.utc))
                        require(lease and lease["action"] == "plan", "仅原规划租约可纠正输入")
                        require_owner(client, lease)
                        require(client.budget.remaining() > 120 and task["state"] == "OPEN"
                                and not {policy["labels"][k] for k in ("human","paused")}.intersection(task["labels"]),
                                "已进入收尾或任务暂停")
                        previous = task.get("contract") or {}
                        if digest(previous) != digest(payload["contract"]):
                            try:
                                correction(task["events"], lease, payload)
                            except DevelopmentError as exc:
                                print(json.dumps(dict(error="invalid_checkpoint_input", submitted=False,
                                                      message=str(exc)), ensure_ascii=False))
                                return 3
                            contract = expand(previous, payload["contract"])
                            require(not previous or lease.get("previous_contract_digest") == digest(previous),
                                    "原任务版本已变化，停止写入")
                            def read_file(path):
                                file = ROOT / path
                                if (not file.resolve().is_relative_to(ROOT) or file.is_symlink()
                                        or not file.is_file() or path.startswith(".git/")):
                                    return ""
                                return run(["git", "show", f"{state['main_sha']}:{path}"], cwd=ROOT)
                            try:
                                validate_contract(contract, args.issue)
                                verify_inputs(task, lease, contract, policy, state["main_sha"], read_file)
                            except (DevelopmentError, TypeError, KeyError) as exc:
                                feedback = reject(client, policy, state, task, lease, payload, str(exc))
                                print(json.dumps(feedback, ensure_ascii=False), file=sys.stderr)
                                return 3
                            payload["contract"] = contract
                    result = checkpoint(client, policy, state, args.issue, payload)
            if client.failures and client.run_id and args.action != "finish" and "completion" not in result:
                event = {"event": "diagnostic_summary", "key": f"diagnostic:{client.run_id}:{digest(client.failures)}",
                         "run_id": client.run_id, "at": datetime.now(timezone.utc).isoformat(),
                         "failures": client.failures}
                client.append(event)
            if args.action != "cloud-heartbeat":
                output.parent.mkdir(parents=True, exist_ok=True)
                output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
            ok = args.action != "finish" or (result.get("finished") and result.get("reporting_complete") and not result.get("reporting_error"))
            if args.action == "dispatch" and "completion" in result:
                end = result["completion"]
                ok = end.get("outcome") != "failed" and end.get("finished") and end.get("reporting_complete") and not end.get("reporting_error")
            print(json.dumps({"action": args.action, "mode": policy["mode"], "ok": bool(ok), "skipped": result.get("skipped")}, ensure_ascii=False))
            if not ok:
                return 1
        return 0
    except (DevelopmentError, SyncError, OSError, ValueError, KeyError, TypeError) as exc:
        print(f"[development-cycle] STOP: {exc}", file=sys.stderr)
        if client and client.run_id and client.budget is not None and args.action not in {"finish", "cloud-heartbeat"}:
            from app.development_outcomes import finalize_run
            if args.action == "dispatch":
                from app.development_dispatch import current_evidence
                current = current_evidence(run_directory(ROOT, client.run_id))
                args.decision, args.health_sync = current.get("decision"), current.get("receipt")
            with repository_lock(client.policy["repository"]):
                finalize_run(client, "failed", decision_path=args.decision, health_sync_path=args.health_sync,
                             trigger=args.trigger, error=str(exc)[:300], quick=args.action == "dispatch")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
