"""只恢复规划资格。GitHub 正式阻塞、原验收、实际失败记录和交付检查仍然有效。"""
from .development_product import product_binding
from .development_resume import defer_conflicts
from .development_policy import RISK_LEVELS, digest, matches, require, safe_path


def protected_paths(contract, policy):
    return [p for p in contract["allowed_paths"] if matches(p, policy["protected_paths"])
            or any(matches(pattern, [p]) for pattern in policy["protected_paths"])]


def dependency_blocks(task, plan, number):
    """旧合同中的未核实关联只允许重新规划。部分依赖仍在合同中，交付前须关闭。"""
    if number in task["blockers"]:
        return
    evidence = plan.get("dependency_evidence", {}).get(str(number), {})
    if evidence.get("kind") == "partial" and number in plan["contract"]["dependencies"]:
        task.setdefault("partial_dependencies", []).append(number)
        task["draft_only"] = True
    elif not evidence:
        task.setdefault("unverified_dependencies", []).append(number)
    else:
        task["blockers"].append(number)


def recover_plan(task, history, policy, client, reserved):
    contract = task.get("contract")
    if not contract or task.get("awaiting_production") or task.get("delivery_recovery"):
        return
    product = client.lane == "product"
    if contract["reserved_decisions"]:
        detail = protected_paths(contract, policy) or list(map(str, contract["reserved_decisions"]))
        task["hold_reason"] = "需人工决定：" + "、".join(detail)
        task["blocked_reason"] = task["hold_reason"]
        return
    # 任务单可能只写到失败检查点，控制单已释放、或运行过期。不能依赖第二次网络写入。
    claim = next((e for e in reversed(history) if e.get("event") == "task_claimed"
                  and e.get("action") == "execute"), {})
    failure = next((e for e in reversed(history) if e.get("event") == "run_failed"
                    and e.get("claim_key") == claim.get("key") and claim.get("key")
                    and e.get("contract_digest") == task["contract_digest"]
                    and e.get("stage") == "blocked"), {})
    if failure and any(e.get("event") == "checkpoint" and e.get("stage") in {"tests_passed", "pr_created"}
                       and e.get("at", "") > failure.get("at", "") for e in history):
        failure = {}
    cause = None
    if failure.get("reason") == "reserved_decision":
        task["hold_reason"] = task["blocked_reason"] = failure["summary"]
        return
    legacy_gap = (product and not task.get("open_pr") and failure.get("reason") == "blocked"
                  and failure.get("changed") is False and failure.get("summary"))
    if failure.get("reason") == "replan_required" or legacy_gap:
        cause = "scope"
        task["replan_reason"] = failure["summary"]
    elif product and task.get("unverified_dependencies"):
        cause = "dependencies"
    if product and reserved:
        defer_conflicts(task, reserved, client=client, revising=bool(cause))
        if task.get("reserved_conflicts"):
            cause = cause or "overlap"
    if cause:
        identity = {"scope": failure.get("missing_path"), "overlap": sorted(task.get("reserved_conflicts", {})),
                    "dependencies": sorted(task.get("unverified_dependencies", []))}[cause]
        cause_key = digest([cause, identity])
        revisions = {e["key"] for e in history if e.get("event") == "contract"
                     and e.get("producer") == "codex-scheduled" and e.get("replan_key") == cause_key}
        if len(revisions) >= 2:
            detail = task.get("replan_reason") or str(task.get("reserved_conflicts") or task.get("unverified_dependencies"))
            task["hold_reason"] = task["blocked_reason"] = f"同一原因已修订两次，需核实：{detail}"
            return
        task.update(replan_required=True, replan_cause=cause, replan_key=cause_key, replan_attempt=len(revisions) + 1)
        if cause == "scope" and failure.get("reason") == "replan_required" and failure.get("run_id") == client.run_id:
            if task.get("blocked_reason") == "本轮已交回，下一轮沿原任务接续":
                task.pop("blocked_reason")
    protected = protected_paths(contract, policy)
    if protected:
        task["protected_paths"] = protected
        if product and not cause and not task.get("stale") and not task.get("open_pr"):
            task["hold_reason"] = task["blocked_reason"] = "需人工决定受保护文件：" + "、".join(protected)


def revision_metadata(previous, contract, lease, policy, read_file):
    """依赖判断留在正式方案事件。引用当前主分支的真实代码，不能删除正式阻塞。"""
    if not policy.get("split_dispatch"):
        return {}
    require(lease.get("action") == "plan", "只有规划认领可以写新版执行说明")
    require(not protected_paths(contract, policy) or contract["reserved_decisions"],
            "受保护路径必须移出独立开发范围或列为人工保留事项")
    metadata = {}
    if previous:
        if product_binding(previous, previous["issue"]):
            require(contract["production"] == previous["production"] and contract["acceptance"] == previous["acceptance"],
                    "已绑定的业务验收标准不能改写")
        require(lease.get("previous_contract_digest") == digest(previous), "旧版方案已变化，重新领取")
        for key in ("acceptance", "rollback_conditions", "tests", "reserved_decisions"):
            require(all(x in contract[key] for x in previous[key]), f"不得删减原方案 {key}")
        require(RISK_LEVELS.index(contract["risk"]) >= RISK_LEVELS.index(previous["risk"]), "不能降低风险")
        old, new = previous["production"], contract["production"]
        require(all(new.get(k) == v for k, v in old.items() if k not in {"checks", "required_runs"})
                and all(x in new["checks"] for x in old["checks"])
                and new.get("required_runs", 1) >= old.get("required_runs", 1), "不得降低原生产验收")
        metadata["previous_contract_digest"] = digest(previous)
        if lease.get("replan_cause"):
            metadata.update(replan_cause=lease["replan_cause"], replan_key=lease["replan_key"])
    if lease.get("lane") != "product":
        return metadata
    old_deps = set(previous.get("dependencies", []))
    new_deps = set(contract["dependencies"])
    evidence = contract.get("dependency_evidence", {})
    require(isinstance(evidence, dict), "依赖判断格式错误")
    for n in old_deps | new_deps:
        row = evidence.get(str(n), {})
        require(isinstance(row, dict) and row.get("kind") in (
            {"required", "partial"} if n in new_deps else {"related"}), f"需说明依赖 #{n} 的影响范围")
        path, quote, reason = (row.get(k) for k in ("path", "quote", "reason"))
        require(all(isinstance(x, str) and x.strip() for x in (path, quote, reason))
                and safe_path(path) and path in contract["relevant_paths"]
                and len(quote.strip()) >= 8 and quote in read_file(path), f"依赖 #{n} 缺少可核实的代码依据")
        metadata.setdefault("dependency_evidence", {})[str(n)] = row
    return metadata
