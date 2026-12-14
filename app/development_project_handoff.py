"""核对从读盘失败到原 PR 退修、测试、重新交接的正式记录。"""
from __future__ import annotations

from app.development_policy import DevelopmentError, digest, timestamp
from app.development_project_checks import is_legacy_pony_failure


def _ordered(*events):
    try:
        times = [timestamp(e["at"]) for e in events]
    except (KeyError, ValueError, AttributeError, TypeError, DevelopmentError):
        return False
    return all(a < b for a, b in zip(times, times[1:]))


def _belongs_to(event, claim):
    return (bool(claim.get("key") and claim.get("run_id")) and event.get("claim_key") == claim["key"]
            and event.get("run_id") == claim["run_id"])


def _handoffs(by_key, issue, action, stage):
    """同一认领的释放必须指向该认领实际产生的证据。"""
    for release in by_key.values():
        if release.get("event") != "task_released" or release.get("issue") != issue or release.get("stage") != stage:
            continue
        claim = by_key.get(release.get("claim_key"), {})
        evidence = by_key.get(release.get("evidence_key"), {})
        if (claim.get("event") == "task_claimed" and claim.get("action") == action and claim.get("issue") == issue
                and _belongs_to(release, claim) and _belongs_to(evidence, claim) and _ordered(claim, evidence, release)):
            yield claim, evidence, release


def _tested_after_return(task, by_key, returned, old_contract):
    issue, contract = task["number"], task["contract_digest"]
    head = task["open_pr"]["headRefOid"]
    for claim, updated, _ in _handoffs(by_key, issue, "execute", "waiting_review"):
        if (claim.get("contract_digest") != old_contract or not _ordered(returned, claim)
                or updated.get("event") != "checkpoint" or updated.get("stage") != "pr_created"
                or updated.get("issue") != issue or updated.get("head_sha") != head or updated.get("contract_digest") != contract):
            continue
        plan = claim
        if old_contract != contract:
            # 执行者可以在原认领中修订方案。新方案、测试和 PR 交接必须属于这次认领。
            plan = by_key.get(f"contract:{issue}:{contract}", {})
            revised = plan.get("contract")
            if (plan.get("event") != "contract" or plan.get("producer") != "codex-scheduled"
                    or not isinstance(revised, dict) or revised.get("issue") != issue or digest(revised) != contract
                    or not _belongs_to(plan, claim) or not _ordered(claim, plan)):
                continue
        if any(e.get("event") == "checkpoint" and e.get("stage") == "tests_passed" and e.get("issue") == issue
               and e.get("head_sha") == head and e.get("contract_digest") == contract and _belongs_to(e, claim)
               and _ordered(plan, e, updated) for e in by_key.values()):
            return True
    return False


def reviewed_replacement(task, blocked, failure, history):
    issue, pr = task["number"], task["open_pr"]["number"]
    head, old_contract = failure["head_sha"], failure.get("contract_digest")
    if (not old_contract or failure.get("changed") is not False or blocked.get("issue") != issue
            or not failure.get("claim_key") or failure["claim_key"] != blocked.get("claim_key")
            or not failure.get("run_id") or failure["run_id"] != blocked.get("run_id")):
        return False
    by_key = {e["key"]: e for e in history if e.get("key")}
    ci = by_key.get(failure.get("cause_key") or f"ci-failed:{failure['claim_key']}:{head}", {})
    if (ci.get("event") != "run_failed" or ci.get("reason") != "ci_failed" or ci.get("changed") is not False
            or ci.get("issue") != issue or ci.get("head_sha") != head or not _ordered(ci, failure, blocked)):
        return False
    if not is_legacy_pony_failure(issue, pr, head, ci, failure) and not (
            ci.get("pr") == pr and failure.get("cause_key") == ci["key"] and ci.get("claim_key") == failure["claim_key"]):
        return False
    for claim, review, returned in _handoffs(by_key, issue, "review", "changes_requested"):
        covered = claim.get("project_gate_failure_keys")
        if (isinstance(covered, list) and ci["key"] in covered and failure["key"] in covered
                and claim.get("contract_digest") == old_contract and _ordered(blocked, claim)
                and review.get("event") == "review" and review.get("verdict") == "changes_requested"
                and review.get("producer") == "codex-scheduled" and review.get("evidence") and review.get("base_sha")
                and review.get("head_sha") == head and review.get("contract_digest") == old_contract
                and _tested_after_return(task, by_key, returned, old_contract)):
            return True
    return False
