"""纯输入修订与工作时间判定。授权、租约及网络错误不进入输入纠正。"""
from copy import deepcopy
from datetime import datetime, timezone

from .development_policy import DevelopmentError, digest, matches, require, safe_path
from .development_replan import revision_metadata


def clock(budget):
    left = max(0, int(budget.remaining()))
    return dict(remaining_seconds=left, deadline=budget.deadline.isoformat(),
                allowed_action="finish" if left <= 120 else "continue" if left < 480 else "claim_or_continue")


def expand(previous, contract):
    updated = deepcopy(contract)
    for key in ("acceptance", "tests", "rollback_conditions", "reserved_decisions"):
        if key in previous and isinstance(updated.get(key, []), list):
            updated[key] = previous[key] + [x for x in updated.get(key, []) if x not in previous[key]]
    paths = updated.get("relevant_paths")
    evidence = updated.get("dependency_evidence", {})
    if isinstance(paths, list) and isinstance(evidence, dict):
        for item in evidence.values():
            path = item.get("path") if isinstance(item, dict) else None
            if (safe_path(path) and not any(c in path for c in "*?[]") and path not in paths
                    and all(isinstance(x, str) for x in paths) and matches(path, paths)):
                paths.append(path)
    return updated


def verify_inputs(task, lease, contract, policy, base, read_file):
    previous = task.get("contract") or {}
    require(contract["issue"] == task["number"] and contract["base_sha"] == base, "任务或正式版本不匹配")
    require(contract["version"] == previous.get("version", 0) + 1, "版本需要递增一次")
    require(set(task["blockers"]).issubset(contract["dependencies"]), "执行说明漏掉实际依赖")
    require(task["number"] not in contract["dependencies"], "任务不能依赖自己")
    return revision_metadata(previous, contract, lease, policy, read_file)


def correction(history, claim, payload):
    key = "input:" + claim["key"] + ":"
    attempts = {e["key"] for e in history if e.get("event") in {"input_rejected","run_failed"} and e.get("key","").startswith(key)}
    identity = key + digest(payload)
    require(identity not in attempts, "输入未变化，禁止重复提交")
    require(len(attempts) < 3, "两次纠正已用完")
    return identity, len(attempts)


def reject(client, policy, state, task, lease, payload, reason):
    from .development_cycle import release_task
    issue = task["number"]
    key, attempt = correction(task["events"], lease, payload)
    # 规划认领只持有上一版合同摘要，不能借用开发检查点。最终退回只写一份可恢复的失败证据。
    event = dict(event="input_rejected", issue=issue, key=key, claim_key=lease["key"],
                 run_id=client.run_id, correction=attempt, at=datetime.now(timezone.utc).isoformat(),
                 summary=reason[:200])
    if attempt >= 2:
        event.update(event="run_failed", stage="blocked", reason="blocked", changed=False,
                     contract_digest=lease.get("previous_contract_digest"), lane=client.lane,
                     summary="输入已纠正两次，仍未通过：" + reason[:200])
    client.append(event, issue)
    if attempt >= 2:
        release_task(client, policy, state, issue, "blocked")
    return dict(action="checkpoint", error="invalid_checkpoint_input", submitted=False, message=reason,
                corrections_left=2-attempt, released=attempt >= 2, **clock(client.budget))


def review_input(fields):
    """只包装已审核的版本，不查询、替换或猜测提交号。"""
    import re
    from .development_cycle import validate_review_input
    validate_review_input(fields)
    for key, size in (("head_sha",40),("base_sha",40),("contract_digest",64)):
        value = fields.get(key)
        require(isinstance(value,str) and len(value)==size and re.fullmatch("[0-9a-f]+",value),
                f"缺少原复核版本 {key}")
    return {"event":"review","review":{k:fields[k] for k in
            ("head_sha","base_sha","contract_digest","verdict","evidence")}}


if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path
    parser = argparse.ArgumentParser(description="仅将独立复核原始字段包装为检查点，不写正式事件")
    parser.add_argument("--review", required=True, type=Path)
    print(json.dumps(review_input(json.loads(parser.parse_args().review.read_text())),ensure_ascii=False))
