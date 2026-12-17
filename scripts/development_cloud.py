"""正式 main 的只读交接检查。只读候选 Git 对象，不检出候选代码。"""
import json
import os
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone, timedelta

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.development_budget import impact_from_diff, require_independent, daily_seconds
from app.development_cycle import load_policy
from app.development_policy import require, timestamp
from app.development_project_gate import is_ready_gate_check
from app.development_recovery import latest_required_checks
from app.development_runtime import GitHub, run
from app.development_transfer import check_run, review_key
from scripts.validate_development_delivery import github_gate


def strict(rules):
    checks = {(c["context"], c.get("integration_id")) for r in rules
              if r["type"] == "required_status_checks" and r["parameters"].get("strict_required_status_checks_policy") is True
              for c in r["parameters"]["required_status_checks"]}
    require({("validate", 15368), ("project-task-gate", 15368)} <= checks, "缺少主分支严格同步和两项必要检查")


def authority(events, key, run_id, now):
    def one(kind, **attrs):
        rows = [r for r in events if r.get("event") == kind and all(r.get(k) == v for k,v in attrs.items())]
        require(len(rows) == 1, "交接身份不唯一或缺失：" + kind)
        return rows[0]
    h = one("cloud_handoff", key=key)
    start = one("run_started", run_id=h["run_id"], lane=h["lane"], trigger="schedule")
    lease = one("task_claimed", key=h["claim_key"], issue=h["issue"], run_id=h["run_id"],
                contract_digest=h["contract_digest"])
    require(lease["action"] in {"review","delivery"} and h["lane"] in {"fault","product"}, "交付认领无效")
    stop = timestamp(h["until"])
    require(timestamp(start["at"]) <= timestamp(lease["at"]) <= timestamp(h["at"]) <= now < stop
            <= min(timestamp(start["deadline"]) - timedelta(seconds=120), timestamp(lease["lease_until"]),
                   timestamp(h["at"]) + timedelta(minutes=15)), "交接超时或越权")
    require(not any(e["event"] == "release_freeze" and not e.get("resolved") for e in events), "发布冻结")
    reservation = one("reserve", key=h["reservation"], issue=h["issue"],
                      pr=h["pr"], head_sha=h["head_sha"], base_sha=h["base_sha"], contract_digest=h["contract_digest"])
    require(reservation["kind"] == "merge", "缺少交付预留")
    receipts = [r for r in events if r["event"] == "cloud_accepted" and r["handoff"] == key]
    if receipts:
        require(len(receipts) == 1 and receipts[0]["actions_run_id"] == run_id
                and receipts[0]["run_id"] == h["run_id"], "工作流编号不符")
    return h, reservation, bool(receipts)


def passing(client, h):
    sha = h["head_sha"]
    response = client.api(f"repos/{client.repo}/commits/{sha}/check-runs?per_page=100&filter=all")
    rows = response["check_runs"]
    require(len(rows) == response["total_count"], "检查列表不完整")
    latest = latest_required_checks([r for r in rows if r.get("head_sha") == sha],
                                    ["project-task-gate", "validate"])
    if len(latest) != 2 or not all(r.get("status") == "completed" and r.get("conclusion") == "success"
                                   and r["app"]["id"] == 15368 for r in latest.values()):
        return False
    return is_ready_gate_check(client, latest["project-task-gate"], h["pr"], sha, h["base_sha"])


def validate(client, h, events, reservation, pr):
    base, head = h["base_sha"], h["head_sha"]
    require(pr["state"] == "open" and not pr["draft"] and not pr["merged"] and not pr.get("auto_merge")
            and pr["head"]["ref"] == client.policy["branch_prefix"] + str(h["issue"])
            and pr["head"]["sha"] == head and pr["base"]["sha"] == base
            and pr.get("mergeable_state") == "clean" and client.main_sha() == base, "PR 或基线不再可交付")
    require(run(["git","merge-base",base,head], cwd=ROOT).strip() == base, "分支未同步")
    client.lane = h["lane"]
    result = github_gate(client, client.policy, pr, base, head)
    require(result["issue"] == h["issue"] and result["contract_digest"] == h["contract_digest"]
            and review_key(client.events(h["issue"]), events, result) == h["review"], "交接复核已失效")
    def sources(sha):
        return json.loads(run(["git","show",sha + ":sources.json"],cwd=ROOT)) if "sources.json" in result["paths"] else None
    impact = impact_from_diff(result["paths"], before=sources(base), after=sources(head), split_outputs=True)
    require(impact == reservation["impact_keys"], "交付影响已变化")
    require_independent(impact, events, h["issue"])


def execute(client, key, run_id, base, receipt):
    require(client.policy["mode"] == "active"
            and client.policy["split_dispatch"] and re.fullmatch("[0-9a-f]{64}", key), "尚未授权云端交付")
    prefix = "repos/" + client.repo
    now = lambda: datetime.now(timezone.utc)
    events = client.events()
    h, reserve, accepted = authority(events, key, run_id, now())
    require(base == h["base_sha"] == client.main_sha() == run(["git","rev-parse","HEAD"],cwd=ROOT).strip(),
            "工作流必须来自已审核 main")
    workflow = client.api(f"{prefix}/actions/runs/{run_id}")
    check_run(workflow, h, client.policy)
    require(workflow["id"] == run_id and os.environ["GITHUB_RUN_ATTEMPT"] == "1", "禁止重跑交接")
    endpoint = f"{prefix}/pulls/{h['pr']}"
    receipt.update(pr=h["pr"], issue=h["issue"], head_sha=h["head_sha"], base_sha=base, stage="waiting")
    while now() < timestamp(h["until"]):
        if accepted and passing(client, h):
            break
        time.sleep(min(15, max(0, (timestamp(h["until"])-now()).total_seconds())))
        if not accepted:
            _, _, accepted = authority(client.events(), key, run_id, now())
    require(accepted and now() < timestamp(h["until"]), "交接未确认或等待超时")
    require(re.fullmatch("[a-f0-9]{40}", h["head_sha"]), "无效提交")
    run(["git","-c","credential.helper=!gh auth git-credential","fetch","--no-tags","origin",h["head_sha"]], cwd=ROOT)
    events = client.events()
    strict(client.paginate(prefix + "/rules/branches/main?per_page=100"))
    reader = client
    if h["lane"] == "product":
        require(os.environ.get("PROJECT_READ"), "未配置现有总盘只读身份")
        class ProjectReader(GitHub):
            def gh_read(self, *args, stdin=None):
                return run(["gh", *args], stdin=stdin, env={"PATH":os.environ["PATH"],
                           "GH_TOKEN":os.environ["PROJECT_READ"]})
        reader = ProjectReader(client.policy)
    validate(reader, h, events, reserve, client.api(endpoint))
    require(passing(client, h), "最新检查未通过")
    events = client.events()
    require(authority(events, key, run_id, now()) == (h, reserve, True), "交接发生变化")
    require(daily_seconds(events, now()) <= client.policy["daily_runtime_seconds"]
            and client.main_sha() == base, "正式版本或预算已变化")
    require((timestamp(h["until"])-now()).total_seconds() > 30, "交接剩余时间不足")
    receipt.update(stage="readonly_passed", checked_at=now().isoformat(), merged=False)


if __name__ == "__main__":
    key = os.environ["HANDOFF"]
    run_id = int(os.environ["GITHUB_RUN_ID"])
    receipt = dict(handoff=key, actions_run_id=run_id, stage="checking")
    try:
        execute(GitHub(load_policy()),key,run_id,os.environ["GITHUB_SHA"],receipt)
    finally:
        Path(os.environ["RUNNER_TEMP"],"delivery.json").write_text(json.dumps(receipt))
