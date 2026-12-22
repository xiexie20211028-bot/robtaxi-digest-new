"""正式 main 的限时交接和合并。只读候选 Git 对象，不检出候选代码。"""
import json
import os
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone, timedelta

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.development_budget import impact_from_diff, require_independent, daily_seconds, scheduled_window, superseded_deliveries
from app.development_cycle import load_policy
from app.development_policy import DevelopmentError, digest, require, timestamp
from app.development_project_gate import is_ready_gate_check
from app.development_recovery import latest_required_checks
from app.development_runtime import GitHub, run
from app.development_transfer import PROTOCOL, check_run, confirm_run, review_key, validate_dispatch
from scripts.validate_development_delivery import github_gate
from scripts.validate_project_task import primary_task_reference_from_pr_body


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


def bind_handoff(h, reservation, events, key):
    identity = {k: h[k] for k in ("issue", "head_sha", "base_sha", "contract_digest", "pr",
                                   "lane", "run_id", "review", "claim_key", "reservation")}
    if "protocol" in h:
        require(h["protocol"] == PROTOCOL, "未知交接协议")
        identity["protocol"] = PROTOCOL
    require(digest(identity) == key, "交接标识与正式内容不一致")
    require(all(re.fullmatch("[0-9a-f]{40}", h[k]) for k in ("base_sha", "head_sha"))
            and type(h["pr"]) is int and h["pr"] > 0 and type(h["issue"]) is int and h["issue"] > 0,
            "交接版本或任务编号无效")
    start = next(e for e in events if e["event"] == "run_started" and e["run_id"] == h["run_id"])
    began = timestamp(start["at"])
    slot, seconds = scheduled_window(began, h["lane"])
    require(slot and start.get("slot") == slot and start.get("owner") == h["run_id"]
            and timestamp(start["deadline"]) <= began + timedelta(seconds=seconds), "原定时窗口无效")
    require(timestamp(reservation["at"]) <= timestamp(h["at"])
            and reservation["key"] == f"merge:{reservation['day']}:{h['pr']}:{h['head_sha']}",
            "交付预留不匹配")
    require(not any(e["event"] == "run_expired" and e.get("run_id") == h["run_id"] for e in events),
            "原运行已过期")
    require(not any(e["event"] == "cloud_handoff" and e["issue"] == h["issue"]
                    and e["key"] != key and timestamp(e["until"]) > timestamp(h["at"])
                    for e in events), "交接占用冲突")


def validated_build(client, check, h):
    match = re.fullmatch(rf"https://github\.com/{re.escape(client.repo)}/actions/runs/(\d+)/job/{check['id']}",
                         check.get("details_url", ""))
    if not match:
        return False
    build = client.api(f"repos/{client.repo}/actions/runs/{match[1]}")
    return (build.get("path") == ".github/workflows/robtaxi-pr-checks.yml"
            and build.get("event") == "pull_request"
            and all(build.get(k, {}).get("full_name") == client.repo for k in ("repository", "head_repository"))
            and build.get("head_sha") == h["head_sha"]
            and any(p["number"] == h["pr"] and p["head"]["sha"] == h["head_sha"]
                    and p["base"]["sha"] == h["base_sha"] and p["base"]["ref"] == "main"
                    for p in build.get("pull_requests", [])))


def merge_once(client, h, receipt, now):
    """唯一写入口。无论响应如何，只读取正式结果，不在当前交接重发。"""
    endpoint = f"repos/{client.repo}/pulls/{h['pr']}"
    current = client.api(endpoint)
    require(current["number"] == h["pr"] and current["head"]["sha"] == h["head_sha"]
            and current["head"]["repo"]["full_name"] == client.repo
            and current["head"]["ref"] == client.policy["branch_prefix"] + str(h["issue"])
            and current["base"]["ref"] == "main" and current["base"]["sha"] == h["base_sha"]
            and current["state"] == "open" and not current["merged"] and not current["draft"]
            and not current.get("auto_merge") and current.get("mergeable_state") == "clean"
            and current.get("mergeable") is True, "合并前 PR 状态已变化")
    require(primary_task_reference_from_pr_body(current["body"])[0] == h["issue"], "任务引用已变化")
    start = now()
    require((timestamp(h["until"]) - start).total_seconds() > 30, "交接剩余时间不足")
    receipt.update(stage="attempt", attempted_at=start.isoformat(), merged=None)
    message = f"Refs #{h['issue']}\n\nDigest-Handoff: {h['key']}"
    if h.get("protocol") == PROTOCOL:
        message += f"\nDigest-Run: {receipt['actions_run_id']}"
    try:
        run(["gh", "api", "--method", "PUT", endpoint + "/merge", "--input", "-"],
            stdin=json.dumps({"sha": h["head_sha"], "merge_method": "squash",
                              "commit_title": f"自动交付任务 #{h['issue']} (#{h['pr']})",
                              "commit_message": message}),
            timeout=25, env={"PATH": os.environ["PATH"], "GH_TOKEN": os.environ["GH_TOKEN"]})
    except (DevelopmentError, OSError):
        receipt["response_lost_or_rejected"] = True
    receipt["stage"] = "unknown"
    merged = client.api(endpoint)
    require(merged.get("merged") is True and merged["head"]["sha"] == h["head_sha"]
            and merged["base"]["ref"] == "main" and merged["merged_by"]["login"] == "github-actions[bot]"
            and re.fullmatch("[0-9a-f]{40}", merged["merge_commit_sha"])
            and timestamp(h["at"]) <= timestamp(merged["merged_at"]) <= timestamp(h["until"]),
            "云端合并未核实，下轮只从正式 PR 对账")
    receipt.update(stage="merged", merged=True, merge_sha=merged["merge_commit_sha"], at=merged["merged_at"])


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
    return (is_ready_gate_check(client, latest["project-task-gate"], h["pr"], sha, h["base_sha"])
            and validated_build(client, latest["validate"], h))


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
    require(superseded_deliveries(events, h["issue"], result["production"]) == reservation["supersedes_tokens"],
            "原交付修复链已变化")


def execute(client, key, run_id, base, receipt):
    require(client.policy.get("cloud_merge") is True and client.policy["mode"] == "active"
            and client.policy["split_dispatch"] and re.fullmatch("[0-9a-f]{64}", key), "尚未授权云端交付")
    prefix = "repos/" + client.repo
    now = lambda: datetime.now(timezone.utc)
    events = client.events()
    h, reserve, accepted = authority(events, key, run_id, now())
    bind_handoff(h, reserve, events, key)
    require(base == h["base_sha"] == client.main_sha() == run(["git","rev-parse","HEAD"],cwd=ROOT).strip(),
            "工作流必须来自已审核 main")
    require(os.environ["GITHUB_RUN_ATTEMPT"] == "1"
            and os.environ["GITHUB_REF"] == "refs/heads/main" and os.environ["GITHUB_EVENT_NAME"] == "workflow_dispatch"
            and os.environ["GITHUB_REPOSITORY"] == client.repo, "禁止重跑交接或从其他入口发起")
    endpoint = f"{prefix}/pulls/{h['pr']}"
    independent = h.get("protocol") == PROTOCOL
    if independent:
        validate_dispatch(events, h, run_id)
        confirm_run(client, h, run_id, now)
    else:
        workflow = client.api(f"{prefix}/actions/runs/{run_id}")
        check_run(workflow, h, client.policy)
        require(workflow["id"] == run_id and accepted, "旧版交接缺少本机确认")
    require(now() < timestamp(h["until"]), "交接已过期")
    receipt.update(pr=h["pr"], issue=h["issue"], head_sha=h["head_sha"], base_sha=base,
                   actions_run_id=run_id, accepted_at=now().isoformat(), stage="waiting_checks")
    while now() < timestamp(h["until"]):
        if passing(client, h):
            break
        time.sleep(min(15, max(0, (timestamp(h["until"])-now()).total_seconds())))
    require(now() < timestamp(h["until"]), "检查等待超时")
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
    require(passing(client, h), "最新检查未通过")
    validate(reader, h, events, reserve, client.api(endpoint))
    events = client.events()
    require(authority(events, key, run_id, now()) == (h, reserve, accepted), "交接发生变化")
    if independent:
        validate_dispatch(events, h, run_id)
        confirm_run(client, h, run_id, now)
    require(daily_seconds(events, now()) <= client.policy["daily_runtime_seconds"]
            and client.main_sha() == base, "正式版本或预算已变化")
    bind_handoff(h, reserve, events, key)
    require_independent(reserve["impact_keys"], events, h["issue"])
    strict(client.paginate(prefix + "/rules/branches/main?per_page=100"))
    require(passing(client, h), "写入前必要检查不再通过")
    merge_once(client, h, receipt, now)


if __name__ == "__main__":
    key = os.environ["HANDOFF"]
    run_id = int(os.environ["GITHUB_RUN_ID"])
    receipt = dict(handoff=key, actions_run_id=run_id, stage="checking")
    try:
        execute(GitHub(load_policy()),key,run_id,os.environ["GITHUB_SHA"],receipt)
    except DevelopmentError as exc:
        # 归档固定诊断，不能把凭据、外部响应或完整命令复制到产物。
        reason = str(exc)
        receipt["error"] = reason if reason.startswith(("工作流身份", "交接运行", "同一交接", "尚未查到")) else "交付未确认，核对运行日志"
        if "attempted_at" not in receipt:
            receipt["stage"] = "rejected"
        raise
    finally:
        Path(os.environ["RUNNER_TEMP"],"delivery.json").write_text(json.dumps(receipt))
