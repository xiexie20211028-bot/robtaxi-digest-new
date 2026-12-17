"""仅由可信控制区提出交接。云端只能消费绑定真实 Actions 编号的一次授权。"""
from datetime import datetime, timedelta, timezone
import json

from .development_policy import digest, periods, require, timestamp
from .development_recovery import RequestFailure

WORKFLOW = "development-merge.yml"


def review_key(history, events, result):
    keys = ("head_sha", "base_sha", "contract_digest")
    def same(row):
        return all(row.get(k) == result[k] for k in keys)
    tests = [e for e in history if e.get("event") == "checkpoint" and e.get("stage") == "tests_passed"
             and e.get("head_sha") == result["head_sha"]]
    reviews = [e for e in history if e.get("event") == "review"]
    require(tests and reviews and same(tests[-1]) and same(reviews[-1]), "缺少当前版本的测试或最新复核")
    review = reviews[-1]
    require(review.get("producer") == "codex-scheduled" and review.get("verdict") == "approve"
            and review.get("evidence") and review.get("run_id"), "最新复核没有通过")
    require(review["run_id"] not in {e.get("run_id") for e in tests}, "不得自行复核")
    def day(row):
        return periods(timestamp(row.get("_created_at") or row["at"]))[0]
    require(day(review) > day(tests[-1]), "需要隔日复核")
    for row, action in ((tests[-1], "execute"), (review, "review")):
        require(any(c.get("event") == "task_claimed" and c["key"] == row.get("claim_key")
                    and c["issue"] == result["issue"] and c.get("contract_digest") == result["contract_digest"]
                    and c["action"] == action and c["run_id"] == row["run_id"]
                    and timestamp(c["at"]) <= timestamp(row["at"]) <= timestamp(c["lease_until"])
                    for c in events), "缺少对应阶段的认领证据")
        require(any(s.get("event") == "run_started" and s.get("trigger") == "schedule"
                    and s["run_id"] == row["run_id"] for s in events), "需要正式定时会话")
    return digest([tests[-1]["key"], review["key"], review["evidence"]])


def active(events, issue, now):
    return [e for e in events if e.get("event") == "cloud_handoff" and e["issue"] == issue
            and timestamp(e["until"]) > now]


def check_run(run, handoff, policy):
    require(run["event"] == "workflow_dispatch" and run["run_attempt"] == 1
            and run["head_branch"] == "main" and run["head_sha"] == handoff["base_sha"]
            and run["path"] == ".github/workflows/" + WORKFLOW
            and run["actor"]["login"] in policy["trusted_actors"]
            and run["repository"]["full_name"] == policy["repository"]
            and run["display_title"] == "digest-" + handoff["key"], "无法核实工作流身份")


def submit(client, lease, pr, result, reservation):
    events = client.events()
    issue = result["issue"]
    now = datetime.now(timezone.utc)
    require(lease["action"] in {"review", "delivery"} and lease["contract_digest"] == result["contract_digest"]
            and client.run_started["trigger"] == "schedule" and client.budget.remaining() > 155,
            "需要有效定时交付认领及收尾预算")
    proof = review_key(client.events(issue), events, result)
    identity = {k:result[k] for k in ("issue","head_sha","base_sha","contract_digest")}
    identity.update(pr=pr["number"], lane=client.lane, run_id=client.run_id, review=proof,
                    claim_key=lease["key"], reservation=reservation)
    key = digest(identity)
    existing = active(events, issue, now)
    require(len(existing) <= 1 and (not existing or existing[0]["key"] == key), "已有云端交接")
    require(not any(e.get("key") == key for e in events) or existing, "原交接已过期")
    if not existing:
        until = min(client.budget.deadline - timedelta(seconds=120), now + timedelta(minutes=15))
        handoff = dict(identity, event="cloud_handoff", key=key, at=now.isoformat(), until=until.isoformat())
        client.append(handoff)
    else:
        handoff = existing[0]
    endpoint = f"repos/{client.repo}/actions/workflows/{WORKFLOW}"
    run_id = None
    if not existing:
        try:
            reply = client.gh("api", endpoint + "/dispatches", "-H", "X-GitHub-Api-Version: 2026-03-10",
                              "--input", "-", stdin=json.dumps({"ref":"main","inputs":{"handoff":key}}))
            run_id = json.loads(reply)["workflow_run_id"]
        except (RequestFailure, ValueError, KeyError):
            pass  # 只查询已发生的调度，不补发
    if not run_id:
        rows = client.api(endpoint + "/runs?branch=main&event=workflow_dispatch&per_page=50")["workflow_runs"]
        found = [r["id"] for r in rows if r.get("display_title") == "digest-" + key]
        require(len(found) == 1, "工作流未确认接收，保留交接编号，禁止重复触发")
        run_id = found[0]
    run = client.api(f"repos/{client.repo}/actions/runs/{run_id}")
    check_run(run, handoff, client.policy)
    require(run["id"] == run_id and timestamp(handoff["until"]) > datetime.now(timezone.utc), "原交接已过期")
    receipt = dict(event="cloud_accepted", key="accepted:" + key, issue=issue, run_id=client.run_id,
                   actions_run_id=run_id, handoff=key, at=datetime.now(timezone.utc).isoformat())
    matches = [e for e in client.events() if e.get("key") == receipt["key"]]
    if not matches:
        client.append(receipt)
    else:
        require(len(matches) == 1 and matches[0]["actions_run_id"] == run_id, "交接结果冲突")
    return receipt


def check_recovery(pr, pending, events):
    rows = [e for e in events if e.get("event") == "cloud_handoff" and e.get("reservation") == pending["key"]]
    if not rows:
        return
    matches = [e for e in rows if timestamp(e["at"]) <= timestamp(pr["merged_at"]) <= timestamp(e["until"])
               and any(r.get("event") == "cloud_accepted" and r["handoff"] == e["key"] for r in events)]
    require(len(matches) == 1 and pr["merged_by"]["login"] == "github-actions[bot]",
            "缺少与云端身份、实际合并时间一致的交接，禁止记作自动交付")
