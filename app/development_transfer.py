"""仅由可信控制区提出交接。云端只能消费绑定真实 Actions 编号的一次授权。"""
from datetime import datetime, timedelta, timezone
import json
import time
import re

from .development_policy import DevelopmentError, digest, periods, require, timestamp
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


PROTOCOL = "github-v2"


class PendingIdentity(DevelopmentError):
    """仅元数据暂缺允许短暂重查，明确冲突停止。"""


def check_run(run, handoff, policy):
    expected = dict(event="workflow_dispatch", run_attempt=1, head_branch="main",
                    head_sha=handoff["base_sha"], path=".github/workflows/" + WORKFLOW,
                    repository=policy["repository"], display_title="digest-" + handoff["key"])
    fields = dict(run, actor=(run.get("actor") or {}).get("login"),
                  repository=(run.get("repository") or {}).get("full_name"))
    missing = []
    for name in [*expected, "actor"]:
        value = fields.get(name)
        if value is None or value == "":
            missing.append(name)
        elif name == "actor":
            require(value in policy["trusted_actors"], "工作流身份冲突：actor")
        else:
            require(value == expected[name], "工作流身份冲突：" + name)
    if missing:
        raise PendingIdentity("工作流身份待核实：" + ",".join(missing))


def unique_run(client, handoff, expected_id=None, *, allow_absent=False):
    """按交接日取完整清单，不能靠最近一页或同名标题授权。"""
    day = timestamp(handoff["at"]).astimezone(timezone.utc).date()
    path = f"repos/{client.repo}/actions/workflows/{WORKFLOW}/runs"
    data = client.api(f"{path}?branch=main&event=workflow_dispatch&created={day}&per_page=100")
    rows = data["workflow_runs"]
    require(isinstance(rows, list) and type(data.get("total_count")) is int
            and len(rows) == data["total_count"] and all(isinstance(r, dict) for r in rows),
            "交接运行清单不完整")
    matches = [r for r in rows if r.get("display_title") == "digest-" + handoff["key"]]
    if not matches:
        # 只在旧授权结束后的对账中区分“确实没有”和“标题/身份暂不可查”。
        if allow_absent and expected_id is None and all(
                re.fullmatch(r"digest-[0-9a-f]{64}", r.get("display_title") or "")
                and type(r.get("id")) is int and r["id"] > 0 for r in rows):
            require(len({r["id"] for r in rows}) == len(rows), "交接清单含重复运行")
            return None
        raise PendingIdentity("尚未查到交接运行编号")
    require(len(matches) == 1, "同一交接对应多次运行")
    row = matches[0]
    check_run(row, handoff, client.policy)
    run_id = row["id"]
    require(type(run_id) is int and run_id > 0 and expected_id in (None, run_id), "交接运行编号不符")
    created = timestamp(row["created_at"])
    require(timestamp(handoff["at"]).replace(microsecond=0) <= created < timestamp(handoff["until"]),
            "交接运行创建时间越界")
    return row


def confirm_run(client, handoff, run_id, now):
    for delay in (1, 3, None):
        try:
            run = client.api(f"repos/{client.repo}/actions/runs/{run_id}")
            check_run(run, handoff, client.policy)
            require(run["id"] == run_id, "工作流编号冲突")
            return unique_run(client, handoff, run_id)
        except PendingIdentity:
            if delay is None or (timestamp(handoff["until"]) - now()).total_seconds() <= delay + 30:
                raise
            time.sleep(delay)


def require_fresh_handoff(client, previous, result, lease, now):
    from .development_cycle import active_claim

    issue = result["issue"]
    # POST 前中断与响应丢失无法靠本地异常区分。旧授权失效后也只允许新班次接续。
    require(previous["issue"] == issue and previous["run_id"] != client.run_id
            and previous["base_sha"] == result["base_sha"]
            and previous["claim_key"] != lease["key"]
            and timestamp(previous["at"]) < timestamp(previous["until"]) <= now
            and timestamp(lease["lease_until"]) > now, "交接缺少新的有效认领")
    records = client.events()
    live = active_claim(records, issue, datetime.now(timezone.utc))
    require(live and live.get("run_id") == client.run_id
            and all(live.get(k) == lease[k] for k in ("key", "action", "contract_digest", "lease_until"))
            and not any(e.get("event") == "release_freeze" and not e.get("resolved") for e in records),
            "当前认领已失效或发布已冻结")
    require(not any(e.get("event") in {"cloud_dispatched", "cloud_accepted"}
                    and e.get("handoff") == previous["key"] for e in records),
            "已有交接回执但未查到运行，需核对")
    require(not active(records, issue, now), "已有云端交接")


def submit(client, lease, pr, result, reservation):
    events = client.events()
    issue = result["issue"]
    require(lease["action"] in {"review", "delivery"} and lease["contract_digest"] == result["contract_digest"]
            and client.run_started["trigger"] == "schedule" and client.budget.remaining() > 155,
            "需要有效定时交付认领及收尾预算")
    proof = review_key(client.events(issue), events, result)
    identity = {k:result[k] for k in ("issue","head_sha","base_sha","contract_digest")}
    identity.update(pr=pr["number"], lane=client.lane, run_id=client.run_id, review=proof,
                    claim_key=lease["key"], reservation=reservation, protocol=PROTOCOL)
    key = digest(identity)
    now = datetime.now(timezone.utc)
    existing = active(events, issue, now)
    require(len(existing) <= 1 and (not existing or existing[0]["key"] == key), "已有云端交接")
    require(not any(e.get("key") == key for e in events) or existing, "原交接已过期")
    if not existing:
        # 新认领不能抹掉上次结果不明的交接。先核实旧运行已结束，原 PR 仍未合并。
        previous = next((h for h in reversed(events) if h.get("event") == "cloud_handoff"
                         and h.get("protocol") == PROTOCOL and h.get("pr") == pr["number"]
                         and h.get("head_sha") == result["head_sha"]), None)
        if previous:
            past = unique_run(client, previous, allow_absent=True)
            if past is None:
                require_fresh_handoff(client, previous, result, lease, now)
            else:
                validate_dispatch(events, previous, past["id"])
                require(past.get("status") == "completed" and past.get("conclusion") in
                        {"failure", "cancelled", "timed_out", "skipped", "startup_failure"},
                        "上次交付尚未核清，停止重新发起")
            current = client.api(f"repos/{client.repo}/pulls/{pr['number']}")
            require(current.get("number") == pr["number"] and current.get("auto_merge") is None
                    and current.get("merged") is False and current["state"] == "open"
                    and current["base"]["ref"] == "main"
                    and current["head"]["sha"] == result["head_sha"]
                    and current["base"]["sha"] == result["base_sha"] and current["draft"] is False,
                    "原 PR 状态不明，先核对实际合并")
            now = datetime.now(timezone.utc)
        until = min(client.budget.deadline - timedelta(seconds=120), now + timedelta(minutes=15))
        if lease.get("lease_until"):
            until = min(until, timestamp(lease["lease_until"]))
        require((until-now).total_seconds() > 30, "剩余交付时间不足")
        handoff = dict(identity, event="cloud_handoff", key=key, at=now.isoformat(), until=until.isoformat())
        client.append(handoff)
    else:
        handoff = existing[0]
    endpoint = f"repos/{client.repo}/actions/workflows/{WORKFLOW}"
    run_id = None
    if not existing:
        require((timestamp(handoff["until"]) - datetime.now(timezone.utc)).total_seconds() > 30,
                "交接已接近截止，停止发起")
        try:
            reply = client.gh("api", endpoint + "/dispatches", "-H", "X-GitHub-Api-Version: 2026-03-10",
                              "--input", "-", stdin=json.dumps({"ref":"main","inputs":{"handoff":key}}))
            run_id = json.loads(reply)["workflow_run_id"]
        except RequestFailure as exc:
            if exc.category in {"permission", "authentication", "request_rejected"}:
                raise
        except (TypeError, ValueError, KeyError):
            pass  # 只查询已发生的调度，不补发
    # 这里只记录已发起。云端自行核准，桌面端此后离线不影响合并。
    if not run_id:
        try:
            run_id = unique_run(client, handoff)["id"]
        except PendingIdentity as exc:
            return dict(handoff=key, actions_run_id=None, status="unknown", reason=str(exc))
    require(type(run_id) is int and run_id > 0, "调度响应编号错误")
    receipt = dict(event="cloud_dispatched", key="dispatch:" + key, issue=issue, run_id=client.run_id,
                   actions_run_id=run_id, handoff=key, at=datetime.now(timezone.utc).isoformat())
    matches = [e for e in client.events() if e.get("key") == receipt["key"]]
    if not matches:
        require(timestamp(handoff["until"]) > datetime.now(timezone.utc), "原交接已过期")
        client.append(receipt)
        return receipt
    require(len(matches) == 1 and matches[0]["actions_run_id"] == run_id, "交接结果冲突")
    return matches[0]


def recovered_cloud(client, pr, reservation, events, commit):
    """只从实际合并和可信运行补记。旧协议仍须本机回执。"""
    lines = commit["commit"]["message"].splitlines()
    rows = [h for h in events if h.get("event") == "cloud_handoff"
            and h.get("reservation") == reservation["key"]
            and timestamp(h["at"]) <= timestamp(pr["merged_at"]) <= timestamp(h["until"])
            and "Digest-Handoff: " + h["key"] in lines]
    require(len(rows) == 1 and pr["merged_by"]["login"] == "github-actions[bot]"
            and sum(line.startswith("Digest-Handoff:") for line in lines) == 1, "缺少唯一云端合并身份")
    h = rows[0]
    require(all(h[k] == reservation[k] for k in ("issue","pr","head_sha","base_sha","contract_digest")),
            "原交接与合并预留不符")
    if "protocol" not in h:
        check_recovery(pr, reservation, events)
        return None
    ids = [line.removeprefix("Digest-Run: ") for line in lines if line.startswith("Digest-Run:")]
    require(h["protocol"] == PROTOCOL and len(ids) == 1 and re.fullmatch("[1-9][0-9]*", ids[0]),
            "缺少唯一云端运行编号")
    identity = {k: h[k] for k in ("issue", "head_sha", "base_sha", "contract_digest", "pr",
                                    "lane", "run_id", "review", "claim_key", "reservation", "protocol")}
    require(digest(identity) == h["key"], "交接内容与标识不符")
    row = unique_run(client, h, int(ids[0]))
    require(timestamp(row["created_at"]) <= timestamp(pr["merged_at"]), "运行晚于合并")
    require(not row.get("updated_at") or timestamp(pr["merged_at"]) <= timestamp(row["updated_at"]),
            "合并时间不在云端运行期间")
    validate_dispatch(events, h, row["id"])
    return dict(handoff=h["key"], actions_run_id=row["id"], run_id=h["run_id"])


def validate_dispatch(events, h, run_id):
    rows = [r for r in events if r.get("event") == "cloud_dispatched" and r.get("handoff") == h["key"]]
    require(not rows or (len(rows) == 1 and rows[0]["actions_run_id"] == run_id
                         and rows[0]["run_id"] == h["run_id"] and rows[0]["issue"] == h["issue"]),
            "本机调度记录与实际运行冲突")


def check_recovery(pr, pending, events):
    rows = [e for e in events if e.get("event") == "cloud_handoff" and e.get("reservation") == pending["key"]]
    if not rows:
        return
    matches = [e for e in rows if timestamp(e["at"]) <= timestamp(pr["merged_at"]) <= timestamp(e["until"])
               and any(r.get("event") == "cloud_accepted" and r["handoff"] == e["key"] for r in events)]
    require(len(matches) == 1 and pr["merged_by"]["login"] == "github-actions[bot]",
            "缺少与云端身份、实际合并时间一致的交接，禁止记作自动交付")
