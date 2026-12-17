"""v3每日累计预算与交付影响；所有权限仍从可信策略及实际差异推导。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from .development_policy import require, timestamp, digest, production_status
from .health_evidence import FETCH_COUNT_SOURCES

BEIJING = timezone(timedelta(hours=8))
ONE_OFF_TEST_START = datetime(2026, 11, 11, 16, 0, tzinfo=BEIJING)


def budgeted(policy: dict) -> bool:
    return policy.get("schema_version") == "robtaxi-autonomy-policy-v3"


def queue_entry_verified(queue: dict, entry: dict) -> bool:
    if queue.get("complete") is True:
        return queue.get("global_state_valid") is not False  # 兼容旧的全部成功记录。
    return (queue.get("schema_version") == "robtaxi-health-queue-v2" and queue.get("global_state_valid") is True
            and entry.get("observation_saved") is True
            and any(i.get("incident_key") == entry.get("incident_key") and i.get("status") == "synced"
                    and str(i.get("production_run_id")) == str(queue.get("production_run_id"))
                    for i in queue.get("item_results", [])))


def require_health_independent(impact: list[str], events: list[dict]) -> None:
    queues = [e for e in events if e.get("event") == "health_queue_updated"]
    latest = max(queues, key=lambda e: (int(e.get("production_run_id", 0)), int(e.get("attempt", 1)), e.get("at", "")), default={})
    blocked = {i.get("source_id") for i in latest.get("blocked_incidents", []) if i.get("source_id")}
    require(not blocked or not impact or ("shared:production" not in impact
            and not {f"source:{s}" for s in blocked}.intersection(impact)),
            "实际交付影响到记录阻塞的来源或共享链路，等待相关证据修复")


def verifier_for_task(policy: dict, issue: int, events: list[dict], contract: dict | None = None) -> dict:
    """固定任务和正式来源绑定优先，普通需求只能使用主分支内置的验收方法。"""
    explicit = policy.get("production_verifiers", {}).get(str(issue))
    if explicit:
        return explicit
    if not budgeted(policy):
        return {}
    for event in reversed(events) if policy.get("automatic_source_verifiers") is True else ():
        binding = event.get("binding", {})
        if event.get("event") != "source_verifier_bound" or binding.get("issue") != issue:
            continue
        if (event.get("key") != f"source-verifier:{digest(binding)}" or binding.get("kind") != "source"
                or binding.get("name") != "source_health_v1" or not binding.get("source_id")
                or type(binding.get("required_runs")) is not int or binding["required_runs"] < 2):
            continue
        queue = next((e for e in events if e.get("event") == "health_queue_updated" and e.get("key") == event.get("health_queue_key")), {})
        linked = any(r.get("issue") == issue and r.get("source_id") == binding["source_id"]
                     and r.get("incident_key") == binding.get("incident_key") and r.get("actionable")
                     and queue_entry_verified(queue, r) for r in queue.get("entries", []))
        if linked and str(queue.get("production_run_id")) == str(event.get("production_run_id")):
            return {k: binding[k] for k in ("name", "kind", "source_id", "required_runs")}
    if contract and policy.get("split_dispatch") is True and issue not in FETCH_COUNT_SOURCES:
        from .development_product import product_binding
        return product_binding(contract, issue)
    return {}


def daily_seconds(events: list[dict], now: datetime, *, active_run_id: str | None = None) -> float:
    day = now.astimezone(BEIJING).replace(hour=0, minute=0, second=0, microsecond=0)
    finish = day + timedelta(days=1)
    starts, ends = {}, {}
    for event in events:
        run = event.get("run_id")
        if event.get("event") == "run_started":
            require(bool(run), "预算记录缺少run-id")
            require(run not in starts or starts[run] == event, "重复运行预算记录冲突")
            starts[run] = event
        elif event.get("event") == "run_finished":
            at = timestamp(event["at"])
            require(run not in ends or ends[run] == at, "运行结束时间冲突")
            ends[run] = at
    # 同一轮本地与云端重叠时间只计一次。结果未知时预留至交接截止。
    for transfer in events:
        if transfer.get("event") == "cloud_handoff" and transfer["run_id"] in ends:
            owner = transfer["run_id"]
            require(owner in starts and timestamp(transfer["until"]) <= timestamp(starts[owner]["deadline"]),
                    "云端不能延长原班次")
            ends[owner] = max(ends[owner], timestamp(transfer["until"]))
    used = 0.0
    for run, event in starts.items():
        start, deadline = timestamp(event["at"]), timestamp(event["deadline"])
        require(start < deadline <= start + timedelta(seconds=5400), "运行预算记录越界")
        stop = min(ends.get(run, deadline), deadline)
        if run == active_run_id and run not in ends:
            stop = min(stop, now)
        require(stop >= start, "结束事件早于开始")
        # 未结束的中断按已预留截止计费，不能换ID收回未知消耗。
        used += max(0.0, (min(stop, finish) - max(start, day)).total_seconds())
    return used


def remaining_seconds(events: list[dict], policy: dict, now: datetime, *, active_run_id: str | None = None) -> float:
    return max(0.0, policy.get("daily_runtime_seconds", 5400) - daily_seconds(events, now, active_run_id=active_run_id))


SLOTS = {"fault": ((9, 30, 25), (21, 30, 25)), "product": ((11, 0, 40),)}


def scheduled_window(now: datetime, lane: str) -> tuple[str, float]:
    """固定场次截止，晚到或同场补跑只能使用剩余时间。"""
    local = now.astimezone(BEIJING)
    for hour, minute, minutes in SLOTS[lane]:
        start = local.replace(hour=hour, minute=minute, second=0, microsecond=0)
        end = start + timedelta(minutes=minutes)
        if start <= local < end:
            return start.strftime("%H:%M"), (end - local).total_seconds()
    return "", 0.0


def scheduled_start_delay(now: datetime, lane: str | None = None) -> float:
    local = now.astimezone(BEIJING)
    if lane:
        for hour, minute, _ in SLOTS[lane]:
            opening = local.replace(hour=hour, minute=minute, second=0, microsecond=0)
            delay = (opening - local).total_seconds()
            if 0 < delay <= 120:
                return delay
        return 0.0
    opening = local.replace(hour=10, minute=30, second=0, microsecond=0)
    return max(0.0, (opening - local).total_seconds())


def window_seconds(now: datetime) -> float:
    local = now.astimezone(BEIJING)
    start = local.replace(hour=10, minute=30, second=0, microsecond=0)
    end = start.replace(hour=12, minute=0)
    return (end - local).total_seconds() if start <= local < end else 0.0


def one_off_test_seconds(now: datetime, events: list[dict]) -> float:
    """#169 单次批准。正式启动留存后不能换 run-id 再使用。"""
    require(not any(e.get("event") == "run_started" and e.get("one_off_test_at") == ONE_OFF_TEST_START.isoformat()
                    for e in events), "此次临时测试已登记过")
    end = ONE_OFF_TEST_START + timedelta(minutes=30)
    require(ONE_OFF_TEST_START <= now < end, "临时测试仅在北京时间 2026-11-11 16:00 至 16:30 前开放")
    return (end - now).total_seconds()


def impact_from_diff(paths: list[str], *, before: dict | None = None, after: dict | None = None,
                     split_outputs: bool = False) -> list[str]:
    """只有检查过实际source差异才可判定两个来源交付独立。"""
    require(bool(paths), "交付缺少实际改动")
    operational = [p for p in paths if not p.startswith(("tests/", "docs/")) and not p.endswith(".md")]
    if not operational:
        return []
    # 展示和通知共用选稿及发布结果，彼此有冲突，但不修改采集来源。
    # 历史登记沿用原来的影响范围，避免重新解释既有验收记录。
    if split_outputs and set(operational) <= {"app/render.py", "app/notify_feishu.py", "app/notify_wecom.py"}:
        return ["output:digest"]
    if operational == ["sources.json"] and before is not None and after is not None:
        common_before = {k: v for k, v in before.items() if k != "sources"}
        common_after = {k: v for k, v in after.items() if k != "sources"}
        if common_before == common_after:
            old = {s["id"]: s for s in before.get("sources", [])}
            new = {s["id"]: s for s in after.get("sources", [])}
            changed = [s for s in old.keys() | new.keys() if old.get(s) != new.get(s)]
            if len(changed) == 1 and old.keys() == new.keys():
                return [f"source:{changed[0]}"]
    return ["shared:production"]


def conflicts(first: list[str] | None, second: list[str] | None) -> bool:
    if first is None or second is None:
        return True
    if not first or not second:
        return False
    return "shared:production" in first or "shared:production" in second or bool(set(first) & set(second))


def pending_deliveries(events: list[dict], *, include_no_observation: bool = False) -> list[dict]:
    # 历史登记也占用影响门禁；未重建实际差异时按未知范围保守处理。
    events = [*events, *({"event": "delivery", "issue": e["issue"],
                         "merge_sha": e["facts"]["merge_sha"], "production": e["facts"]["production"],
                         "impact_keys": e["facts"].get("impact_keys"), "adoption_key": e["key"],
                         "remaining_issue": e["facts"].get("remaining_issue") if e["facts"].get("remaining_scope") else None}
                        for e in current_adoptions(events))]
    deliveries = [e for e in events if e.get("event") == "delivery"]
    verified = {delivery_token(d) for d in deliveries if any(verification_matches(d, e) for e in events)}
    while True:
        prior = set(verified)
        for event in events:
            if event.get("event") == "delivery" and delivery_token(event) in verified:
                # 只沿同一任务的正式回归链退休；不能按SHA解除其他任务或新登记。
                parents = predecessor_tokens(event, events)
                verified.update(delivery_token(d) for d in deliveries if d.get("issue") == event.get("issue")
                                and delivery_token(d) in parents)
        if verified == prior:
            break
    return [e for e in events if e.get("event") == "delivery" and delivery_token(e) not in verified
            and (include_no_observation or e.get("production", {}).get("kind") != "none")]


def current_adoptions(events: list[dict]) -> list[dict]:
    """兼容旧登记；同一交付仅保留最后一个正式修订参与门禁。"""
    result = {}
    for event in events:
        if event.get("event") == "historical_delivery_adopted":
            facts = event.get("facts", {})
            result[(event.get("issue"), facts.get("pr"), facts.get("merge_sha"))] = event
    return list(result.values())


def delivery_token(event: dict) -> str:
    return digest({k: event.get(k) for k in ("issue", "merge_sha", "contract_digest", "adoption_key")})


def fetch_receipt_status(delivery: dict, event: dict) -> str | None:
    """恢复中断操作时，仅复用绑定原交付、含实际计数的正式回执。"""
    production = delivery.get("production") or {}
    issue = delivery["issue"]
    evidence = event.get("evidence")
    if (issue not in FETCH_COUNT_SOURCES or production.get("source_id") != FETCH_COUNT_SOURCES[issue]
            or event.get("issue") != issue or event.get("merge_sha") != delivery["merge_sha"]
            or event.get("verifier") != "source_health_v1" or event.get("verifier_version") != 2
            or not isinstance(evidence, list)):
        return None
    for row in evidence:
        if (not isinstance(row, dict) or not str(row.get("id", "")).isdigit()
                or type(row.get("attempt")) is not int or row["attempt"] < 1
                or not row.get("created_at") or not row.get("commit_sha")
                or (row.get("artifacts_complete") and not row.get("report_sha256"))):
            return None
    return production_status({"issue": issue, "production": production}, delivery["merge_sha"], evidence)


def verification_matches(delivery: dict, event: dict) -> bool:
    if event.get("issue") != delivery.get("issue") or not delivery.get("issue") or event.get("merge_sha") != delivery.get("merge_sha"):
        return False
    if delivery.get("issue") in FETCH_COUNT_SOURCES and fetch_receipt_status(delivery, event) != "complete":
        return False
    if delivery.get("production", {}).get("assertions") is not None:
        from .development_product import product_receipt_matches
        if not product_receipt_matches(delivery, event):
            return False
    if delivery.get("adoption_key"):
        return (event.get("event") == "historical_production_verified"
                and event.get("adoption_key") == delivery["adoption_key"])
    return (event.get("event") == "production_verified"
            and event.get("contract_digest") == delivery.get("contract_digest"))


def failure_matches(prior: dict, event: dict) -> bool:
    if event.get("issue") != prior.get("issue") or event.get("merge_sha") != prior.get("merge_sha"):
        return False
    if prior.get("production") and prior.get("issue") in FETCH_COUNT_SOURCES and fetch_receipt_status(prior, event) != "requeue":
        return False
    if prior.get("production", {}).get("assertions") is not None:
        from .development_product import product_receipt_matches
        if not product_receipt_matches(prior, event):
            return False
    if prior.get("adoption_key"):
        return event.get("event") == "historical_production_requeue" and event.get("adoption_key") == prior["adoption_key"]
    return bool(prior.get("contract_digest") and event.get("event") == "production_requeue"
                and event.get("contract_digest") == prior["contract_digest"])


def predecessor_tokens(delivery: dict, events: list[dict]) -> set[str]:
    if "supersedes_tokens" in delivery:
        return set(delivery["supersedes_tokens"])
    shas = set(delivery.get("supersedes", []))
    if not shas:
        return set()
    # 旧回执只有 SHA。仅用当时已登记、同任务且有精确失败回执的唯一版本，禁止事后补链。
    candidates = {sha: {} for sha in shas}
    failures = []
    for row in events:
        if row.get("issue") != delivery.get("issue"):
            continue
        kind = row.get("event")
        if kind in {"historical_production_requeue", "production_requeue"}:
            failures.append(row)
            continue
        if kind == "historical_delivery_adopted":
            target = {"issue": row["issue"], "merge_sha": row["facts"]["merge_sha"], "adoption_key": row["key"]}
        elif kind == "delivery":
            if delivery_token(row) == delivery_token(delivery):
                break
            target = row
        else:
            continue
        if target["merge_sha"] in shas:
            candidates[target["merge_sha"]][delivery_token(target)] = target
    return {token for revisions in candidates.values() if len(revisions) == 1
            for token, prior in revisions.items() if any(failure_matches(prior, e) for e in failures)}


def superseded_deliveries(events: list[dict], issue: int, production: dict) -> list[str]:
    targets = [prior for prior in pending_deliveries(events) if prior["issue"] == issue]
    if not targets:
        return []
    # A 和其续修 B 同时待验收时，C 只能替代末端 B。待 C 通过后沿链退休 B、A。
    by_token = {delivery_token(d): d for d in targets}
    ancestors = {token: predecessor_tokens(d, events).intersection(by_token)
                 for token, d in by_token.items()}
    heads = set(by_token).difference(*ancestors.values())
    require(len(heads) == 1, "同一任务有多条续修链或循环，须先核对具体续修目标")
    head = heads.pop()
    visited = set()
    token = head
    while token is not None:
        require(token not in visited and len(ancestors[token]) <= 1, "续修链有循环或分叉，须先对账")
        visited.add(token)
        token = next(iter(ancestors[token]), None)
    require(visited == set(by_token), "存在未纳入同一续修链的交付，须先对账")
    prior = by_token[head]
    require(any(failure_matches(prior, event) for event in events), "续修缺少绑定原交付的失败证据")
    previous = prior["production"]
    require(all(previous.get(key) == production.get(key) for key in
                ("kind", "source_id", "mode", "verifier", "verifier_version", "assertions"))
            and production.get("required_runs", 2) >= previous.get("required_runs", 2),
            "续修不得更换原验收绑定或减少观察次数")
    return [head]


def authorized_repair(prior: dict, issue: int, events: list[dict]) -> bool:
    if prior.get("issue") == issue:
        return any(failure_matches(prior, event) for event in events)
    # 登记时核过剩余任务的身份；验收器先等该任务关闭，故这里不能反过来等待父任务验收。
    return bool(prior.get("adoption_key") and prior.get("remaining_issue") == issue)


def delivery_preview(client, task: dict, pending: list[dict], events: list[dict]) -> list[dict]:
    """计划时提示待验收交付，合并前仍按最新实际差异执行门禁。"""
    if not pending or task.get("awaiting_production") or task.get("state") != "OPEN":
        return []
    impact = None
    basis = "尚无代码差异，独立性待核实"
    pr = task.get("open_pr")
    if pr:
        # 固定提交比较，避免分页期间分支推进导致混用两个版本。
        base = pr.get("baseRefOid") or client.main_sha()
        head = pr["headRefOid"]
        comparison = client.api(f"repos/{client.repo}/compare/{base}...{head}")
        files = comparison.get("files")
        if isinstance(files, list) and 0 < len(files) < 300:
            paths = sorted({path for row in files for path in (row["filename"], row.get("previous_filename")) if path})
            before = after = None
            if "sources.json" in paths:
                import base64
                import json
                revisions = []
                for ref in (comparison["merge_base_commit"]["sha"], head):
                    blob = client.api(f"repos/{client.repo}/contents/sources.json?ref={ref}")
                    require(blob.get("encoding") == "base64", "来源快照不可核验")
                    revisions.append(json.loads(base64.b64decode(blob["content"])))
                before, after = revisions
            impact = impact_from_diff(paths, before=before, after=after,
                                      split_outputs=getattr(client, "lane", None) in {"fault", "product"})
            basis = f"PR #{pr['number']} 实际差异 {head}"
    else:
        production = (task.get("contract") or {}).get("production", {})
        source = production.get("source_id") or task.get("health_source")
        if source:
            impact = [f"source:{source}"]
            basis = "来源任务的最低影响范围，合并前核验实际差异"
    rows = []
    for prior in pending:
        if authorized_repair(prior, task["number"], events):
            continue
        if conflicts(impact, prior.get("impact_keys")):
            rows.append({"issue": prior["issue"], "merge_sha": prior.get("merge_sha"),
                         "adoption_key": prior.get("adoption_key"), "evidence_key": prior.get("adoption_key") or prior.get("key"),
                         "basis": basis,
                         "blocking": bool(pr) or impact is not None,
                         "resolution": "原交付通过绑定验收，或实际差异证明互不影响"})
    return rows


def require_independent(impact: list[str], events: list[dict], issue: int) -> None:
    require_health_independent(impact, events)
    for prior in pending_deliveries(events):
        if authorized_repair(prior, issue, events):
            continue
        require(prior.get("issue") != issue, "同任务仍未验收，须有原交付失败证据才能继续回归修复")
        require(not conflicts(impact, prior.get("impact_keys")), f"交付与#{prior.get('issue')}待验收改动相关")
