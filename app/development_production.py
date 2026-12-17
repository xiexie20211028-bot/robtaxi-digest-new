"""从正常Actions运行及原始产物验证交付；不接受模型勾选的通过结果。"""
from __future__ import annotations

import hashlib
import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from app.development_policy import DevelopmentError, digest, periods, production_status, require, timestamp, validate_contract
from app.health_evidence import FETCH_COUNT_SOURCES, fetched_items, usable_health_report, matches_production
from app.health_loop import _source_participated
from app.health_issue import build_incidents
from app.source_health import normalize_health_status
from app.health_history import required_recovery_runs
from app.development_budget import fetch_receipt_status, verifier_for_task
from app.development_product import (PROFILE_FILES, current_fault_events, fault_target_matches, product_receipt_matches,
                                     verify_product, verify_product_review)

WORKFLOW = "robtaxi-digest-pages.yml"
LEGACY_FIELDS = {"daily_pool_size", "baseline_count", "baseline_matched_count", "baseline_unmatched_count",
                 "baseline_unmatched_samples", "recall_at_20", "recall_guard_alert", "recall_guard_message"}


def pages(client, endpoint: str, field: str) -> list[dict]:
    result = []
    for page in range(1, 101):
        separator = "&" if "?" in endpoint else "?"
        data = client.api(f"{endpoint}{separator}per_page=100&page={page}")
        rows = data.get(field)
        require(isinstance(rows, list), "生产证据分页结构无效")
        result.extend(rows)
        if len(rows) < 100:
            return result
    require(False, "生产证据超出完整分页上限")


def artifact_bytes(client, run: dict, artifacts: list[dict], prefix: str, filename: str) -> tuple[bytes | None, str | None]:
    name = f"{prefix}-{run['id']}-{run['run_attempt']}"
    matches = [a for a in artifacts if a.get("name") == name and not a.get("expired")]
    if len(matches) != 1:
        return None, None
    artifact = matches[0]
    require(0 < artifact.get("size_in_bytes", 0) <= 64 * 1024 * 1024, "生产产物大小异常")
    with tempfile.TemporaryDirectory(prefix="robtaxi-evidence-") as directory:
        client.gh_read("run", "download", str(run["id"]), "--repo", client.repo, "--name", name, "--dir", directory)
        root = Path(directory).resolve()
        files = [p for p in (root.glob(filename) if prefix == "robtaxi-base" else root.rglob(filename)) if p.is_file()]
        # health产物里可能也带run_report，但指定的health_report必须唯一。
        if len(files) != 1:
            return None, None
        path = files[0]
        require(not path.is_symlink() and path.resolve().is_relative_to(root), "产物路径越界")
        require(path.stat().st_size <= 8 * 1024 * 1024, "报告过大")
        raw = path.read_bytes()
        return raw, hashlib.sha256(raw).hexdigest()


def artifact_json(client, run: dict, artifacts: list[dict], prefix: str, filename: str) -> tuple[dict | None, str | None]:
    raw, fingerprint = artifact_bytes(client, run, artifacts, prefix, filename)
    if raw is None:
        return None, None
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeDecodeError, RecursionError):
        return None, None
    return (value, fingerprint) if isinstance(value, dict) else (None, None)


def evaluate_report(name: str, contract: dict, report: dict, jobs: list[dict], health: dict | None = None,
                    *, strict_source: bool = False) -> bool | None:
    if name == "report_compat_v1":
        # 不以overall workflow结论代替任务验收；self_check可以因无关来源告警失败。
        required = {"build", "deploy", "notify"}
        latest = {}
        for job in jobs:
            key = job.get("name")
            if key not in latest or job.get("id", 0) > latest[key].get("id", 0):
                latest[key] = job
        if not required.issubset(latest) or any(latest[k].get("status") != "completed" for k in required):
            return None
        if any(latest[k].get("conclusion") != "success" for k in required):
            return False
        if not isinstance(report.get("stage_status"), dict) or not report.get("html_output"):
            return None
        return (not LEGACY_FIELDS.intersection(report)
                and report["stage_status"].get("render") == "success"
                and report["stage_status"].get("notify") == "success"
                and all(isinstance(report.get(k), dict) and report[k].get("final_status") in {"success", "already_sent"}
                        for k in ("feishu_push_status", "wecom_push_status")))
    if name == "source_health_v1":
        source = contract["production"].get("source_id")
        stats = report.get("source_stats")
        rows = [r for r in stats if isinstance(r, dict) and r.get("source_id") == source] if isinstance(stats, list) else []
        if len(rows) != 1 or not _source_participated(report, source) or not usable_health_report(health):
            return None
        if strict_source:
            count, rate = fetched_items(report, source), rows[0].get("date_parse_rate")
            if count == 0:
                return False
            if count is None or type(rate) not in (int, float) or not 0 <= rate <= 1:
                return None
            if rate < 0.90:
                return False
        count_source = FETCH_COUNT_SOURCES.get(contract.get("issue"))
        if count_source:
            count = fetched_items(report, source)
            if source != count_source or count is None:
                return None
            if count == 0:
                return False
        return (normalize_health_status(rows[0]["status"]) == "healthy"
                and not any(i.get("source_id") == source for i in build_incidents(health)))
    return None


def collect_evidence(client, policy: dict, pr: dict, contract: dict, verifier: str) -> list[dict]:
    prefix = f"repos/{policy['repository']}"
    workflow = client.api(f"{prefix}/actions/workflows/{WORKFLOW}")
    require(workflow.get("path") == f".github/workflows/{WORKFLOW}", "生产工作流身份不一致")
    runs = pages(client, f"{prefix}/actions/workflows/{workflow['id']}/runs?branch=main&event=schedule", "workflow_runs")
    evidence = []
    count_source = FETCH_COUNT_SOURCES.get(contract.get("issue"))
    strict_source = policy.get("split_dispatch") is True and verifier == "source_health_v1"
    contiguous = count_source or strict_source
    for run in sorted(runs, key=lambda r: r["created_at"]):
        completed = run.get("status") == "completed"
        if (run.get("event") != "schedule" or run.get("head_branch") != "main"
                or run.get("workflow_id") != workflow["id"] or (not completed and not contiguous)
                or timestamp(run["created_at"]) < timestamp(pr["merged_at"])):
            continue
        comparison = client.api(f"{prefix}/compare/{pr['merge_commit_sha']}...{run['head_sha']}")
        contains_merge = comparison.get("status") in {"ahead", "identical"}
        row = {"id": run["id"], "attempt": run["run_attempt"], "created_at": run["created_at"],
               "event": "schedule", "contains_merge": contains_merge, "commit_sha": run["head_sha"],
               "artifacts_complete": False, "acceptance_passed": None, "sources_executed": []}
        if contiguous or contract["production"].get("unit") == "day":
            row.update(observation_day=periods(timestamp(run["created_at"]))[0],
                       run_started_at=run.get("run_started_at"))
        if not contains_merge or not completed:
            # 本次（含重跑）尚无正式产物时，保留位置，不能跨过它凑足连续两次。
            if contiguous:
                evidence.append(row)
            continue
        artifacts = pages(client, f"{prefix}/actions/runs/{run['id']}/artifacts", "artifacts")
        report, report_digest = artifact_json(client, run, artifacts, "robtaxi-notify", "run_report.json")
        if report is None and (strict_source or (verifier in PROFILE_FILES and verifier != "feishu_v1")):
            report, report_digest = artifact_json(client, run, artifacts, "robtaxi-base", "artifacts/reports/*/run_report.json")
        if report is not None:
            jobs = pages(client, f"{prefix}/actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs", "jobs")
            health = None
            if verifier in {"source_health_v1", "health_check_v1"}:
                health, health_digest = artifact_json(client, run, artifacts, "robtaxi-health", "health_report.json")
                if (not matches_production(health, run, policy['repository'], report_digest)
                        or (health and health.get("date_bj") and "observation_day" in row
                            and health["date_bj"] != row["observation_day"])):
                    health = None
            if verifier == "health_check_v1":
                check = contract["production"]["assertions"]["check_id"]
                passed = None
                if health is not None:
                    findings = health["findings"]
                    confirmed = health.get("passed_checks")
                    if any(f.get("check_id") == check for f in findings):
                        passed = False
                    elif isinstance(confirmed, list) and check in confirmed:
                        passed = True
                row.update(check_id=check, check_passed=passed, product_file=PROFILE_FILES[verifier],
                           product_sha256=health_digest)
            elif verifier in PROFILE_FILES:
                raw, checksum = artifact_bytes(client, run, artifacts, "robtaxi-base", PROFILE_FILES[verifier])
                passed = verify_product(verifier, contract, raw, report, jobs) if raw is not None else None
                row.update(product_file=PROFILE_FILES[verifier], product_sha256=checksum)
            else:
                passed = evaluate_report(verifier, contract, report, jobs, health, strict_source=strict_source)
            if contiguous:
                source = contract["production"]["source_id"]
                row["fetched_items"] = fetched_items(report, source)
                if row["fetched_items"] is not None:
                    row["date_parse_rate"] = next(s.get("date_parse_rate") for s in report["source_stats"]
                                                  if isinstance(s, dict) and s.get("source_id") == source)
            # 只保存验收所需信源，避免长期观察重复附带全项目名单导致正式回执超限。
            target = contract["production"].get("source_id")
            stats = report.get("source_stats") if target else []
            row.update({"artifacts_complete": passed is not None, "acceptance_passed": passed,
                        "report_sha256": report_digest,
                        "sources_executed": [r["source_id"] for r in (stats if isinstance(stats, list) else [])
                                             if isinstance(r, dict) and r.get("source_id") == target
                                             and r.get("status") not in {None, "", "skipped", "not_run", "unavailable"}]})
        evidence.append(row)
    return evidence


def saved_fetch_receipt(history: list, delivery: dict) -> dict | None:
    historical = bool(delivery.get("adoption_key"))
    identity = "adoption_key" if historical else "contract_digest"
    prefix = "historical_" if historical else ""
    outcomes = {prefix + "production_verified": "complete", prefix + "production_requeue": "requeue"}
    for receipt in history:
        expected = outcomes.get(receipt.get("event"))
        if (expected and receipt.get(identity) == delivery[identity]
                and fetch_receipt_status(delivery, receipt) == expected):
            return receipt
    return None


def reconcile_historical(client, policy: dict, task: dict, event: dict, *, apply: bool, maintenance: bool = False) -> dict:
    """历史迁移沿原交付验收；不把迁移记录伪装成过去的执行合同。"""
    from app.development_history import inspect_delivery
    from app.development_cycle import set_status
    facts = event["facts"]; number = task["number"]
    actual = inspect_delivery(client, number, facts["pr"])
    require(actual["merge_sha"] == facts["merge_sha"] and actual["head_sha"] == facts["head_sha"], "历史交付登记已失效")
    if event.get("schema_version") == "robtaxi-historical-delivery-v2":
        require(actual["impact_keys"] == facts.get("impact_keys") and actual["impact_evidence"] == facts.get("impact_evidence"),
                "历史交付影响证据已失效")
    if facts.get("remaining_issue"):
        if getattr(client, "lane", None) == "fault":
            remaining = client.api(f"repos/{policy['repository']}/issues/{facts['remaining_issue']}")
            require("pull_request" not in remaining, "历史剩余工作必须关联工程单")
        else:
            remaining = client.task(facts["remaining_issue"])
        if remaining["state"].upper() != "CLOSED":
            return {"issue": number, "status": "remaining_implementation", "remaining_issue": facts["remaining_issue"]}
    production = facts["production"]; registration = verifier_for_task(policy, number, client.events())
    if not fault_target_matches(task, production):
        return {"issue": number, "status": "no_trusted_verifier"}
    name = registration.get("name")
    count_source = FETCH_COUNT_SOURCES.get(number)
    version = 2 if count_source else production.get("verifier_version", 1)
    key_suffix = ":v2" if count_source else ""
    offline = production.get("mode") == "offline_replay"
    if count_source and (offline or production.get("kind") != "source" or production.get("source_id") != count_source):
        return {"issue": number, "status": "no_trusted_verifier"}
    offline_evidence = None
    if offline:
        from .development_acceptance import binding_for, evaluate_offline
        binding = binding_for(number, production.get("verifier_version", 1))
        require(all(production.get(k) == v for k, v in binding.items()), "历史离线验收绑定不匹配")
        require(actual["tests_verified"], "原交付测试检查不可验证")
        if number == 73:
            from .development_shadow_noise import shadow_evidence
            offline_evidence = evaluate_offline(number, shadow=shadow_evidence(client, facts),
                                                version=binding["verifier_version"])
        else:
            offline_evidence = evaluate_offline(number)
        name = binding["verifier"]
    elif production["kind"] != "none" and (registration.get("kind") != production["kind"]
            or name != "source_health_v1" or registration.get("source_id") != production.get("source_id")):
        return {"issue": number, "status": "no_trusted_verifier"}
    if production["kind"] == "none":
        require(actual["tests_verified"] and not facts["remaining_scope"], "历史免生产验收缺少测试证据或仍有剩余工作")
    contract = {"issue": number, "production": {**production, "required_runs": required_recovery_runs(number, task.get("body", ""), max(int(production.get("required_runs", 2)), int(registration.get("required_runs", 2))))}}
    pr = client.api(f"repos/{policy['repository']}/pulls/{facts['pr']}")
    if task.get("reopened_at") and timestamp(pr["merged_at"]) < timestamp(task["reopened_at"]):
        return {"issue": number, "status": "awaiting_new_delivery"}
    saved = None
    if count_source:
        saved = saved_fetch_receipt(client.events(number), {"issue": number, "merge_sha": facts["merge_sha"],
                                    "production": contract["production"], "adoption_key": event["key"]})
    runs = saved["evidence"] if saved else []
    if saved is None and production["kind"] != "none" and not offline:
        runs = collect_evidence(client, policy, pr, contract, name)
    if offline:
        passed = offline_evidence["acceptance_passed"]
        status = "complete" if passed is True else "requeue" if passed is False else "observing"
    else:
        status = production_status(contract, facts["merge_sha"], runs)
    # 可登记已交付部分，但未完成实现、依赖或未经拆出的验收仍不能关闭主任务。
    if status == "complete" and (facts.get("remaining_scope") or task.get("blockers")):
        return {"issue": number, "status": "remaining_scope_or_dependency", "remaining_scope": facts.get("remaining_scope", []),
                "blockers": task.get("blockers", []), "offline_evidence": offline_evidence}
    if status == "requeue" and apply:
        client.budget.check()
        retry = {"event": "historical_production_requeue", "key": f"historical-requeue:{event['key']}{key_suffix}",
                 "issue": number, "adoption_key": event["key"], "merge_sha": facts["merge_sha"],
                 "remaining_scope": facts["remaining_scope"], "evidence": runs, "offline_evidence": offline_evidence,
                 "verifier": name, "verifier_version": version,
                 "maintenance": maintenance, "run_id": getattr(client, "run_id", None),
                 "lane": getattr(client, "lane", "legacy"),
                 "evidence_main_sha": actual["main_sha"],
                 "at": datetime.now(timezone.utc).isoformat()}
        # 延续原回执的时间和证据，避免中断后两侧各持一份不同记录。
        retry = next((e for e in client.events(number) if e.get("key") == retry["key"]), retry)
        retry = {k: v for k, v in retry.items() if not k.startswith("_")}
        for target in (number, None):
            if not any(e.get("key") == retry["key"] for e in client.events(target)):
                client.append(retry, target)
        if task["state"] == "CLOSED":
            client.gh("issue", "reopen", str(number), "--repo", policy["repository"])
        client.label(number, "planning")
        set_status(client, number, "待办")
    if status == "complete" and apply:
        client.budget.check()
        key = f"historical-verified:{event['key']}{key_suffix}"
        if not any(e.get("key") == key for e in client.events(number)):
            client.append({"event": "historical_production_verified", "key": key, "issue": number,
                           "adoption_key": event["key"], "merge_sha": facts["merge_sha"], "evidence": runs,
                           "verifier": name, "verifier_version": version,
                           "acceptance_mode": "offline_replay" if offline else "normal_production" if production["kind"] != "none" else "no_observation",
                           "offline_evidence": offline_evidence,
                           "maintenance": maintenance, "run_id": getattr(client, "run_id", None),
                           "lane": getattr(client, "lane", "legacy"),
                           "evidence_main_sha": actual["main_sha"],
                           "at": datetime.now(timezone.utc).isoformat()}, number)
        verified = next(e for e in client.events(number) if e.get("key") == key)
        if not any(e.get("key") == key for e in client.events()):
            client.append(verified)
    return {"issue": number, "status": status, "historical": True, "runs": [r["id"] for r in runs],
            "offline_evidence": offline_evidence}


def close_verified(client, policy, task):
    """故障清单仅查询开放 Issue，先写完成状态再关单，中断后仍能从开放清单恢复。"""
    from .development_cycle import set_status
    number = task["number"]
    fault = task.get("lane") == "fault"
    client.budget.check()
    if fault and task.get("status") != "已完成":
        set_status(client, number, "已完成")
    if task["state"] != "CLOSED":
        client.gh("issue", "close", str(number), "--repo", policy["repository"], "--reason", "completed")
    if not fault and task.get("status") != "已完成":
        set_status(client, number, "已完成")


def reconcile_adoptions(client, policy, task, adoptions, *, apply, maintenance=False):
    """每份交付先登记独立结论；全部当前修订都通过后才关闭工程任务。"""
    results = [reconcile_historical(client, policy, task, adoption, apply=apply, maintenance=maintenance)
               for adoption in adoptions]
    if results and all(row["status"] == "complete" for row in results):
        number = task["number"]
        _, remaining, problem = mixed_delivery_state(number, client.events(number), client.events())
        if not apply:
            # 离线预演仅投影本次已验证的登记；两侧缺失、冲突和其他交付仍须如实报告。
            passed = {e["key"] for e in adoptions}
            remaining = [r for r in remaining if r.get("adoption_key") not in passed]
        if problem or remaining:
            return [{**row, "status": "delivery_records_incomplete",
                     "reason": problem or "有效交付尚无双边验收回执"} for row in results]
        if not apply:
            return results
        close_verified(client, policy, task)
    return results


def mixed_delivery_state(number: int, local: list, control: list, preview_verified: dict | None = None):
    """分别检查任务和控制侧；任何一侧尚待验收的交付都保留。"""
    from .development_budget import current_adoptions, delivery_token, pending_deliveries

    control = [e for e in control if e.get("issue") == number]
    deliveries = [e for book in (local, control) for e in book if e.get("event") == "delivery"]
    # 旧版单交付没有正式登记键，由原有 PR/合同/生产证据路径验收。
    # 有正式登记键的现代交付即使只有一笔，也要确认两侧登记均已保存。
    if not any(e.get("key") for e in deliveries) and len({delivery_token(e) for e in deliveries}) <= 1 and not any(
            e.get("event") == "historical_delivery_adopted" for book in (local, control) for e in book):
        return {}, [], None

    def content(row):
        return {k: v for k, v in row.items() if not k.startswith("_")}

    adoptions = current_adoptions(local)
    books = [local, control]
    shared_proofs = set()
    verification_types = {"production_verified", "historical_production_verified"}
    for event_name in ("delivery", "historical_delivery_adopted", "production_verified", "historical_production_verified"):
        copies = []
        for book in books:
            rows = current_adoptions(book) if event_name == "historical_delivery_adopted" else book
            keyed = {}
            for row in rows:
                if row.get("event") != event_name:
                    continue
                key = row.get("key")
                if not key or row.get("issue") != number or (key in keyed and keyed[key] != content(row)):
                    return {}, [], "正式交付或验收身份缺失或冲突"
                keyed[key] = content(row)
            copies.append(keyed)
        left, right = copies
        if event_name in {"delivery", "historical_delivery_adopted"} and left.keys() != right.keys():
            return {}, [], "任务与控制侧的现行交付登记不完整"
        common = left.keys() & right.keys()
        if any(left[k] != right[k] for k in common):
            return {}, [], "任务与控制侧的交付或验收证据冲突"
        if event_name in verification_types:
            shared_proofs.update((event_name, key) for key in common)
    pending = {}
    for book in books:
        projected = [e for e in book if e.get("event") not in verification_types
                     or (e["event"], e.get("key")) in shared_proofs]
        if preview_verified:
            projected.append(preview_verified)
        for row in pending_deliveries(projected, include_no_observation=True):
            pending[delivery_token(row)] = row
    return {e["key"]: e for e in adoptions}, list(pending.values()), None


def reconcile_mixed_delivery(client, policy: dict, task: dict, proof: dict, local: list, control: list,
                             *, apply: bool) -> dict | None:
    """普通交付已通过时，继续核验未被它替代的历史登记。"""
    number = task["number"]
    # 调用方已核对这份回执，apply 时双方写入均已成功；dry-run 仅在内存中推演。
    adoptions, pending, problem = mixed_delivery_state(number, local, control, proof)
    if problem:
        return {"status": "delivery_records_incomplete", "reason": problem}
    if not adoptions and not pending:
        return None
    history_results = []
    for row in pending:
        key = row.get("adoption_key")
        if key in adoptions:
            if apply:
                client.budget.check()
            result = reconcile_historical(client, policy, task, adoptions[key], apply=apply)
            history_results.append({**result, "adoption_key": key})
    if apply and history_results:
        _, pending, problem = mixed_delivery_state(number, client.events(number), client.events())
        if problem:
            return {"status": "delivery_records_incomplete", "reason": problem, "historical_results": history_results}
    passed = {r["adoption_key"] for r in history_results if not apply and r["status"] == "complete"}
    remaining = [r for r in pending if r.get("adoption_key") not in passed]
    if remaining or task.get("blockers"):
        return {"status": "remaining_deliveries", "delivery_status": "complete",
                "reason": "仍有未被此次验收替代的普通交付，需按所列合并版本和原合同对账"
                          if any(not r.get("adoption_key") for r in remaining)
                          else "现行历史交付验收或其依赖尚待完成",
                "pending_deliveries": [{"merge_sha": r["merge_sha"], "adoption_key": r.get("adoption_key"),
                                        "contract_digest": r.get("contract_digest")} for r in remaining],
                "historical_results": history_results, "blockers": task.get("blockers", [])}
    return None


def reconcile_production(client, policy: dict, issue: int | None = None, *, apply: bool = False, historical_maintenance: bool = False) -> dict:
    # 延迟导入避免cycle入口与生产适配器循环依赖。
    from app.development_cycle import assert_trusted_checkout, set_status
    if apply:
        require(policy["mode"] in {"pilot", "active"}, "模拟模式不写生产验收")
        require(getattr(client, "budget", None) is not None, "验收写入需要正式运行预算")
        assert_trusted_checkout(client)
    require(not historical_maintenance or (type(issue) is int and issue != policy["control_issue"]
            and policy["mode"] in {"pilot", "active"}), "历史维护必须明确指定单个任务且使用正式策略")
    tasks = [client.task(issue)] if issue is not None else client.tasks()
    lane = getattr(client, "lane", "legacy")
    if apply and lane in {"product", "fault"}:
        from .development_intake import is_product
        tasks = [t for t in tasks if t.get("lane") == lane and (lane == "fault" or is_product(t, policy))]
        require(issue is None or bool(tasks), "禁止跨流程验收或关闭任务")
    results = []
    for task in tasks:
        number = task["number"]
        if number == policy["control_issue"] or (policy["mode"] == "pilot" and number != policy["pilot_issue"] and not historical_maintenance):
            continue
        if task.get("type") == "Epic" or task.get("status") == "已取消" or set(task.get("labels", [])).intersection(
                {policy["labels"]["human"], policy["labels"]["paused"], "robtaxi-health", "health-alert"}):
            continue
        audit_history = client.events(number)
        history = current_fault_events(task, audit_history)
        from .development_budget import current_adoptions
        adoptions = current_adoptions(history)
        if historical_maintenance:
            require(bool(adoptions), "历史维护没有正式交付登记")
            require(not any(e.get("event") == "delivery" for e in history), "历史维护不能接管通用执行交付")
            results.extend(reconcile_adoptions(client, policy, task, adoptions, apply=apply, maintenance=True))
            continue
        if task.get("status") not in {"观察中", "待验证", "已完成"} and not adoptions:
            continue
        deliveries = [e for e in history if e.get("event") == "delivery"]
        if not deliveries:
            if adoptions:
                results.extend(reconcile_adoptions(client, policy, task, adoptions, apply=apply))
            elif task.get("reopened_at"):
                results.append({"issue": number, "status": "awaiting_new_delivery"})
            continue
        delivery = deliveries[-1]
        contracts = [e["contract"] for e in history if e.get("event") == "contract"
                     and e.get("producer") in {"codex-scheduled", "codex-exec"}
                     and digest(e["contract"]) == delivery.get("contract_digest")]
        require(bool(contracts), "交付找不到绑定的正式合同")
        contract = contracts[-1]
        validate_contract(contract, number)
        if not fault_target_matches(task, contract["production"]):
            results.append({"issue": number, "status": "no_trusted_verifier"})
            continue
        control_book = client.events() if policy.get("schema_version") == "robtaxi-autonomy-policy-v3" else None
        registration = verifier_for_task(policy, number, control_book or [], contract)
        name = registration.get("name")
        count_source = FETCH_COUNT_SOURCES.get(number)
        version = 2 if count_source else 1
        no_observation = contract["production"]["kind"] == "none"
        if count_source and (contract["production"]["kind"] != "source" or contract["production"].get("source_id") != count_source):
            results.append({"issue": number, "status": "no_trusted_verifier"})
            continue
        if not no_observation and (registration.get("kind") != contract["production"]["kind"]
                or (name not in {"report_compat_v1", "source_health_v1"} and name not in PROFILE_FILES)
                or (name in PROFILE_FILES and registration.get("contract_digest") != delivery["contract_digest"])
                or (name == "report_compat_v1" and (number != 69 or contract["production"]["kind"] != "task"))
                or (name == "source_health_v1" and registration.get("source_id") != contract["production"].get("source_id"))):
            results.append({"issue": number, "status": "no_trusted_verifier"})
            continue
        pr = client.api(f"repos/{policy['repository']}/pulls/{delivery['pr']}")
        if task.get("reopened_at") and timestamp(pr["merged_at"]) < timestamp(task["reopened_at"]):
            results.append({"issue": number, "status": "awaiting_new_delivery"})
            continue
        require(pr.get("merged") and pr.get("merge_commit_sha") == delivery["merge_sha"]
                and pr["head"]["sha"] == delivery["head_sha"] and pr["base"]["ref"] == "main"
                and pr["head"]["repo"]["full_name"] == policy["repository"], "生产验收交付身份不一致")
        if name in PROFILE_FILES:
            reserved = next((e for e in control_book if e.get("event") == "reserve" and e.get("kind") == "merge"
                             and all(e.get(k) == delivery.get(k) for k in ("key", "issue", "pr", "head_sha", "contract_digest"))), {})
            try:
                require(bool(reserved.get("base_sha")) and delivery.get("production") == contract["production"],
                        "缺少原合同的合并预留")
                verify_product_review(history, contract, delivery["head_sha"], reserved["base_sha"], pr["created_at"])
            except (DevelopmentError, ValueError, KeyError) as exc:
                results.append({"issue": number, "status": "delivery_records_incomplete", "reason": str(exc)})
                continue
        acceptance = contract
        if contract["production"]["kind"] == "source":
            acceptance = {**contract, "production": {**contract["production"], "required_runs": required_recovery_runs(
                          number, task.get("body", ""), max(int(contract["production"].get("required_runs", 2)),
                          int(registration.get("required_runs", 2))))}}
        if count_source:
            saved = saved_fetch_receipt(history, {**delivery, "issue": number, "production": acceptance["production"]})
        else:
            saved = next((e for e in history if e.get("event") in {"production_verified", "production_requeue"} and e.get("issue") == number
                          and e.get("merge_sha") == delivery["merge_sha"] and e.get("contract_digest") == delivery["contract_digest"]
                          and e.get("verifier") == name and e.get("verifier_version", 1) == version), None)
        if saved and name in PROFILE_FILES:
            if not product_receipt_matches(delivery, saved):
                results.append({"issue": number, "status": "delivery_records_incomplete"})
                continue
        observation = {}
        if saved:
            status = "complete" if saved["event"] == "production_verified" else "requeue"
            evidence = saved.get("evidence", []) if count_source or name in PROFILE_FILES else []
        else:
            evidence = [] if no_observation else collect_evidence(client, policy, pr, contract, name)
            status = production_status(acceptance, delivery["merge_sha"], evidence, progress=observation)
        result = {"issue": number, "status": status, "runs": [r["id"] for r in evidence]}
        if observation and status == "observing":
            result["observation"] = dict(observation, issue=number, merge_sha=delivery["merge_sha"],
                contract_digest=delivery["contract_digest"], verifier=name, verifier_version=version,
                evidence_digest=digest(evidence))
        results.append(result)
        if status == "observing":
            continue
        event_type = "production_verified" if status == "complete" else "production_requeue"
        event_key = f"{event_type}:{number}:{delivery['merge_sha']}:{delivery['contract_digest']}"
        if count_source:
            event_key += ":v2"
        event = saved or {"event": event_type, "key": event_key,
                             "lane": getattr(client, "lane", "legacy"), "run_id": getattr(client, "run_id", None),
                             "issue": number, "merge_sha": delivery["merge_sha"], "contract_digest": delivery["contract_digest"],
                             "verifier": name, "verifier_version": version, "evidence": evidence, "at": datetime.now(timezone.utc).isoformat()}
        if not apply:
            if status == "complete":
                if control_book is None:
                    control_book = client.events()
                result.update(reconcile_mixed_delivery(client, policy, task, event, audit_history, control_book, apply=False) or {})
            continue
        client.budget.check()
        if not any(e.get("event") == event["event"] and e.get("key") == event["key"] for e in history):
            client.append(event, number)
        # 试点的验收也进入控制记录；复用原任务证据，不增加正常生产次数。
        control_book = client.events()
        control = [e for e in control_book if e.get("key") == event["key"]]
        payload = {k: v for k, v in event.items() if not k.startswith("_")}
        if control:
            require(all({k: v for k, v in e.items() if not k.startswith("_")} == payload for e in control),
                    "任务与控制记录的验收内容冲突，停止写入")
        else:
            client.append(payload)
        if status == "complete":
            remaining = reconcile_mixed_delivery(client, policy, task, event, audit_history, control_book, apply=True)
            if remaining:
                result.update(remaining)
                continue
            close_verified(client, policy, task)
        else:
            if task["state"] == "CLOSED":
                client.gh("issue", "reopen", str(number), "--repo", policy["repository"])
            client.label(number, "planning")
            set_status(client, number, "待办")
    return {"action": "verify-production", "apply": apply, "results": results}
