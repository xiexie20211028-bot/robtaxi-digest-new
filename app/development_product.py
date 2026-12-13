"""只在可信主分支解释固定的产品验收条件。合同和生产归档一律按数据读取。"""
from __future__ import annotations

import hashlib
import json
import re
from html.parser import HTMLParser

from .development_policy import DevelopmentError, digest, periods, production_status, require, timestamp, verify_review

# 字段只接受固定类型和字面值，合同不能指定路径、运行命令或回调函数。
PROFILES = {
    "health_check_v1": {"check_id"},
    "page_v1": {"page_contains", "page_tags"},
    "feishu_v1": {"message_contains"},
    "dedup_v1": {"minimum_items"},
    "filter_v1": {"keep_terms", "drop_terms"},
    "feature_v1": {"brief_fields"},
}
PROFILE_FILES = {
    "health_check_v1": "health_report.json",
    "page_v1": "site/index.html",
    "feishu_v1": "artifacts/digest/*/daily_digest.txt",
    "dedup_v1": "artifacts/digest/*/daily_digest.json",
    "filter_v1": "artifacts/filtered/*/candidate_decisions.jsonl",
    "feature_v1": "artifacts/brief/*/brief_items.jsonl",
}


def product_binding(contract: dict, issue: int) -> dict:
    production = contract.get("production", {})
    if type(issue) is not int or issue < 1 or not isinstance(production, dict):
        return {}
    name = production.get("verifier")
    checks = production.get("assertions")
    if (type(contract.get("issue")) is not int or contract.get("issue") != issue
            or production.get("kind") != "task" or production.get("source_id")
            or set(production) - {"kind", "verifier", "checks", "assertions", "required_runs"}
            or type(production.get("required_runs", 1)) is not int or production.get("required_runs", 1) < 1
            or not isinstance(name, str) or name not in PROFILES
            or not isinstance(checks, dict) or set(checks) != PROFILES[name]):
        return {}
    if name == "health_check_v1":
        if not isinstance(checks["check_id"], str) or not re.fullmatch("[a-z0-9_.-]+", checks["check_id"]):
            return {}
    elif name == "dedup_v1":
        value = checks["minimum_items"]
        if type(value) is not int or value < 2:
            return {}
    else:
        for values in checks.values():
            if (not isinstance(values, list) or not 1 <= len(values) <= 25
                    or not all(isinstance(v, str) and v.strip() and len(v) <= 200 for v in values)):
                return {}
        if name == "filter_v1" and set(checks["keep_terms"]) & set(checks["drop_terms"]):
            return {}
    return {"kind": "task", "name": name, "contract_digest": digest(contract)}


def fault_target_matches(task: dict, production: dict) -> bool:
    if task.get("lane") != "fault":
        return production.get("verifier") != "health_check_v1"
    incident = (task.get("incident_key") or "").split(":")
    if len(incident) != 3 or not incident[1]:
        return False
    if incident[0] == "source":
        return production.get("kind") == "source" and production.get("source_id") == incident[1]
    return (incident[0] == "check" and production.get("kind") == "task"
            and production.get("verifier") == "health_check_v1"
            and production.get("assertions") == {"check_id": incident[1]})


def current_fault_events(task: dict, events: list[dict]) -> list[dict]:
    """复发后仅采用本次故障的计划、测试、复核和验收。正式记录保留不变。"""
    if task.get("lane") != "fault" or not task.get("reopened_at"):
        return events
    since = timestamp(task["reopened_at"])
    return [e for e in events if (e.get("_created_at") or e.get("at"))
            and timestamp(e.get("_created_at") or e["at"]) >= since]


def product_receipt_matches(delivery: dict, receipt: dict) -> bool:
    """中断后复核原始产物指纹及连续次数，不采信只写了“通过”的事件。"""
    expected = {"production_verified": "complete", "production_requeue": "requeue"}.get(receipt.get("event"))
    contract = {"issue": delivery.get("issue"), "production": delivery.get("production", {})}
    name = product_binding(contract, contract["issue"]).get("name")
    evidence = receipt.get("evidence")
    if (not name or not expected or receipt.get("verifier") != name or receipt.get("verifier_version") != 1
            or not isinstance(evidence, list) or not evidence
            or any(not delivery.get(k) or receipt.get(k) != delivery[k] for k in ("issue", "merge_sha", "contract_digest"))):
        return False
    for row in evidence:
        if (not isinstance(row, dict) or type(row.get("id")) is not int or row["id"] <= 0
                or type(row.get("attempt")) is not int or row["attempt"] < 1 or not row.get("created_at")
                or row.get("event") != "schedule" or row.get("contains_merge") is not True or not row.get("commit_sha")):
            return False
        if name == "health_check_v1" and row.get("artifacts_complete"):
            if (row.get("check_id") != contract["production"]["assertions"]["check_id"]
                    or row.get("check_passed") is not row.get("acceptance_passed")):
                return False
        if row.get("artifacts_complete") and (type(row.get("acceptance_passed")) is not bool
                or row.get("product_file") != PROFILE_FILES[name]
                or any(not re.fullmatch("[a-f0-9]{64}", str(row.get(k))) for k in ("report_sha256", "product_sha256"))):
            return False
    try:
        return production_status(contract, delivery["merge_sha"], evidence) == expected
    except (DevelopmentError, ValueError, TypeError, AttributeError):
        return False


def verify_product_review(events: list[dict], contract: dict, head: str, base: str, created_at: str) -> None:
    """合并前和生产关闭前共用。只接受同一任务、合同、代码和合并基线上独立运行的复核。"""
    fingerprint = digest(contract)
    plans = [e for e in events if e.get("event") == "contract" and e.get("producer") in {"codex-scheduled", "codex-exec"}
             and digest(e.get("contract")) == fingerprint]
    tests = [e for e in events if e.get("event") == "checkpoint" and e.get("stage") == "tests_passed"
             and e.get("issue") == contract["issue"] and e.get("head_sha") == head and e.get("contract_digest") == fingerprint]
    reviews = [e for e in events if e.get("event") == "review"]
    require(bool(reviews), "缺少 Codex 独立复核")
    review = reviews[-1]
    verify_review(review, contract, head, base)
    require(plans and tests and review.get("run_id") and all(t.get("run_id") and t["run_id"] != review["run_id"]
            for t in tests), "缺少当前合同和提交的独立测试复核证据")
    require(timestamp(plans[-1]["_created_at"]) <= timestamp(tests[-1]["_created_at"])
            and periods(max(timestamp(tests[-1]["_created_at"]), timestamp(created_at)))[0]
            < periods(timestamp(review["_created_at"]))[0], "当前合同和测试后需要新的独立复核")


class PageContent(HTMLParser):
    def __init__(self):
        super().__init__()
        self.text = []
        self.tags = set()
        self.excluded = {"script", "style", "template", "head"}
        self.hidden = []

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        style = "".join((attributes.get("style") or "").lower().split())
        if (tag in self.excluded or "hidden" in attributes or attributes.get("aria-hidden") == "true"
                or "display:none" in style or "visibility:hidden" in style):
            if tag not in {"br", "meta", "link", "input", "hr", "img", "source"}:
                self.hidden.append(tag)
            return
        if not self.hidden:
            self.tags.add(tag)

    def handle_endtag(self, tag):
        if self.hidden and tag == self.hidden[-1]:
            self.hidden.pop()

    def handle_data(self, data):
        if not self.hidden:
            self.text.append(data)


def _message(report: dict, raw: bytes, checks: dict) -> bool | None:
    receipt = report.get("feishu_push_status")
    if not isinstance(receipt, dict) or receipt.get("final_status") == "already_sent":
        return None
    if receipt.get("final_status") == "failed":
        return False
    if (receipt.get("final_status") != "success" or not receipt.get("message_uuid")
            or receipt.get("digest_sha256") != hashlib.sha256(raw).hexdigest()):
        return None
    if receipt.get("status") == "sent_webhook":
        response = receipt.get("resp")
        if not isinstance(response, dict):
            return None
        if str(response.get("code", response.get("StatusCode"))) != "0":
            return False
    elif receipt.get("status") != "sent" or not receipt.get("message_id"):
        return None
    text = raw.decode()
    return all(value in text for value in checks["message_contains"])


def _dedup(raw: bytes, checks: dict) -> bool | None:
    body = json.loads(raw)
    if not isinstance(body, dict):
        return None
    top, other = body.get("top_items"), body.get("other_items")
    if not isinstance(top, list) or not isinstance(other, list):
        return None
    items = top + other
    if len(items) < checks["minimum_items"]:
        return None
    titles, links = set(), set()
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("title"), str):
            return None
        title = "".join(item["title"].split()).casefold()
        link = item.get("link")
        if not title or not isinstance(link, str) or not link.strip():
            return None
        if title in titles or link.strip() in links:
            return False
        titles.add(title)
        links.add(link.strip())
    return True


def _decisions(rows: list[dict], checks: dict, report: dict) -> bool | None:
    if type(report.get("candidate_decision_count")) is not int or report["candidate_decision_count"] != len(rows):
        return None
    if any(not isinstance(r.get("title"), str) or type(r.get("kept")) is not bool for r in rows):
        return None
    missing = False
    for expected, terms in ((True, checks["keep_terms"]), (False, checks["drop_terms"])):
        for term in terms:
            matches = [r for r in rows if term in r["title"]]
            if not matches:
                missing = True
            elif any(row["kept"] != expected for row in matches):
                return False
    return None if missing else True


def verify_product(name: str, contract: dict, raw: bytes, report: dict, jobs: list[dict]) -> bool | None:
    """返回通过、确定失败或尚缺证据，不能把没有触发测试场景视为通过。"""
    if product_binding(contract, contract.get("issue")).get("name") != name:
        return None
    required = {"build", "deploy"}
    if name == "feishu_v1":
        required.add("notify")
    latest = {job["name"]: job for job in sorted(jobs, key=lambda j: j.get("id", 0)) if job.get("name")}
    if any(job not in latest or latest[job].get("status") != "completed" for job in required):
        return None
    if any(latest[job].get("conclusion") != "success" for job in ("build", "deploy")):
        return False
    checks = contract["production"]["assertions"]
    try:
        if name == "feishu_v1":
            # notify 是两个渠道的汇总结论。企微失败时必须额外核对飞书步骤本身。
            notify = latest["notify"]
            if notify.get("conclusion") != "success":
                other = report.get("wecom_push_status")
                if (notify.get("conclusion") != "failure" or not isinstance(other, dict)
                        or other.get("final_status") != "failed"
                        or not any(s.get("name") == "Push digest to Feishu" and s.get("conclusion") == "success"
                                   for s in notify.get("steps", []))):
                    return False
            return _message(report, raw, checks)
        if name == "page_v1":
            stages = report.get("stage_status")
            if not isinstance(stages, dict) or stages.get("render") != "success" or not report.get("html_output"):
                return None  # 生产中断时可能重新发布了上次缓存的页面。
            page = PageContent()
            page.feed(raw.decode())
            page.close()
            visible = " ".join(page.text)
            return (set(checks["page_tags"]).issubset(page.tags)
                    and all(value in visible for value in checks["page_contains"]))
        if name == "dedup_v1":
            return _dedup(raw, checks)
        rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
        if not rows or not all(isinstance(row, dict) for row in rows):
            return None
        if name == "filter_v1":
            return _decisions(rows, checks, report)
        if name == "feature_v1" and type(report.get("brief_count")) is int and report["brief_count"] == len(rows):
            return all(value.strip() if isinstance(value, str) else value not in (None, [], {})
                       for row in rows for field in checks["brief_fields"] for value in [row.get(field)])
    except (ValueError, UnicodeError, RecursionError):
        return None
    return None
