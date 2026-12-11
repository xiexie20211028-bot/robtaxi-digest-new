from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from .common import normalize_title, normalize_url, parse_datetime_with_status


# 入口平台只在无法识别原发媒体时承担配额。
AGGREGATOR_HOSTS = ("msn.com", "yahoo.com", "bing.com", "news.google.com")
PUBLISHER_CREDIT = re.compile(r"^(.+?)\s+(?:on|via)\s+(?:msn|yahoo(?: finance)?|bing(?: news)?|google news)$", re.I)
VEHICLE = re.compile(r"(?<![a-z0-9])(?:model\s+[a-z0-9]+|[a-z][a-z0-9-]*cab|zeekr\s+rt|ioniq\s*[56])(?![a-z0-9])", re.I)
PLACE = re.compile(
    r"(?:在|于|登陆|落地|扩展至|扩至|进驻)"
    r"([\u4e00-\u9fff]{2,12}?)(?=正式|推出|上线|启动|开启|开始|试运营|商业载客|载客|投放|开通|开展|[，。；、：]|$)"
    r"|(?:\bin\s+|\bto\s+)([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,2})(?=\s|[,.!]|$)"
)
ACTION_PATTERNS = (
    ("plan", r"计划|拟于|将于|即将|\bplans?\b|\bwill launch\b"),
    ("permit", r"获批|获准|获得.{0,5}(?:许可|牌照)|\b(?:permit|approval)\b"),
    ("pilot", r"试运营|试点|测试|示范运营|\b(?:pilot|testing|trial)\b"),
    ("expand_area", r"扩区|扩大.{0,16}(?:服务区|覆盖|范围|围栏)|\bexpand\w*\b.*\b(?:geofence|service area)\b"),
    ("launch", r"推出|上线|启动|启用|开启|开始|开通|登陆|扩展至|\b(?:launch\w*|begins?|starts?|opens?)\b"),
)
RULE_AUTHORITY = re.compile(r"^([\u4e00-\u9fff]{2,16}委员会)(?=通过|批准|发布|要求)")
RULE_DECISION = re.compile(r"\bD[.\s-]?\d{2}-\d{2}-\d{3}\b", re.I)
RULE_DISCLOSURE = re.compile(r"(?:公开|披露).{0,30}运营设计域")
EVENT_DATE = re.compile(r"(?:^|[于在])(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日")


def _media_host(url: Any) -> str:
    host = urlsplit(normalize_url(str(url or ""))).hostname or ""
    for prefix in ("www.", "m.", "amp.", "mobile.", "rss.", "feeds."):
        host = host.removeprefix(prefix)
    return host


def _aggregator(host: str) -> str:
    return next((domain for domain in AGGREGATOR_HOSTS if host == domain or host.endswith("." + domain)), "")


def publisher_key(
    item: dict[str, Any], domains: dict[str, dict[str, str]], names: dict[str, str]
) -> str:
    hosts = [_media_host(item.get(field)) for field in ("resolved_url", "canonical_url", "link")]
    host = next((host for host in hosts if host and not _aggregator(host)), "") or next(
        (host for host in hosts if host), ""
    )
    source_name = str(item.get("source_name", "")).strip()
    if not host:
        return names.get(source_name.casefold()) or str(item.get("source_id") or "unknown_publisher")

    portal = _aggregator(host)
    if portal:
        credited = PUBLISHER_CREDIT.fullmatch(source_name)
        if credited and (publisher := names.get(credited[1].casefold())):
            return publisher
        return portal

    # 同一来源配置可能同时登记官网域与 RSS 子域。
    labels = host.split(".")
    for offset in range(len(labels) - 1):
        domain = ".".join(labels[offset:])
        if domain in domains:
            return domains[domain]["publisher"].casefold()
    return host


def _main_clause(text: str) -> str:
    return re.split(r"[，。；;]", text, maxsplit=1)[0]


def event_facts(item: dict[str, Any]) -> dict[str, str]:
    title = str(item.get("title_zh") or item.get("title") or "")
    summary = str(item.get("summary_what") or "")
    what = _main_clause(summary)
    text = f"{_main_clause(title)} {what}"
    place = PLACE.search(title) or PLACE.search(what)
    vehicle = VEHICLE.search(title) or VEHICLE.search(what)
    action = next((name for name, pattern in ACTION_PATTERNS if re.search(pattern, text, re.I)), "")
    authority = RULE_AUTHORITY.match(what)
    date = EVENT_DATE.search(what) or EVENT_DATE.search(title)
    decision = RULE_DECISION.search(text)
    company = str(item.get("company_id") or "").strip().casefold()
    if company in {"", "other"}:
        company = str(item.get("company_hint") or "").strip().casefold()
    stage = str(item.get("deployment_stage") or "").strip().lower()
    rule = ""
    if authority and RULE_DISCLOSURE.search(summary):
        published, status = parse_datetime_with_status(str(item.get("published_at_utc") or ""))
        if status == "ok":
            day = published.astimezone(ZoneInfo("Asia/Shanghai")).date()
            rule = f"{authority[1]}:{day}"
    return {
        "title": normalize_title(title),
        "url": normalize_url(str(item.get("canonical_url") or item.get("link") or "")),
        "place": normalize_title(place[1] or place[2]) if place else "",
        "vehicle": re.sub(r"\s+", "", vehicle[0].casefold()) if vehicle else "",
        "action": action,
        "company": company if company != "other" else "",
        "stage": stage if stage != "unknown" else "",
        "date": f"{int(date[2]):02d}-{int(date[3]):02d}" if date else "",
        "year": (date[1] or "") if date else "",
        "rule": rule,
        "decision": re.sub(r"[.\s-]", "", decision[0].lower()) if decision else "",
    }


def event_conflicts(left: dict[str, str], right: dict[str, str]) -> bool:
    # 标题或链接相同也不能覆盖明确的地点、车型或阶段变化。
    fields = ("company", "place", "vehicle", "action", "stage", "date", "year", "rule", "decision")
    return any(left[key] and right[key] and left[key] != right[key] for key in fields)


def same_event(left: dict[str, str], right: dict[str, str]) -> bool:
    if event_conflicts(left, right):
        return False
    if any(left[key] and left[key] == right[key] for key in ("title", "url", "decision")):
        return True
    if left["rule"] and left["rule"] == right["rule"]:
        return True
    return left["action"] in {"launch", "expand_area", "pilot", "permit"} and all(
        left[key] and left[key] == right[key] for key in ("company", "place", "vehicle", "action")
    )
