from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from .common import normalize_title, normalize_url, parse_datetime_with_status


# 入口平台只在无法识别原发媒体时承担配额。
AGGREGATOR_HOSTS = ("msn.com", "yahoo.com", "bing.com", "news.google.com")
AGGREGATOR_NAMES = {"msn", "yahoo", "yahoo finance", "bing", "bing news", "google news"}
PUBLISHER_CREDIT = re.compile(
    r"^(.+?)\s+(?:on|via|[-–—])\s+(?:msn|yahoo(?: finance)?|bing(?: news)?|google news)$", re.I
)
VEHICLE = re.compile(r"(?<![a-z0-9])(?:model\s+[a-z0-9]+|[a-z][a-z0-9-]*cab|zeekr\s+rt|ioniq\s*[56])(?![a-z0-9])", re.I)
PLACE = re.compile(
    r"(?:在|于|登陆|落地|扩展至|扩至|进驻)"
    r"([\u4e00-\u9fff]{2,12}?)(?=正式|推出|上线|启动|开启|开始|试运营|商业载客|载客|投放|开通|开展|[，。；、：]|$)"
    r"|(?:\bin\s+|\bto\s+)([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,2})(?=\s|[,.!]|$)"
)
PLACE_BEFORE_VEHICLE = re.compile(
    r"(?:启动|开启|开通)([\u4e00-\u9fff]{2,12})\s*$"
    r"|['’]s\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,2})\s*$"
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
RULE_PROGRAM = re.compile(r"(?:无人|有人)驾驶(?:试点|部署)")
EVENT_DATE = re.compile(r"(?:^|[于在])(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日")
OPERATING_PHASE = (
    ("pilot", re.compile(r"试运营|试点|示范运营|\b(?:pilot|trial)\b", re.I)),
    ("commercial", re.compile(r"商业载客|收费载客|付费载客|收费运营|\b(?:paid rides|commercial service)\b", re.I)),
)
SERVICE_SCOPE = (
    ("airport", re.compile(r"机场(?:接送|接驳|载客)|\bairport (?:rides|shuttle|service)\b", re.I)),
    ("night", re.compile(r"夜间(?:服务|运营|载客)|\b(?:nighttime|overnight) (?:rides|service)\b", re.I)),
)


def _media_host(url: Any) -> str:
    host = urlsplit(normalize_url(str(url or ""))).hostname or ""
    for prefix in ("www.", "m.", "amp.", "mobile.", "rss.", "feeds."):
        host = host.removeprefix(prefix)
    return host


def _aggregator(host: str) -> str:
    return next((domain for domain in AGGREGATOR_HOSTS if host == domain or host.endswith("." + domain)), "")


def _source_host(item: dict[str, Any]) -> str:
    hosts = [_media_host(item.get(field)) for field in ("resolved_url", "canonical_url", "link")]
    return next((host for host in hosts if host and not _aggregator(host)), "") or next(
        (host for host in hosts if host), ""
    )


def _direct_publisher(host: str, domains: dict[str, dict[str, str]]) -> str:
    # 同一来源配置可能同时登记官网域与 RSS 子域。
    labels = host.split(".")
    for offset in range(len(labels) - 1):
        domain = ".".join(labels[offset:])
        if domain in domains:
            return domains[domain]["publisher"].casefold()
    return host


def _credited_label(source_name: str) -> str:
    credit = PUBLISHER_CREDIT.fullmatch(source_name)
    return normalize_title(credit[1] if credit else "")


def publisher_names(
    items: list[dict[str, Any]], domains: dict[str, dict[str, str]]
) -> dict[str, set[str]]:
    names: dict[str, set[str]] = {}
    for domain, source in domains.items():
        if not _aggregator(domain):
            label = source["publisher"]
            names.setdefault(normalize_title(label), set()).add(label.casefold())
    # 本期同时出现原文和转载时，也可用原文主机名确认未登记媒体。
    credits = set()
    for item in items:
        host = _source_host(item)
        source_name = str(item.get("source_name") or "").strip()
        label = normalize_title(source_name)
        if _aggregator(host):
            if credit := _credited_label(source_name):
                credits.add(credit)
        elif host and label and label not in AGGREGATOR_NAMES:
            names.setdefault(label, set()).add(_direct_publisher(host, domains))
    for label in credits - AGGREGATOR_NAMES:
        # 没有原文时，多平台的明确署名共用一份额度。
        names.setdefault(label, {f"credited:{label}"})
    return names


def publisher_key(
    item: dict[str, Any], domains: dict[str, dict[str, str]], names: dict[str, set[str]]
) -> str:
    host = _source_host(item)
    portal = _aggregator(host)
    if host and not portal:
        return _direct_publisher(host, domains)

    source_name = str(item.get("source_name") or "").strip()
    label = (_credited_label(source_name) if portal else "") or normalize_title(source_name)
    matched = names.get(label, set()) if label not in AGGREGATOR_NAMES else set()
    if len(matched) == 1:
        return next(iter(matched))
    # 未署名或名字有歧义时仍使用平台额度。
    return portal or str(item.get("source_id") or "unknown_publisher")


def _main_clause(text: str) -> str:
    return re.split(r"[，。；;]", text, maxsplit=1)[0]


def event_facts(item: dict[str, Any]) -> dict[str, str]:
    title = str(item.get("title_zh") or item.get("title") or "")
    summary = str(item.get("summary_what") or "")
    what = _main_clause(summary)
    text = f"{_main_clause(title)} {what}"
    place = PLACE.search(title) or PLACE.search(what)
    title_vehicle = VEHICLE.search(title)
    if not place and title_vehicle:
        place = PLACE_BEFORE_VEHICLE.search(title[:title_vehicle.start()])
    vehicle = title_vehicle or VEHICLE.search(what)
    action = next((name for name, pattern in ACTION_PATTERNS if re.search(pattern, text, re.I)), "")
    authority = RULE_AUTHORITY.match(what)
    date = EVENT_DATE.search(what) or EVENT_DATE.search(title)
    decisions = RULE_DECISION.findall(f"{title} {summary}") or RULE_DECISION.findall(str(item.get("content") or "")[:8000])
    company = str(item.get("company_id") or "").strip().casefold()
    if company in {"", "other"}:
        company = str(item.get("company_hint") or "").strip().casefold()
    stage = str(item.get("deployment_stage") or "").strip().lower()
    if stage in {"", "unknown"}:
        # 标题或主要事实的后半句也可能明确说明从试运营转入收费载客。
        for statement in (title, summary):
            phases = [phase for phase, pattern in OPERATING_PHASE if pattern.search(statement)]
            if len(phases) == 1:
                stage = phases[0]
                break
    scopes = [scope for scope, pattern in SERVICE_SCOPE if pattern.search(title)]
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
        "scope": scopes[0] if len(scopes) == 1 else "",
        "date": f"{int(date[2]):02d}-{int(date[3]):02d}" if date else "",
        "year": (date[1] or "") if date else "",
        "rule": rule,
        "rule_program": "|".join(sorted(set(RULE_PROGRAM.findall(summary)))) if rule else "",
        "decision": "|".join(sorted({re.sub(r"[.\s-]", "", decision.lower()) for decision in decisions})),
    }


def event_conflicts(left: dict[str, str], right: dict[str, str]) -> bool:
    # 标题或链接相同也不能覆盖明确的地点、车型或阶段变化。
    fields = ("company", "place", "vehicle", "action", "stage", "scope", "date", "year", "rule", "rule_program", "decision")
    if any(left[key] and right[key] and left[key] != right[key] for key in fields):
        return True
    # 已编号的决定不能仅凭同一天、同机构和同主题与没有编号的另一条报道合并。
    return bool(
        left["rule"] and left["rule"] == right["rule"]
        and bool(left["decision"]) != bool(right["decision"])
        and (not left["url"] or left["url"] != right["url"])
    )


def same_event(left: dict[str, str], right: dict[str, str]) -> bool:
    if event_conflicts(left, right):
        return False
    if left["url"] and left["url"] == right["url"]:
        return True
    if left["decision"] and "|" not in left["decision"] and left["decision"] == right["decision"]:
        return True
    if left["rule"] and left["rule"] == right["rule"]:
        # 没有决定号时，要求报道明确指向同一组受规则约束的项目。
        return bool(left["rule_program"] and left["rule_program"] == right["rule_program"])
    if left["title"] and left["title"] == right["title"]:
        return True
    return left["action"] in {"launch", "expand_area", "pilot", "permit"} and all(
        left[key] and left[key] == right[key] for key in ("company", "place", "vehicle", "action")
    )
