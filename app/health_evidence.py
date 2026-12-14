"""生产来源证据的共同有效性检查。缺少证据时保留未知。"""


# 小马空列表修复的原工单把每次实际抓取量列为验收条件。
FETCH_COUNT_SOURCES = {190: "pony_news_structured"}


def fetched_items(report, source):
    stats = report.get("source_stats")
    if not isinstance(stats, list):
        return None
    rows = [row for row in stats if isinstance(row, dict) and row.get("source_id") == source]
    count = rows[0].get("fetched_items") if len(rows) == 1 else None
    return count if type(count) is int and count >= 0 else None


def usable_health_report(health):
    if not isinstance(health, dict):
        return False
    source = health.get('source_report')
    findings = health.get('findings')
    return (isinstance(source, dict) and source.get('available') is True
            and isinstance(findings, list)
            and all(isinstance(f, dict) and f.get('check_id') != 'self_check_internal_failure' for f in findings))


def matches_production(health, run, repo, report_hash):
    if not usable_health_report(health) or not report_hash:
        return False
    origin = health.get('run')
    return (isinstance(origin, dict) and str(origin.get('github_run_id')) == str(run['id'])
            and str(origin.get('github_run_attempt')) == str(run['run_attempt'])
            and origin.get('commit_sha') == run['head_sha'] and origin.get('repository') == repo
            and origin.get('event_name') == 'schedule' and health['source_report'].get('sha256') == report_hash)
