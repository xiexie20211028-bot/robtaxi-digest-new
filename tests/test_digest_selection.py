import copy

import pytest

from app.render import _dedupe_events, select_digest_items
from app.summarize import dedupe_l3


DEFAULTS = {"top_n": 12, "discovery_direct_share_cap": 1.0, "per_source_cap": 2}
SOURCES = {
    "sources": [
        {"name": "Original News", "entry_urls": ["https://original.example"], "rss_urls": ["https://rss.original.example/feed"]},
    ],
}


def _item(
    ident, title, *, host="report.example", url="", what="", score=90, company="other", role="search_discovery", **extra
):
    link = url or f"https://{host}/news/{ident}"
    return {
        "id": ident,
        "title_zh": title,
        "summary_what": what,
        "link": link,
        "canonical_url": link,
        "published_at_utc": "2026-12-11T10:00:00Z",
        "company_id": company,
        "region": "foreign",
        "source_id": "foreign_discovery_search_result",
        "source_role": role,
        "evidence_type": "general_media",
        "relevance_score": score,
        "coverage_domains": ["robotaxi"],
        "discovery_routes": ["legacy"],
        "route_records": [{"route": "legacy", "candidate_id": ident, "source_url": link}],
        **extra,
    }


def test_search_outlets_get_separate_caps_but_one_outlet_shares_its_cap() -> None:
    rows = [
        _item("a1", "收费标准修改", host="rss.original.example", score=100, role="secondary"),
        _item("a2", "季度销量公布", host="news.google.com", resolved_url="https://www.original.example/news/a2", score=99),
        _item("a3", "监管机构完成调查", host="www.msn.com", source_name="Original News on MSN", score=98),
        _item("b1", "车辆召回信息更新", host="other-news.example", score=97),
        _item("c1", "新站点开始运营", host="local-news.example", score=96),
    ]
    assert {row["id"] for row in select_digest_items(rows, DEFAULTS, config=SOURCES)} == {"a1", "a2", "b1", "c1"}


def test_unattributed_reprints_share_the_platform_cap() -> None:
    rows = [
        _item("a", "第一季度营运财报", host="finance.yahoo.com", score=100),
        _item("b", "机场监管执法决定", host="news.yahoo.com", score=99),
        _item("c", "全新车型对外展示", host="www.yahoo.com", source_name="未经确认的媒体", score=98),
        _item("d", "无人出租车运营数据", host="news.example", score=97),
    ]
    assert {row["id"] for row in select_digest_items(rows, DEFAULTS, config=SOURCES)} == {"a", "b", "d"}


@pytest.mark.parametrize("configured", [False, True])
def test_publisher_attribution_does_not_gain_extra_slots_on_aggregators(configured: bool) -> None:
    rows = [
        _item("a1", "收费标准修改", host="www.original.example", score=100, source_name="Original News"),
        _item("a2", "季度销量公布", host="original.example", score=99, source_name="Original News"),
        _item("a3", "监管机构完成调查", host="finance.yahoo.com", score=98, source_name="Original News"),
        _item("a4", "车辆召回信息更新", host="news.google.com", score=97, source_name="Original News - Google News"),
        _item("a5", "新站点开始运营", host="www.msn.com", score=96, source_name="Original News on MSN"),
        _item("b1", "另一家媒体的独家消息", host="other-news.example", score=95, source_name="Other News"),
    ]
    assert {row["id"] for row in select_digest_items(rows, DEFAULTS, config=SOURCES if configured else {})} == {
        "a1", "a2", "b1"
    }


def test_reprints_with_same_explicit_credit_share_a_cap_without_direct_link() -> None:
    rows = [
        _item("a", "收费标准修改", host="finance.yahoo.com", score=100, source_name="Independent News on Yahoo Finance"),
        _item("b", "季度销量公布", host="news.google.com", score=99, source_name="Independent News - Google News"),
        _item("c", "监管机构完成调查", host="www.msn.com", score=98, source_name="Independent News via MSN"),
        _item("d", "新车完成测试", host="bing.com", score=97, source_name="Independent News"),
    ]
    assert {row["id"] for row in select_digest_items(rows, DEFAULTS)} == {"a", "b"}


def test_same_event_is_grouped_before_limits_with_all_sources_retained() -> None:
    rows = [
        _item("local", "特斯拉在奥斯汀推出Cybercab出租车服务", host="local.example", company="tesla",
              event_type="commercial_deployment"),
        _item("report", "特斯拉Cybercab登陆奥斯汀，新车型投入服务", host="other.example", company="tesla",
              event_type="product_update", what="特斯拉于12月10日在奥斯汀启动Cybercab载客"),
        _item("official", "特斯拉Cybercab开启奥斯汀载客", host="tesla.com", company="tesla",
              what="特斯拉于2026年12月10日在奥斯汀开始载客", evidence_type="company_newsroom"),
    ]
    before = copy.deepcopy(rows)
    for items in (rows, rows[::-1]):
        result = select_digest_items(items, DEFAULTS)
        assert [item["id"] for item in result] == ["official"]
        assert {record["candidate_id"] for record in result[0]["route_records"]} == {"local", "report", "official"}
    assert rows == before


@pytest.mark.parametrize(
    "title,what",
    [
        ("特斯拉在达拉斯推出Cybercab载客服务", ""),
        ("特斯拉在奥斯汀推出Model Y载客服务", ""),
        ("特斯拉计划在奥斯汀推出Cybercab载客服务", ""),
        ("特斯拉获批在奥斯汀开展Cybercab道路测试", ""),
        ("特斯拉在奥斯汀扩大Cybercab服务范围", ""),
        ("特斯拉在奥斯汀推出Cybercab载客服务", "特斯拉于2026年12月11日在奥斯汀开始载客"),
    ],
)
def test_event_context_changes_are_not_merged_even_with_the_same_url(title: str, what: str) -> None:
    url = "https://tesla.com/news/robotaxi"
    original = _item("original", "特斯拉在奥斯汀推出Cybercab载客服务", url=url, company="tesla",
                     what="特斯拉于12月10日在奥斯汀开始载客")
    update = _item("update", title, url=url, company="tesla", what=what)
    assert len(_dedupe_events([original, update])) == 2


def test_dates_after_company_name_keep_different_events_separate() -> None:
    rows = [
        _item("first", "特斯拉12月10日在迈阿密启动Cybercab载客", company="tesla"),
        _item("second", "特斯拉12月12日在迈阿密启动Cybercab载客", company="tesla"),
    ]
    assert len(_dedupe_events(rows)) == 2


def test_distinct_regulatory_decisions_from_the_same_agency_stay_separate() -> None:
    rows = [
        _item("a", "加州CPUC新规 D.26-12-001，要求披露运营设计域",
              what="加州公共事业委员会通过决定，要求公开运营设计域"),
        _item("b", "加州CPUC新规 D.26-12-002，要求披露运营设计域",
              what="加州公共事业委员会通过决定，要求公开运营设计域"),
    ]
    assert len(_dedupe_events(rows)) == 2


def test_different_operating_stages_in_second_clause_stay_separate() -> None:
    rows = [
        _item("pilot", "特斯拉在奥斯汀上线Cybercab，先开展有人试运营", company="tesla"),
        _item("commercial", "特斯拉在奥斯汀上线Cybercab，正式开放无人收费载客", company="tesla"),
    ]
    assert len(_dedupe_events(rows)) == 2


def test_different_service_scopes_in_same_city_stay_separate() -> None:
    rows = [
        _item("airport", "特斯拉在迈阿密推出Cybercab机场接送服务", company="tesla"),
        _item("night", "特斯拉在迈阿密推出Cybercab夜间载客服务", company="tesla"),
    ]
    assert len(_dedupe_events(rows)) == 2


@pytest.mark.parametrize("with_second_number", [False, True])
def test_decision_after_comma_prevents_generic_regulatory_merge(with_second_number: bool) -> None:
    rows = [
        _item("a", "加州CPUC要求公开运营设计域，决定 D.26-12-001",
              what="加州公共事业委员会通过决定，要求公开运营设计域"),
        _item("b", "加州自动驾驶运营设计域须公开" + ("，决定 D.26-12-002" if with_second_number else ""),
              what="加州公共事业委员会通过决定，要求公开运营设计域"),
    ]
    assert len(_dedupe_events(rows)) == 2


def test_pre_summary_reads_conflicting_decision_numbers_from_content() -> None:
    text = "The agency issues a new robotaxi operational design domain reporting rule. " * 4
    rows = [
        {
            "title": "CPUC issues new robotaxi operational design domain rule",
            "content": f"Decision D.26-12-00{i}. {text}",
            "link": f"https://example.com/rule-{i}",
        }
        for i in (1, 2)
    ]
    kept, dropped = dedupe_l3(rows)
    assert len(kept) == 2
    assert dropped == 0


def test_unnumbered_disclosures_for_distinct_programs_stay_separate() -> None:
    rows = [
        _item("a", "加州CPUC要求公开运营设计域", what="加州公共事业委员会通过决定，要求无人驾驶试点公开运营设计域"),
        _item("b", "加州CPUC要求公开运营设计域", what="加州公共事业委员会通过决定，要求有人驾驶部署公开运营设计域"),
    ]
    assert len(_dedupe_events(rows)) == 2


def test_different_cities_in_launch_titles_stay_separate_on_shared_page() -> None:
    url = "https://example.com/robotaxi"
    rows = [
        _item("austin", "特斯拉启动奥斯汀Cybercab载客服务", url=url, company="tesla"),
        _item("dallas", "特斯拉启动达拉斯Cybercab载客服务", url=url, company="tesla"),
    ]
    assert len(_dedupe_events(rows)) == 2


def test_article_without_location_does_not_bridge_distinct_launches() -> None:
    url = "https://tesla.com/news/robotaxi"
    rows = [
        _item("austin", "特斯拉在奥斯汀推出Cybercab", url=url, score=100, company="tesla"),
        _item("unknown", "特斯拉推出Cybercab", url=url, score=99, company="tesla"),
        _item("dallas", "特斯拉在达拉斯推出Cybercab", url=url, score=98, company="tesla"),
    ]
    assert {row["id"] for row in _dedupe_events(rows)} == {"austin", "dallas"}


def test_pre_summary_similarity_does_not_merge_distinct_cities() -> None:
    miami = {
        "title": "特斯拉在迈阿密推出Cybercab载客服务",
        "content": "特斯拉在迈阿密推出了无方向盘的Cybercab无人驾驶出租车服务。"
                   "商业载客已经启动，用户可以在手机应用里叫车，单程定价5美元。此次投放扩充了现有的无人驾驶出行服务。",
        "link": "https://example.com/miami",
        "event_type": "commercial_deployment",
        "company_hint": "tesla",
    }
    austin = {
        **miami,
        "title": miami["title"].replace("迈阿密", "奥斯汀"),
        "content": miami["content"].replace("迈阿密", "奥斯汀"),
        "link": "https://example.com/austin",
    }
    kept, dropped = dedupe_l3([miami, austin])
    assert len(kept) == 2
    assert dropped == 0
