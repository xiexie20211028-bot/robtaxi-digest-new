from pathlib import Path

from scripts.replay_golden_event import load_event, replay_event


FIXTURE = Path(__file__).parent / "fixtures" / "golden_events" / "road_traffic_safety_law_2026-08-25.json"


def test_road_traffic_safety_law_fixture_has_independent_route_payloads() -> None:
    event = load_event(FIXTURE)
    report = replay_event(event)

    assert report["independent_candidate_payloads"] == 3
    assert set(report["results"]) == {"legacy", "optimized", "agent_first"}
    assert event["expected"]["must_not_require_literal_terms"] == ["Robotaxi", "L3", "L4"]


def test_road_traffic_safety_law_replay_executes_three_route_adapters() -> None:
    report = replay_event(load_event(FIXTURE))

    assert all(row["route"] == route for route, row in report["results"].items())
    assert report["discoveries"] == 3
    assert report["independent_discoveries"] == 3
    assert report["acceptance_met"] is True
    assert report["negative_controls_passed"] is True
    assert report["business_alert"]["severity"] == "none"
    assert report["results"]["legacy"]["stage"] == "stage2"
    assert report["results"]["legacy"]["title"] == "道路交通安全法修订草案新增自动驾驶汽车特别规定专章"
    assert report["results"]["agent_first"]["stage"] == "evidence_verification"


def test_three_routes_reusing_one_url_do_not_prove_independent_discovery() -> None:
    event = load_event(FIXTURE)
    for row in event["route_inputs"].values():
        row["discovery_url"] = event["official_url"]

    report = replay_event(event)
    assert report["discoveries"] == 3
    assert report["independent_discoveries"] == 1
    assert report["acceptance_met"] is False


def test_single_media_report_cannot_stand_in_for_an_official_source() -> None:
    event = load_event(FIXTURE)
    agent = event["route_inputs"]["agent_first"]
    agent["discovery_url"] = "https://example.org/news/media-only"
    agent["source"]["evidence_type"] = "industry_media"

    report = replay_event(event)
    assert report["results"]["agent_first"]["final_reason"] == "insufficient_independent_evidence"
    assert report["business_alert"]["severity"] == "warning"
    assert report["business_alert"]["missing_routes"] == ["agent_first"]
    assert report["independent_discoveries"] == 2
    assert report["acceptance_met"] is True


def test_loss_of_relevant_text_keeps_the_external_expected_event() -> None:
    event = load_event(FIXTURE)
    # 模拟三条路线都没拿到正文，基准清单中的预期事件仍在。
    event.update(title="今日交通天气", content="天气预报")
    report = replay_event(event)
    alert = report["business_alert"]
    assert alert["event_id"] == event["event_id"]
    assert alert["missing_routes"] == ["agent_first", "legacy", "optimized"]
    assert alert["severity"] == "critical"
    assert report["acceptance_met"] is False


def test_one_wrongly_kept_negative_blocks_an_otherwise_successful_replay() -> None:
    event = load_event(FIXTURE)
    # 仅在内存中注入一个确定会被误收的对照，验证最终判断确实检查了负例。
    event["negative_controls"].append(event["title"])
    report = replay_event(event)
    assert report["independent_discoveries"] == 3
    assert [row["title"] for row in report["negative_controls"] if row["kept"]] == [event["title"]]
    assert report["negative_controls_passed"] is False
    assert report["acceptance_met"] is False
