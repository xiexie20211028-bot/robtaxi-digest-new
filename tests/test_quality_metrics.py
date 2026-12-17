from app.quality_metrics import current_quality_metrics


def test_agent_discovery_with_primary_evidence_counts_both_dimensions() -> None:
    metrics = current_quality_metrics(
        [
            {
                "source_id": "agent_miit",
                "source_role": "primary",
                "evidence_type": "regulator",
                "discovery_method": "agent_search",
                "discovery_routes": ["agent"],
                "agent_verification_status": "verified_primary",
                "evidence": [
                    {
                        "url": "https://www.miit.gov.cn/example",
                        "publisher": "工信部",
                        "evidence_type": "regulator",
                    }
                ],
            }
        ],
        [],
    )

    assert metrics["primary_source_share"] == 1.0
    assert metrics["discovery_dependency_share"] == 1.0
    assert metrics["agent_strong_evidence_share"] == 1.0


def test_merged_primary_evidence_does_not_erase_media_discovery_route() -> None:
    metrics = current_quality_metrics(
        [
            {
                "source_id": "media_tip",
                "source_role": "secondary",
                "evidence_type": "general_media",
                "discovery_routes": ["legacy", "agent"],
                "evidence": [
                    {
                        "url": "https://example.com/report",
                        "publisher": "独立媒体",
                        "evidence_type": "general_media",
                    },
                    {
                        "url": "https://regulator.example/notice",
                        "publisher": "监管机构",
                        "evidence_type": "regulator",
                    },
                ],
            }
        ],
        [],
    )

    assert metrics["primary_source_share"] == 1.0
    assert metrics["discovery_dependency_share"] == 1.0


def test_two_media_evidence_is_strong_but_not_primary() -> None:
    metrics = current_quality_metrics(
        [
            {
                "source_id": "agent_media",
                "source_role": "secondary",
                "evidence_type": "industry_media",
                "discovery_method": "agent_search",
                "evidence": [
                    {"publisher": "媒体甲", "evidence_type": "industry_media"},
                    {"publisher": "媒体乙", "evidence_type": "general_media"},
                ],
            }
        ],
        [],
    )

    assert metrics["primary_source_share"] == 0.0
    assert metrics["discovery_dependency_share"] == 1.0
    assert metrics["agent_strong_evidence_share"] == 1.0


def test_legacy_rows_without_provenance_keep_existing_fallback() -> None:
    metrics = current_quality_metrics(
        [
            {"source_id": "official", "source_role": "primary", "evidence_type": "company_newsroom"},
            {"source_id": "search", "source_role": "search_discovery", "evidence_type": "general_media"},
        ],
        [],
    )

    assert metrics["primary_source_share"] == 0.5
    assert metrics["discovery_dependency_share"] == 0.5
