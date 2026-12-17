from datetime import datetime
import pytest
from app.development_policy import production_status
from app.development_timing import production_timing


def row(n, when):
    return dict(id=n, attempt=1, created_at=when,event="schedule",contains_merge=True,artifacts_complete=True,
                acceptance_passed=True,sources_executed=["s","pony_news_structured"],fetched_items=5)


@pytest.mark.parametrize("issue,required",[(190,2),(49,3),(52,3),(57,3),(58,3)])
def test_daily(issue,required):
    contract = dict(issue=issue, production=dict(kind="source",source_id="pony_news_structured" if issue == 190 else "s"))
    a = row(49632530776,"2026-12-15T19:52:00Z")
    b = row(49790902141,"2026-12-16T11:56:00Z")
    next_day = row(3,"2026-12-17T01:00:00Z")
    proof = {}
    assert production_status(contract,"sha",[b,a,a],progress=proof) == "observing"
    assert proof["remaining"] == required-1
    assert production_status(contract,"sha",[a,b,next_day]) == ("complete" if required==2 else "observing")
    for change in (dict(contains_merge=False),dict(artifacts_complete=False),dict(sources_executed=[])):
        assert production_status(contract,"sha",[a,b,next_day,dict(next_day,attempt=2,**change)]) == "observing"
    assert production_status(contract,"sha",[a,dict(b,acceptance_passed=False)]) == "requeue"


def test_available_does_not_prove_schedule():
    planned = datetime.fromisoformat("2026-12-16T08:47:00+08:00")
    early = dict(row(49632530776,"2026-12-15T19:52:00Z"),run_attempt=1,status="completed")
    timing = production_timing(planned,early,health=dict(date_bj="2026-12-16",overall_status="healthy",
                                                     run=dict(deploy_status="success")))
    assert timing["report_available"] and timing["ready_by_0930"] is None
    assert timing["schedule_relation"] == "before_plan_unconfirmed"
