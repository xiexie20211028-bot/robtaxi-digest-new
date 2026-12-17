import pytest
from app.development_budget import daily_seconds
from app.development_transfer import active, review_key, check_recovery
from app.development_policy import DevelopmentError, timestamp


def test_independent_latest_only():
    result = dict(issue=190, head_sha="head", base_sha="base", contract_digest="hash")
    history, events = [], []
    for day, action in enumerate(("execute","review"), 1):
        at = f"2026-12-0{day}T00:10:00Z"
        events.extend([dict(event="run_started", run_id=action, trigger="schedule"),
                       dict(result,event="task_claimed", key=action, action=action, run_id=action,
                            at=at, lease_until=at)])
        history.append(dict(result, event="review" if day == 2 else "checkpoint", stage="tests_passed",
                            producer="codex-scheduled", key=action, run_id=action, claim_key=action,
                            at=at, evidence=["replay"], verdict="approve"))
    assert review_key(history,events,result)
    with pytest.raises(DevelopmentError):
        review_key(history,events,dict(result,base_sha="new"))
    for invalid in (dict(run_id="execute"),dict(verdict="changes_requested"),dict(at=history[0]["at"])):
        with pytest.raises(DevelopmentError):
            review_key(history+[dict(history[-1],**invalid)],events,result)


def test_expiry_and_concurrent_minutes():
    def at(minute):
        return f"2026-12-17T01:{minute}:00Z"
    events = [dict(event="run_started", run_id="r", at=at(30), deadline=at(55)),
              dict(event="run_finished", run_id="r", at=at(40)),
              dict(event="cloud_handoff", issue=190, key="a", reservation="m", run_id="r", at=at(38),until=at(50))]
    assert daily_seconds(events,timestamp(at(54))) == 1200
    assert active(events,190,timestamp(at(41)))
    assert not active(events,190,timestamp(at(50)))
    pr = dict(merged_by=dict(login="github-actions[bot]"), merged_at=at(46))
    with pytest.raises(DevelopmentError):
        check_recovery(pr,dict(key="m"),events)
    check_recovery(pr,dict(key="m"),events+[dict(event="cloud_accepted",handoff="a")])
