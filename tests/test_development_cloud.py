from datetime import datetime, timedelta, timezone
import pytest
from scripts.development_cloud import authority, strict
from app.development_policy import DevelopmentError


def test_strict_required():
    args = dict(strict_required_status_checks_policy=True,required_status_checks=[
        dict(context=k,integration_id=15368) for k in ("project-task-gate","validate")])
    rules = [dict(type="required_status_checks",parameters=args)]
    strict(rules)
    args["strict_required_status_checks_policy"] = False
    with pytest.raises(DevelopmentError):
        strict(rules)


def test_lease_deadline_and_run_number():
    now = datetime.now(timezone.utc)
    def t(n):
        return (now+timedelta(minutes=n)).isoformat()
    claim = dict(run_id="r", issue=190, contract_digest="x")
    h = dict(claim,event="cloud_handoff", key="k", lane="fault", at=t(-1), until=t(10),
             claim_key="c", reservation="m", pr=191, head_sha="a", base_sha="b")
    events = [h,dict(event="run_started",lane="fault",trigger="schedule",run_id="r",at=t(-4),deadline=t(12)),
              dict(claim,event="task_claimed",action="review",key="c",at=t(-2),lease_until=t(12)),
              dict(claim,event="reserve",key="m",kind="merge",pr=191,head_sha="a",base_sha="b")]
    assert not authority(events,"k",42,now)[2]
    events.append(dict(event="cloud_accepted",handoff="k",run_id="r",actions_run_id=42))
    assert authority(events,"k",42,now)[2]
    for num, when in [(43,now),(42,now+timedelta(minutes=10))]:
        with pytest.raises(DevelopmentError):
            authority(events,"k",num,when)
    with pytest.raises(DevelopmentError):
        authority(events+[dict(event="release_freeze")],"k",42,now)
