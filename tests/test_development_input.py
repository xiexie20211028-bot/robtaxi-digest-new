from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from app.development_input import clock, correction, expand
from app.development_policy import DevelopmentError
from app.development_cycle import read_checkpoint_input


def test_65_and_75():
    path = "app/industry_agent/runner.py"
    old = {"rollback_conditions":["原回退条件"]}
    new = {"relevant_paths":["app/industry_agent/**"], "rollback_conditions":["新条件"],
           "dependency_evidence":{"56":{"path":path}, "66":{"path":"outside.py"}}}
    fixed = expand(old, new)
    assert fixed["rollback_conditions"] == ["原回退条件","新条件"]
    assert fixed["relevant_paths"] == ["app/industry_agent/**", path]
    assert expand(old, fixed) == fixed


def test_input_limit():
    history = []
    for idx in range(3):
        key, count = correction(history, {"key":"plan"}, idx)
        assert count == idx
        history.append(dict(event="input_rejected", key=key))
        with pytest.raises(DevelopmentError):
            correction(history, {"key":"plan"}, idx)
    with pytest.raises(DevelopmentError):
        correction(history, {"key":"plan"}, 4)


@pytest.mark.parametrize("left,action", [(808,"claim_or_continue"), (480,"claim_or_continue"),
                                         (479,"continue"), (120,"finish")])
def test_222(left,action):
    assert clock(SimpleNamespace(remaining=lambda:left,deadline=datetime.now(timezone.utc)))["allowed_action"] == action


def test_190_invalid_review(tmp_path):
    f = tmp_path / "review"
    f.write_text('{"event":"review","verdict":"approve"}')
    with pytest.raises(DevelopmentError):
        read_checkpoint_input(f)


def test_existing_plan_exhausted(monkeypatch):
    from app.development_input import reject
    from app import development_cycle
    history, released = [], []
    client = SimpleNamespace(run_id="r",lane="product",append=lambda event,n: history.append(event),
                             budget=SimpleNamespace(remaining=lambda:808,deadline=datetime.now(timezone.utc)))
    task = dict(number=65,events=history)
    lease = dict(key="plan",previous_contract_digest="old")
    monkeypatch.setattr(development_cycle,"release_task",lambda *args:released.append(args[-1]))
    for i in range(3):
        result = reject(client,{}, {}, task,lease,dict(version=i),"file")
        assert result["corrections_left"] == 2-i
    assert released == ["blocked"]
    assert history[-1]["contract_digest"] == "old" and history[-1]["changed"] is False


def test_review_wrapper():
    from app.development_input import review_input
    fields = dict(head_sha="a"*40,base_sha="b"*40,contract_digest="c"*64,evidence=["ok"],verdict="approve")
    assert review_input(fields)["review"] == fields
    with pytest.raises(DevelopmentError):
        review_input(dict(fields,base_sha=""))
