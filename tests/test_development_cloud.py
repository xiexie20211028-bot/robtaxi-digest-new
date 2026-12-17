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

@pytest.mark.parametrize("case", ["success", "response_lost", "no_merge", "expired", "paused",
                                  "changed", "not_strict", "new_ci", "freeze", "wrong_run", "off"])
def test_cloud_delivery_from_control_record(monkeypatch, case):
    """模拟 GitHub 接收交接后本地已经离线，云端只读正式账本和 PR。"""
    from scripts import development_cloud as cloud
    from app.development_cycle import load_policy
    from app.development_transfer import review_key, check_recovery
    from app.development_policy import digest
    import json

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromisoformat("2026-12-18T01:40:00+00:00")

    monkeypatch.setattr(cloud, "datetime", Clock)
    for name, value in dict(GITHUB_REF="refs/heads/main", GITHUB_RUN_ATTEMPT="1",
                            GITHUB_EVENT_NAME="workflow_dispatch", GH_TOKEN="offline").items():
        monkeypatch.setenv(name, value)
    policy = dict(load_policy(), cloud_merge=case != "off")
    repo = policy["repository"]
    monkeypatch.setenv("GITHUB_REPOSITORY",repo)
    base, head = "b"*40, "a"*40
    binding = dict(issue=190, head_sha=head, base_sha=base, contract_digest="c"*64)
    events, history = [], []
    def stamp(minute, day=18):
        return f"2026-12-{day}T01:{minute}:00+00:00"
    for day, action in [(17,"execute"), (18,"review")]:
        events.extend([dict(event="run_started", trigger="schedule", lane="fault", slot="09:30",
                            run_id=action, owner=action, at=stamp(30,day), deadline=stamp(55,day)),
                       dict(binding, event="task_claimed", action=action, run_id=action, key=action,
                            at=stamp(31,day), lease_until=stamp(55,day))])
        history.append(dict(binding, event="review" if day == 18 else "checkpoint", key=action,
                            claim_key=action, run_id=action, stage="tests_passed", at=stamp(32,day),
                            verdict="approve", producer="codex-scheduled", evidence=["offline"]))
    res = dict(binding, event="reserve", kind="merge", day="2026-12-18", pr=191, at=stamp(33),
               key=f"merge:2026-12-18:191:{head}", impact_keys=["source:pony_news_structured"], supersedes_tokens=[])
    identity = dict(binding, pr=191, lane="fault", run_id="review", review=review_key(history,events,binding),
                    claim_key="review", reservation=res["key"])
    key = digest(identity)
    handoff = dict(identity, event="cloud_handoff", key=key, at=stamp(34),
                   until=stamp(39 if case == "expired" else 49))
    events.extend([res,handoff,dict(event="cloud_accepted", handoff=key, actions_run_id=42,
                  run_id="review", at=stamp(35)), dict(event="task_released",claim_key="review"),
                  dict(event="run_finished",run_id="review",at=stamp(36))])
    if case == "freeze":
        events.append(dict(event="release_freeze"))
    pr = dict(number=191, state="open", merged=False, mergeable=True, mergeable_state="clean",
              draft=False, head=dict(sha=head, repo=dict(full_name=repo),ref="codex/development-190"),
              base=dict(ref="main",sha=base),body="Primary task: Refs #190")
    attempts, checks = [], []
    class Client:
        lane = "fault"
        def events(self, issue=None):
            return history if issue else events
        def main_sha(self):
            return "d"*40 if case == "changed" else base
        def paginate(self, path):
            return [dict(type="required_status_checks",parameters=dict(
                strict_required_status_checks_policy=case!="not_strict",
                required_status_checks=[dict(context=k,integration_id=15368)
                                        for k in ("validate","project-task-gate")]))]
        def api(self, path):
            if "/pulls/" in path:
                return pr.copy()
            if "check-runs" in path:
                checks.append(path)
                rows = [dict(id=i, head_sha=head,name=name,status="completed",conclusion="success",
                             app=dict(id=15368,slug="github-actions"),
                             details_url=f"https://github.com/{repo}/actions/runs/{i}/job/{i}")
                        for i,name in enumerate(("validate","project-task-gate"),1)]
                if case=="new_ci" and len(checks)>=2:
                    rows.append(dict(rows[0],id=3,status="queued",conclusion=None))
                return dict(total_count=len(rows),check_runs=rows)
            if path.endswith("/42"):
                return dict(id=42, event="workflow_dispatch", run_attempt=1, head_branch="main",
                            head_sha=base, path=".github/workflows/development-merge.yml",
                            actor=dict(login=policy["trusted_actors"][0]),repository=dict(full_name=repo),
                            display_title="digest-"+key if case!="wrong_run" else "digest-other")
            gate = path.endswith("/2")
            return dict(event="pull_request", head_sha=head, repository=dict(full_name=repo),
                        head_repository=dict(full_name=repo),pull_requests=[pr],display_title="Project gate PR 191 ready_for_review ready",
                        path=".github/workflows/robtaxi-"+("project-governance" if gate else "pr-checks")+".yml")

    def command(args, **kwargs):
        if args[0] == "git":
            if args[1] == "show":
                return json.dumps({"sources":[{"id":"pony_news_structured", "url":args[2][:40]}]})
            assert "checkout" not in args
            return base
        assert args[:4] == ["gh","api","--method","PUT"]
        assert json.loads(kwargs["stdin"])["sha"] == head
        attempts.append(args)
        if case != "no_merge":
            pr.update(merged=True, state="closed", merged_by=dict(login="github-actions[bot]"),
                      merged_at=stamp(40),merge_commit_sha="f"*40)
        if case in {"response_lost","no_merge"}:
            raise DevelopmentError("timeout")
    def gate(*args):
        if case == "paused":
            raise DevelopmentError("暂停")
        return dict(binding, paths=["sources.json"], production=dict(kind="source", source_id="pony_news_structured"))
    client = Client()
    client.policy, client.repo = policy, repo
    monkeypatch.setattr(cloud,"github_gate",gate)
    monkeypatch.setattr(cloud,"run",command)
    receipt = {}
    if case in {"success","response_lost"}:
        cloud.execute(client,key,42,base,receipt)
        assert receipt["stage"] == "merged" and receipt["merge_sha"] == pr["merge_commit_sha"]
        check_recovery(pr,res,events)
        with pytest.raises(DevelopmentError):
            cloud.execute(client,key,42,base,{})
        assert len(attempts) == 1
    else:
        with pytest.raises(DevelopmentError):
            cloud.execute(client,key,42,base,receipt)
        assert len(attempts) == int(case == "no_merge")
        assert receipt.get("merged") is not True



def test_handoff_reuses_existing_dispatch_when_response_lost(monkeypatch):
    from types import SimpleNamespace
    from app import development_transfer as transfer
    from app.development_cycle import load_policy
    now = datetime.now(timezone.utc)
    control, dispatched = [], []
    policy = load_policy()
    client = SimpleNamespace(lane="product", repo=policy["repository"], policy=policy, run_id="independent",
        run_started={"trigger":"schedule"}, budget=SimpleNamespace(remaining=lambda:500,
        deadline=now+timedelta(seconds=500)), events=lambda *args:list(control),append=control.append)
    def send(*args,**kwargs):
        dispatched.append(args)
        return ""  # HTTP 回包丢失，只从列表核实已创建的运行
    def api(path):
        recorded = control[0]
        row = dict(event="workflow_dispatch",run_attempt=1,id=42,head_branch="main",
                   actor={"login":policy["trusted_actors"][0]},repository={"full_name":client.repo},
                   head_sha="b"*40,path=".github/workflows/development-merge.yml",
                   display_title="digest-"+recorded["key"])
        return dict(workflow_runs=[row]) if "?" in path else row
    client.gh,client.api = send,api
    lease = dict(action="review",contract_digest="c"*64,key="claim")
    result = dict(issue=75,head_sha="a"*40,base_sha="b"*40,contract_digest="c"*64)
    monkeypatch.setattr(transfer,"review_key",lambda *args:"signed")
    for _ in range(2):
        assert transfer.submit(client,lease,dict(number=225),result,"ref")["actions_run_id"] == 42
    assert len(dispatched) == 1
    assert [e["event"] for e in control] == ["cloud_handoff","cloud_accepted"]
    assert transfer.timestamp(control[0]["until"]) == client.budget.deadline-timedelta(seconds=120)
    with pytest.raises(DevelopmentError):
        transfer.submit(client,lease,dict(number=225),dict(result,head_sha="d"*40),"ref")


def test_local_cloud_path_can_only_handoff(monkeypatch):
    from scripts import development_delivery as delivery
    from app import development_transfer as transfer
    from test_development_delivery_flow import Server
    server = Server()
    server.policy["cloud_merge"] = True
    server.lane = "product"
    server.run_started = {"trigger":"schedule"}
    server.control[1]["contract_digest"] = "contract"
    server.control[1]["at"] = server.control[0]["at"]
    monkeypatch.setattr(delivery,"assert_trusted_checkout",lambda c: "a"*40)
    monkeypatch.setattr(delivery,"run",lambda *a,**kw: "a"*40)
    monkeypatch.setattr(delivery,"github_gate",lambda *args: dict(issue=69,production=dict(kind="task"),
                        contract_digest="contract",paths=["app/report.py"],head_sha="b"*40,base_sha="a"*40))
    monkeypatch.setattr(transfer,"review_key",lambda *args: "approval")
    monkeypatch.setattr(transfer,"submit",lambda *args: {"actions_run_id":123})
    result = delivery.merge(server,server.policy,116)
    assert result["cloud"]["actions_run_id"] == 123
    assert server.commands == [("pr","ready")]
    assert result["released"] == "release:task:today:69"
    assert not any(r["event"] in {"merge_attempt","delivery"} for r in server.control)
