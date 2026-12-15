"""通知故障注入；不连接外部消息渠道。"""
import json
from pathlib import Path
from urllib.error import HTTPError
from email.message import Message

import pytest

from app.development_notifications import (DeliveryFailure, HEADER, LEGACY_HEADER, drain, enqueue, notification,
                                         outbound_text, post_once, requested_notifications, send_channel, validate_receipt)
from app.development_policy import DevelopmentError
from app.development_runtime import GitHub, MARKER
from app.development_cycle import load_policy


class Ledger:
    def __init__(self):
        self.rows = [notification("daily:2026-10-27", "今日研发：等待生产验收。")]
    def events(self, _issue=None):
        return [dict(e) for e in self.rows]
    def append(self, event):
        self.rows.append(dict(event))


def test_enqueue_resumes_same_request_and_rejects_changed_body():
    client = Ledger()
    initial = len(client.rows)
    enqueue(client, "daily:2026-10-28", "日报")
    enqueue(client, "daily:2026-10-28", "日报")
    assert len(client.rows) == initial + 1
    with pytest.raises(DevelopmentError, match="冲突"):
        enqueue(client, "daily:2026-10-28", "另一份报告")


def test_provider_code_is_durable_without_raw_secret_or_response(monkeypatch):
    from app import notify_feishu
    monkeypatch.setenv("FEISHU_WEBHOOK_URL", "https://example.invalid/private-hook")
    def reject(*a, **kw): raise RuntimeError("code=19024, msg=Key Words Not Found PRIVATE_RESPONSE")
    monkeypatch.setattr(notify_feishu, "send_webhook", reject)
    ledger = Ledger()
    def sender(channel, text, key):
        if channel == "feishu": send_channel(channel, text, key)
    drain(ledger, sender=sender)
    receipt = next(e for e in ledger.rows if e.get("status") == "failed")
    assert receipt["provider_code"] == 19024 and receipt["error_category"] == "configuration"
    validate_receipt(receipt)
    assert "PRIVATE_RESPONSE" not in json.dumps(ledger.rows) and "private-hook" not in json.dumps(ledger.rows)
    with pytest.raises(DevelopmentError): validate_receipt({**receipt, "provider_code": "19024"})


def test_full_production_and_development_payload_comparison_uses_same_normalization(monkeypatch):
    from app import development_notifications as dev, notify_feishu
    monkeypatch.setenv("FEISHU_WEBHOOK_URL", "  https://example.invalid/webhook\n")
    monkeypatch.setenv("FEISHU_WEBHOOK_SECRET", " test-secret\n")
    monkeypatch.setattr(notify_feishu.time, "time", lambda: 100)
    payloads = []
    def capture(url, body, **kwargs):
        payloads.append((url, body, kwargs));return {"code": 0}
    text = notification("comparison", "完整请求只读对比")["text"]
    notify_feishu.send_webhook("https://example.invalid/webhook", "test-secret", text, "p" * 40, post=capture)
    monkeypatch.setattr(dev, "post_once", capture)
    dev.send_channel("feishu", text, "stable-event-key")
    production, development = payloads
    assert production[0] == development[0]
    for field in ("msg_type", "content", "timestamp", "sign"):
        assert production[1][field] == development[1][field]
    # 差异必须列出，不能把测试相等说成已确认机器人关键词规则。
    assert len(production[1]["uuid"]) == 40 and len(development[1]["uuid"]) == 64
    assert production[2] == development[2]


def test_real_production_title_is_shared_without_changing_digest_text():
    from app.editorial_digest import digest_title, render_digest_text
    title = digest_title("2026-10-28")
    assert title == "Robotaxi 与 L3/L4 每日重点｜统计日 2026-10-28"
    message = notification("test", "研发验证", at="2026-10-27T17:00:00Z")
    assert message["text"].splitlines()[0] == title
    assert "robtaxi" in message["text"]
    assert render_digest_text({"stat_date": "2026-10-28", "headline": "判断"}).splitlines()[0] == title


@pytest.mark.parametrize("old_style", ["legacy", "production_title"])
def test_confirmed_keyword_upgrades_old_requests_without_changing_identity_or_resending_success(old_style):
    client = Ledger()
    request = notification("keyword-acceptance", "固定正文", at="2026-10-27T08:03:00Z")
    if old_style == "legacy":
        request["text"] = LEGACY_HEADER + "\n固定正文"
    else:
        request["text"] = request["text"].replace("【研发闭环状态通知｜robtaxi】", "【研发闭环状态通知】")
    original = dict(request)
    client.rows = [request, {"event": "notification_receipt", "notification_key": request["key"], "channel": "wecom", "status": "success",
        "attempt": 1, "error_category": "", "at": "2026-10-28T03:11:54Z", "key": f"{request['key']}:wecom:1:success"}]
    calls = []
    def verified_sender(channel, text, key):
        assert "robtaxi" in text and text.endswith("固定正文")
        assert "统计日 2026-10-27" in text
        calls.append((channel, key))
    assert drain(client, sender=verified_sender)["complete"]
    assert calls == [("feishu", f"{request['key']}:feishu")]
    assert request == original and enqueue(client, request["event_id"], "固定正文") == original
    assert outbound_text({**request, "text": outbound_text(request)}) == outbound_text(request)
    drain(client, sender=lambda *_: pytest.fail("成功渠道不能重发"))


def test_legacy_failed_feishu_uses_production_title_without_resending_successful_wecom():
    client = Ledger()
    request = notification("legacy:2026-10-27", "旧状态正文", at="2026-10-27T08:03:00+00:00")
    request["text"] = LEGACY_HEADER + "\n旧状态正文"
    client.rows = [request, {"event": "notification_receipt", "notification_key": request["key"], "channel": "wecom", "status": "success",
        "attempt": 1, "error_category": "", "at": "2026-10-28T03:11:54+00:00", "key": f"{request['key']}:wecom:1:success"}]
    calls = []
    result = drain(client, sender=lambda channel, text, key: calls.append((channel, text, key)))
    assert result["complete"] and len(calls) == 1 and calls[0][0] == "feishu"
    assert calls[0][1].startswith("Robotaxi 与 L3/L4 每日重点｜统计日 2026-10-27")
    assert calls[0][1].endswith("旧状态正文")
    assert enqueue(client, "legacy:2026-10-27", "旧状态正文") == request


def test_cross_day_enqueue_keeps_original_title_date_and_identity():
    client = Ledger()
    original = notification("old-day", "固定正文", at="2026-10-20T02:00:00Z")
    client.rows.append(original)
    assert enqueue(client, "old-day", "固定正文") == original


def test_feishu_rejection_does_not_block_wecom_and_success_not_repeated():
    client, calls = Ledger(), []
    def send(channel, text, key):
        calls.append(channel)
        assert text.startswith(HEADER)
        if channel == "feishu":
            raise DeliveryFailure("failed", "configuration")
    first = drain(client, sender=send)
    assert calls == ["feishu", "wecom"]
    assert first["results"][0]["status"] == "partial" and not first["complete"]
    calls.clear()
    assert drain(client, sender=lambda *args: calls.append(args[0]))["complete"]
    assert calls == ["feishu"]
    drain(client, sender=lambda *_: pytest.fail("成功渠道不能重发"))


def test_unknown_result_not_retried_and_other_channel_explains():
    client, calls = Ledger(), []
    def send(channel, text, key):
        calls.append((channel, text))
        if channel == "feishu":
            raise DeliveryFailure("unknown", "unknown")
    result = drain(client, sender=send)
    assert result["results"][0]["channels"] == {"feishu": "unknown", "wecom": "success"}
    assert "结果未知" in calls[-1][1]
    drain(client, sender=lambda *_: pytest.fail("未知结果不能盲重发"))


def test_process_crash_after_send_intent_is_unknown_on_restart():
    client = Ledger()
    def crash(*_):
        raise KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        drain(client, sender=crash)
    assert client.rows[-1]["status"] == "sending"
    calls = []
    result = drain(client, sender=lambda channel, *_: calls.append(channel))
    assert calls == ["wecom"]
    assert result["results"][0]["channels"]["feishu"] == "unknown"


def test_lost_success_receipt_cannot_cause_duplicate_send():
    client = Ledger()
    append = client.append
    def fail_receipt(event):
        if event.get("status") == "success":
            raise DevelopmentError("正式状态失联")
        append(event)
    client.append = fail_receipt
    with pytest.raises(DevelopmentError):
        drain(client, sender=lambda *_: None)
    client.append = append
    calls = []
    result = drain(client, sender=lambda channel, *_: calls.append(channel))
    assert calls == ["wecom"]
    assert not result["complete"]


def test_failed_intent_prevents_external_send():
    client = Ledger()
    def unavailable(_):
        raise DevelopmentError("写入失败")
    client.append = unavailable
    with pytest.raises(DevelopmentError):
        drain(client, sender=lambda *_: pytest.fail("持久记录失败不能发送"))


def test_transient_retry_delays_and_total_attempt_limit():
    client, calls, waits = Ledger(), [], []
    def send(channel, *_):
        calls.append(channel)
        raise DeliveryFailure("failed", "connection")
    result = drain(client, sender=send, sleep=waits.append)
    assert calls == ["feishu"] * 3 + ["wecom"] * 3
    assert waits == [30, 90, 30, 90]
    assert not result["complete"]


@pytest.mark.parametrize("retry_after", [None, 900])
def test_rate_limit_without_safe_delay_or_outside_budget_is_not_retried(retry_after):
    calls = []
    def send(channel, *_):
        calls.append(channel)
        raise DeliveryFailure("failed", "rate_limit", retry_after)
    drain(Ledger(), sender=send, sleep=lambda _: pytest.fail("不应等待"))
    assert calls == ["feishu", "wecom"]


def test_remote_retry_after_is_respected():
    calls, waits = [], []
    def send(channel, *_):
        calls.append(channel)
        if len(calls) == 1:
            raise DeliveryFailure("failed", "rate_limit", 60)
    assert drain(Ledger(), sender=send, sleep=waits.append)["complete"]
    assert waits == [60]


def test_missing_channel_credentials_fail_not_skip(monkeypatch):
    for name in ("FEISHU_WEBHOOK_URL", "WECOM_WEBHOOK_URL"):
        monkeypatch.delenv(name, raising=False)
    result = drain(Ledger())
    assert result["results"][0]["status"] == "failed"


def test_keyword_rejection_is_sanitized_and_known_prefix_retained(monkeypatch):
    monkeypatch.setenv("FEISHU_WEBHOOK_URL", "https://example.invalid/SECRET")
    def rejected(*a, **k):
        raise RuntimeError("send webhook failed: code=19024, msg=Key Words Not Found SECRET")
    monkeypatch.setattr("app.notify_feishu.send_webhook", rejected)
    with pytest.raises(DeliveryFailure) as failure:
        send_channel("feishu", HEADER, "id")
    assert failure.value.category == "configuration" and "SECRET" not in str(failure.value)


def test_http_rate_limit_preserves_retry_after_without_leaking_url(monkeypatch):
    headers = Message(); headers["Retry-After"] = "75"
    def limited(*a, **k):
        raise HTTPError("https://example.invalid/SECRET", 429, "limited", headers, None)
    monkeypatch.setattr("app.development_notifications.urlopen", limited)
    with pytest.raises(DeliveryFailure) as failure:
        post_once("https://example.invalid/SECRET", {}, timeout=20, retries=1)
    assert failure.value.retry_after == 75 and "SECRET" not in str(failure.value)


def test_transport_preserves_production_utf8_keywords(monkeypatch):
    from app.common import http_post_json
    captured = []
    class Response:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self): return b'{"code":0}'
    def accept(request, **kwargs):
        captured.append(request.data)
        return Response()
    monkeypatch.setattr("app.common.urlopen", accept)
    monkeypatch.setattr("app.development_notifications.urlopen", accept)
    payload = {"msg_type": "text", "content": {"text": "每日重点：研发状态与自检"}}
    http_post_json("https://example.invalid", payload, retries=1)
    post_once("https://example.invalid", payload, timeout=20, retries=1)
    assert captured[0] == captured[1]
    assert "每日重点".encode("utf-8") in captured[1]


def test_only_latest_legacy_heartbeat_is_recovered():
    events = [{"event": "heartbeat_status", "status": status, "at": date}
              for status, date in [("stale", "2026-10-01T00:00:00Z"), ("healthy", "2026-10-02T00:00:00Z")]]
    requests = requested_notifications(events)
    assert len(requests) == 1 and "已恢复" in requests[0]["text"]
    assert requests == requested_notifications(events)


def test_bot_receipt_is_allowed_but_contract_is_still_rejected(monkeypatch):
    client = GitHub(load_policy())
    ledger = Ledger();drain(ledger, sender=lambda *_: None)
    receipt = next(e for e in ledger.rows if e.get("status") == "success")
    validate_receipt(receipt)
    def comments(event):
        return [{"body": f"<!-- {MARKER}\n{json.dumps(event)}\n-->", "user": {"login": "github-actions[bot]"}, "created_at": "2026-10-27T00:00:00Z"}]
    monkeypatch.setattr(client, "paginate", lambda _: comments(receipt))
    assert client.events()[0]["status"] == "success"
    monkeypatch.setattr(client, "paginate", lambda _: comments({"event": "contract"}))
    with pytest.raises(DevelopmentError, match="越权"):
        client.events()
    receipt["channel"] = "anything"
    with pytest.raises(DevelopmentError):
        validate_receipt(receipt)


def test_notification_only_workflow_cannot_run_review_model():
    text = (Path(__file__).resolve().parents[1] / ".github/workflows/robtaxi-agent-review.yml").read_text()
    # 不引入运行时YAML依赖；核对实际工作流两条隔离路径和末尾失败门禁。
    notification_job, review_job = text.split("  review:\n", 1)
    assert "inputs.notification_only != true" in review_job
    assert "DEEPSEEK_API_KEY" not in notification_job
    assert "steps.delivery.outcome != 'success'" in notification_job
    assert "cancel-in-progress: false" in text


# C 只观察两个研发入口。所有网络、通知和记录写入均在内存模拟。
def _summary(day):
    return json.dumps({"day": day, "verdict": "三个班次都跑完了，还没有新的上线成果。",
                       "fault": "小马智行已经改好代码，还要看两次正式抓取。",
                       "product": "有一项需求准备好了，尚未上线。", "block": "等待独立审核。",
                       "next": "明早检查来源是否恢复。", "decision": "无"}, ensure_ascii=False)


def _review_env(monkeypatch, date):
    from datetime import datetime, timezone, timedelta
    from app import development_notifications as dev
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, date, 8, 15, tzinfo=timezone(timedelta(hours=8))).astimezone(tz)
    monkeypatch.setattr(dev, "datetime", Clock)
    policy = load_policy()
    for key, value in dict(GITHUB_ACTIONS="true", GITHUB_EVENT_NAME="workflow_dispatch",
                           GITHUB_REPOSITORY=policy["repository"], GITHUB_ACTOR=policy["project_owner"],
                           GITHUB_REF="refs/heads/main", NOTIFICATION_ONLY="true").items():
        monkeypatch.setenv(key, value)
    ledger = Ledger()
    ledger.policy, ledger.repo = policy, policy["repository"]
    return ledger


@pytest.mark.parametrize("date,day", [(18, 3), (21, 6), (25, 10)])
def test_ab_review_cli_to_cloud_only_sends_feishu_once(monkeypatch, capsys, date, day):
    import sys
    from app import development_cycle as cycle, development_outcomes as outcomes
    ledger = _review_env(monkeypatch, date)
    calls, sent = [], []
    def gh(*args, stdin):
        assert args == ("workflow", "run", "robtaxi-agent-review.yml", "--repo", ledger.repo, "--ref", "main", "--json")
        calls.append(json.loads(stdin))
    ledger.gh = gh
    monkeypatch.setattr("app.development_runtime.GitHub", lambda policy: ledger)
    monkeypatch.setattr(cycle, "assert_trusted_checkout", lambda client: "a" * 40)
    monkeypatch.setattr(cycle, "initialize_run", lambda *a, **kw: pytest.fail("不得借用 A、B 租约"))
    monkeypatch.setattr(sys, "argv", ["development_outcomes", "ab-review", "--summary", _summary(day)])
    assert outcomes.main() == 0
    queued = json.loads(capsys.readouterr().out)
    assert queued["feishu"] == "pending" and len(ledger.rows) == 1
    assert calls == [{"notification_only": "true", "ab_review": _summary(day)}]
    for _ in range(2):
        result = drain(ledger, ab_review=calls[0]["ab_review"], sender=lambda *a: sent.append(a))
        assert result["complete"] and result["results"][0]["channels"] == {"feishu": "success"}
    assert len(sent) == 1 and sent[0][0] == "feishu" and f"第 {day} 天" in sent[0][1]
    assert "小马智行" in sent[0][1] and "需要你决定  无" in sent[0][1]
    assert all(r["notification_key"] == queued["notification_key"] for r in ledger.rows[1:])
    assert [r["status"] for r in ledger.rows[1:]] == ["sending", "success"]
    assert outcomes.main() == 0 and len(calls) == 1
    assert json.loads(capsys.readouterr().out)["feishu"] == "success"
    # 原日报依然发往两渠道，既不漏发也不会把阶段总结补给企微。
    regular = []
    drain(ledger, sender=lambda *a: regular.append(a))
    assert {a[0] for a in regular} == {"feishu", "wecom"} and len(regular) == 2
    assert all("研发复盘" not in a[1] for a in regular)


def test_ab_review_reserves_keys_and_unknown_never_retries(monkeypatch):
    from app.development_notifications import submit_acceptance
    ledger = _review_env(monkeypatch, 18)
    reserved = "ab-review:2026-12-15:3"
    with pytest.raises(DevelopmentError):
        enqueue(ledger, reserved, "不能作为普通消息入队")
    assert not requested_notifications([notification(reserved, "误入队的旧请求")])
    sent = []
    def interrupt(*args):
        sent.append(args)
        raise SystemExit()
    with pytest.raises(SystemExit):
        drain(ledger, ab_review=_summary(3), sender=interrupt)
    assert submit_acceptance(ledger, _summary(3))["feishu"] == "sending"
    for _ in range(2):
        result = drain(ledger, ab_review=_summary(3), sender=interrupt)
        assert not result["complete"]
    assert len(sent) == 1 and submit_acceptance(ledger, _summary(3))["feishu"] == "unknown"


@pytest.mark.parametrize("date,day", [(15, 3), (17, 3), (19, 3), (18, 6), (22, 7), (29, 14), (30, 10)])
def test_ab_review_rejects_wrong_date_or_milestone(monkeypatch, date, day):
    ledger = _review_env(monkeypatch, date)
    with pytest.raises(DevelopmentError):
        drain(ledger, ab_review=_summary(day), sender=lambda *a: pytest.fail("不应发送"))
    assert len(ledger.rows) == 1


@pytest.mark.parametrize("key,value", [("GITHUB_ACTOR", "other"), ("GITHUB_REF", "refs/heads/other"),
                                      ("GITHUB_REPOSITORY", "other/repo"), ("GITHUB_EVENT_NAME", "schedule"),
                                      ("NOTIFICATION_ONLY", "false"), ("GITHUB_ACTIONS", "false")])
def test_ab_review_requires_approved_dispatch(monkeypatch, key, value):
    ledger = _review_env(monkeypatch, 18)
    monkeypatch.setenv(key, value)
    with pytest.raises(DevelopmentError):
        drain(ledger, ab_review=_summary(3), sender=lambda *a: pytest.fail("不应发送"))
    assert len(ledger.rows) == 1


def test_ab_review_rejects_untrusted_or_malformed_text():
    from app.development_notifications import acceptance_message
    from datetime import datetime
    at = datetime.fromisoformat("2026-12-18T08:15:01+08:00")
    with pytest.raises(DevelopmentError):
        acceptance_message(_summary(3), at.replace(hour=8, minute=14))
    for change in [{"extra": "额外字段"}, {"verdict":"网址 https://example.org"}, {"block": "敏感信息\n日志"},
                   {"fault":"超长" * 101}, {"next": "   "}, {"product": None}, {"decision": "token"}]:
        with pytest.raises(DevelopmentError):
            acceptance_message(json.dumps({**json.loads(_summary(3)), **change}), at)


def test_ab_review_workflow_has_no_new_schedule_or_model():
    text = (Path(__file__).resolve().parents[1] / ".github/workflows/robtaxi-agent-review.yml").read_text()
    notification_job, review_job = text.split("  review:\n", 1)
    assert 'AB_REVIEW: $' in notification_job and 'NOTIFICATION_ONLY: $' in notification_job
    assert "!inputs.ab_review && secrets.WECOM_WEBHOOK_URL" in notification_job
    assert "inputs.notification_only != true && !inputs.ab_review" in review_job
    assert text.count("- cron:") == 1 and 'cron: "30 2 * * *"' in text
