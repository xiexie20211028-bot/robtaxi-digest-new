from app.development_digest import channel_summary, stage_summary, stop_summary
from app.development_policy import digest


def test_summary_is_not_merge():
    row = dict(claimed_here=[222], uploaded_here=[190], transferred_here=[75],
               observations=[dict(issue=190,remaining=1)], slot="21:30",budget_seconds_remaining=808,
               stop_reason="等待复核")
    text = stage_summary([row,row])
    assert text.count("上传#190") == 1 and "云端接收#75" in text
    assert "还差1次" in text and "合并" not in text
    assert "余13分，等待复核" in stop_summary([row])
    assert "还差" not in stage_summary([row,dict(online_verified=[190])])


def test_only_matching_channel_receipts():
    day = "2026-12-16"
    event = dict(event="notification_receipt", notification_key="notification:"+digest("daily:"+day),
                 channel="wecom",status="success",attempt=1)
    assert "未确认" in channel_summary([event],"2026-12-17")
    assert channel_summary([event,dict(event,channel="feishu",status="unknown"),
                            dict(event,status="sending")], day) == "飞书未知、企微成功"
