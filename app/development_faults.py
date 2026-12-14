"""故障工程单的正式状态。标签仅用于检索，授权依赖可信登记和原始自检。"""
from __future__ import annotations

from datetime import datetime, timezone
import re

from .development_policy import DevelopmentError, digest
from .health_issue import _stable_incident_id, incident_marker, resolve_issue_for_incident

REPAIR_LABEL = "robtaxi-repair"
ALERT_LABELS = {"robtaxi-health", "health-alert"}
# 保留已确认的工程单、原始告警与开发分支关系，迁移不重建任何一项。
HISTORICAL = {
    57:  (98, 184, "source:singapore_lta_news_structured:low_date_parse_rate"),
    58:  (96, 185, "source:zoox_news_structured:consecutive_empty_listing"),
    146: (125, 186, "source:mobileye_news_structured:consecutive_empty_listing"),
    175: (174, 187, "source:may_mobility_news_structured:consecutive_empty_listing"),
    190: (189, 191, "source:pony_news_structured:consecutive_empty_listing"),
}
STAGES = {"待办", "开发中", "待验证", "观察中", "已完成"}
REPOSITORY_ISSUE = """query($owner:String!, $name:String!, $number:Int!) {
  repository(owner:$owner,name:$name){ issue(number:$number){
    number title body state createdAt author{login} repository{nameWithOwner}
    assignees(first:1){totalCount}
    labels(first:100){nodes{name} pageInfo{hasNextPage}}
    blockedBy(first:100){totalCount nodes{number state repository{nameWithOwner}}}
  }}
}"""


class FaultRecordError(DevelopmentError):
    """单项不可用于领取，不混同凭据、传输、预算等公共错误。"""


def require(condition, message):
    if not condition:
        raise FaultRecordError(message)


def labels(row):
    values = row.get("labels", [])
    if isinstance(values, dict):
        values = values["nodes"]
    return {v if isinstance(v, str) else v["name"] for v in values}


def managed_issue(row):
    return bool(row.get("number") in HISTORICAL or labels(row) & (ALERT_LABELS | {REPAIR_LABEL})
                or "<!-- robtaxi-health-loop-incident:" in (row.get("body") or ""))


def repository_issue(client, number):
    owner, name = client.repo.split("/")
    data = client.api("graphql", payload={"query": REPOSITORY_ISSUE, "variables": {
        "owner": owner, "name": name, "number": number}}, read_only=True)
    return verified_issue(client, number, data)


def verified_issue(client, number, data):
    issue = ((data.get("data") or {}).get("repository") or {}).get("issue")
    require(not data.get("errors") and issue and issue["number"] == number
            and issue["repository"]["nameWithOwner"] == client.repo, "无法确认仓库工程单")
    require(not issue["labels"]["pageInfo"]["hasNextPage"], "工程单标签列表被截断")
    dependencies = issue["blockedBy"]
    require(dependencies["totalCount"] == len(dependencies["nodes"])
            and all(d["repository"]["nameWithOwner"] == client.repo for d in dependencies["nodes"]),
            "工程单依赖不完整或需要跨仓库核对")
    return issue


def validate_alert(alert, key):
    kind, subject, reason = key.split(":", 2)
    source = subject if kind == "source" else ""
    marker = incident_marker(_stable_incident_id(subject, source, reason))
    body = alert.get("body") or ""
    author = (alert.get("user") or alert.get("author") or {}).get("login")
    require(author in {"github-actions[bot]", "app/github-actions"}
            and "robtaxi-health" in labels(alert) and marker in body.splitlines()
            and re.match(r"<!-- robtaxi-health-run:\d+ -->", body),
            "修复任务缺少对应的 GitHub Actions 自检证据")
    try:
        resolve_issue_for_incident([alert], _stable_incident_id(subject, source, reason),
                                   source_id=source, reason_code=reason)
    except ValueError as exc:
        raise FaultRecordError(str(exc)) from exc


def registration(client, issue, key, alert, fields, *, project_item=None):
    require((issue.get("author") or {}).get("login") in client.policy["trusted_actors"]
            and not labels(issue) & ALERT_LABELS, "故障任务身份或创建者不可信")
    require(re.fullmatch(r"(source|check):[a-z0-9_.-]+:[a-z0-9_.-]+", key), "异常身份不完整")
    validate_alert(alert, key)
    historical = HISTORICAL.get(issue["number"])
    if historical:
        require((alert["number"], key) == (historical[0], historical[2]), "历史故障映射冲突")
    else:
        require(f"<!-- robtaxi-health-loop-incident:{key} -->" in (issue.get("body") or "").splitlines(),
                "工程单缺少匹配的建单标记")
    require(fields["Change Risk"] in {"Medium", "High"} and fields["Priority"] in {"P0", "P1"}
            and fields["Status"] in STAGES and fields["Target"] in {"本周", "下周", "本月", "未来", "持续"}
            and fields["Route"] == "共同" and fields["Task Type"] == "Bug", "故障工程字段无效")
    require(key.startswith("source:") or fields["Change Risk"] == "High", "非来源故障需要高风险复核")
    binding = {"issue": issue["number"], "incident_key": key, "alert_issue": alert["number"],
               "fields": {k: fields[k] for k in ("Status", "Priority", "Change Risk", "Task Type", "Route", "Target")}}
    if historical:
        binding["pr"] = historical[1]
        require(isinstance(project_item, str) and project_item.startswith("PVTI_"), "历史故障缺少原大盘事项 ID")
        binding["project_item"] = project_item
    return {"event": "fault_registered", "key": "fault:" + digest(binding), "binding": binding}


def fault_state(events, number):
    try:
        return _history(events, number)
    except (KeyError, TypeError, ValueError) as exc:
        raise FaultRecordError("故障记录缺失或损坏，需核对原单") from exc


def _history(events, number):
    current = {}
    for event in events:
        if event["event"] == "fault_registered":
            binding = event["binding"]
            require(binding["issue"] == number and event["key"] == "fault:" + digest(binding)
                    and (not current or current["binding"] == binding), "故障登记不一致，需核对原单")
            if not current:
                current = {"binding": binding, "status": binding["fields"]["Status"], "key": event["key"]}
        elif event["event"] == "fault_status" and event["key"] != current.get("key"):
            change = {k: event[k] for k in ("issue", "previous", "status")}
            require(current and event["issue"] == number and event["previous"] == current["key"]
                    and event["key"] == "fault-status:" + digest(change)
                    and event["status"] in STAGES, "故障单状态不连续")
            if current["status"] == "已完成" and event["status"] == "待办":
                # 只取重开这次正式评论的服务端时间，不把普通退修当成新的复发。
                current["reopened_at"] = event.get("_created_at") or event["at"]
            current.update(status=event["status"], key=event["key"])
    return current


def load_fault(client, issue):
    require(REPAIR_LABEL in labels(issue), "故障工程单尚未登记")
    state = fault_state(client.events(issue["number"]), issue["number"])
    require(state, "缺少可信故障登记，不能只按标签领取")
    binding = state["binding"]
    alert = client.api(f"repos/{client.repo}/issues/{binding['alert_issue']}")
    verified = registration(client, issue, binding["incident_key"], alert, binding["fields"],
                            project_item=binding.get("project_item"))
    require(verified["binding"] == binding, "故障单关联的告警已变化")
    return state


def fault_item(client, issue):
    state = load_fault(client, issue)
    binding = state["binding"]
    fields = {**binding["fields"], "Status": state["status"]}
    return {"content": issue, "fieldValues": {"nodes": [
        {"field": {"name": k}, "name": v} for k, v in fields.items()]},
        "incident_key": binding["incident_key"], "alert_issue": binding["alert_issue"],
        "reopened_at": state.get("reopened_at")}


def set_status(client, issue, status):
    require(status in STAGES, "未知故障阶段")
    require(not labels(issue).intersection({"automation:paused", "automation:human"}), "故障已暂停或待人工处理")
    state = load_fault(client, issue)
    if state["status"] == status:
        return
    change = {"issue": issue["number"], "previous": state["key"], "status": status}
    client.append({**change, "event": "fault_status", "key": "fault-status:" + digest(change),
                   "run_id": client.run_id, "at": datetime.now(timezone.utc).isoformat()}, issue["number"])


def register(client, issue, key, alert, fields, *, project_item=None):
    """先登记可信证据再加筛选标签；被中断后从已落账的步骤继续。"""
    number = issue["number"]
    state = fault_state(client.events(number), number)
    record = registration(client, issue, key, alert, state["binding"]["fields"] if state else fields,
                          project_item=project_item or state.get("binding", {}).get("project_item"))
    if state:
        require(state["binding"] == record["binding"], "该故障已有其他正式绑定")
        require(fields["Change Risk"] != "High" or state["binding"]["fields"]["Change Risk"] == "High",
                "风险已提高，需复核故障任务")
    else:
        client.append({**record, "run_id": client.run_id, "at": datetime.now(timezone.utc).isoformat()}, number)
    if REPAIR_LABEL not in labels(issue):
        client.api(f"repos/{client.repo}/issues/{number}/labels", payload={"labels": [REPAIR_LABEL]})
