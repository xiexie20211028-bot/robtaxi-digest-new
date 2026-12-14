"""把总盘中的正式需求补成可领取的工程单。只补缺失内容，保留已有排期。"""
import json
import re
from datetime import datetime, timezone

from scripts.validate_project_task import DEFAULT_CONFIG, _required_sections, _section_has_content, load_config

from .development_policy import digest, require

PRODUCT_TYPES = {"需求", "优化", "技术债"}
EXCLUDED = {"robtaxi-health", "health-alert", "robtaxi-repair", "agent-rollout-review"}


def is_product(task, policy):
    labels = set(task["labels"])
    if labels & EXCLUDED or task.get("lane") == "fault" or task["number"] in {
            policy["control_issue"], policy["product_intake_after"]}:
        return False
    if task["number"] <= policy["product_intake_after"]:
        # 老事项仅沿用已排期的工程单。迁移前暂存的想法不自动开工。
        return task["type"] in PRODUCT_TYPES and task.get("status") != "Inbox"
    return (task.get("author") in policy["trusted_actors"] and
            task.get("type") in PRODUCT_TYPES | {None})


def intake_key(task):
    return digest([task["number"], task["title"], task.get("body"), task.get("fields"),
                   task["assignees"], sorted(task["labels"]), task["blockers"]])


def incomplete(task):
    config = load_config(DEFAULT_CONFIG)
    fields = task["fields"]
    body = task.get("body") or ""
    return (not task["assignees"] or any(not fields.get(name) for name in config["required_fields"])
            or any(not _section_has_content(body, name) for name in _required_sections(config, task.get("risk")))
            or not re.search(r"(?m)^- \[[ xX]\] .+", body))


def needs_intake(task, policy):
    if not is_product(task, policy) or task["state"] != "OPEN":
        return False
    held = {policy["labels"][name] for name in ("human", "paused")}
    if held.intersection(task["labels"]) or task["blockers"]:
        return False
    if task.get("status") not in {"Inbox", "待办", None}:
        return False
    if task.get("open_pr") or task.get("contract") or task.get("awaiting_production"):
        return False
    if task.get("author") not in policy["trusted_actors"]:
        return False
    if task["number"] <= policy["product_intake_after"] and task.get("target") not in {"本周", "本月", "持续"}:
        return False
    return incomplete(task)


def prepare_product(client, number, payload):
    require(client.lane == "product" and client.budget.remaining() > 120, "需求整理需要有效的需求执行时段")
    task = next((t for t in client.tasks() if t["number"] == number), None)
    require(task and needs_intake(task, client.policy), "仅能整理当前可交办、未暂停的新正式需求")
    require(payload.get("input_digest") == intake_key(task), "需求在整理期间发生变化，重新读取原单")
    history = client.events(number)
    require(not any(e.get("event") == "contract" for e in history), "已有执行记录，按原任务接续")
    require(not any(p.get("state") in {"OPEN", "MERGED"} for p in client.issue_pulls(number)),
            "已有关联 PR，请先对账")
    reason = payload.get("hold")
    if reason:
        require(isinstance(reason, str) and 0 < len(reason.strip()) <= 500, "缺少待确认原因")
        key = f"intake-hold:{number}:{intake_key(task)}"
        if not any(e.get("key") == key for e in history):
            client.append({"event": "intake_hold", "key": key, "issue": number,
                           "run_id": client.run_id, "reason": reason,
                           "at": datetime.now(timezone.utc).isoformat()}, number)
        if task["status"] in {None, "Inbox"}:
            client.set_project_status(number, "待办")
        client.label(number, "human")
        return {"issue": number, "held": reason}
    # 编号、归属、负责人和状态均来自真实总盘与策略，不采信输入文件中的身份。
    values = {"Task Type": "需求", "Target": "本周", "Priority": payload.get("priority", "P2"),
              "Change Risk": payload.get("risk"), "Route": payload.get("route")}
    fields = task["fields"]
    required = _required_sections(load_config(DEFAULT_CONFIG), fields.get("Change Risk") or values["Change Risk"])
    body = task.get("body") or ""
    sections = payload.get("sections", {})
    for name in required:
        if _section_has_content(body, name) and (name != "验收标准" or re.search(r"(?m)^- \[[ xX]\] .+", body)):
            continue
        value = sections.get(name)
        require(isinstance(value, str) and value.strip() and len(value) <= 3000 and
                not re.search(r"(?m)^## |<!--", value), f"缺少或无效的章节 {name}")
        if name == "验收标准":
            require(re.search(r"(?m)^- \[ \] .+", value), "验收标准须有可验证清单")
        header = re.search(rf"(?m)^## {re.escape(name)}[ \t]*$", body)
        if header:
            body = body[:header.end()] + "\n" + value.strip() + "\n" + body[header.end():]
        else:
            body = body.rstrip() + f"\n\n## {name}\n{value.strip()}\n"
    owner = client.policy["project_owner"]
    project_number = str(client.policy["project_number"])
    metadata = json.loads(client.gh_read("project", "field-list", project_number, "--owner", owner, "--format", "json"))
    options = {(f["name"], o["name"]): (f["id"], o["id"]) for f in metadata["fields"] for o in f.get("options", [])}
    updates = [(name, v) for name, v in values.items() if not fields.get(name)]
    require(all(isinstance(v, str) and (k, v) in options for k, v in updates), "需求的风险、路线或优先级无效")
    if updates:
        project = json.loads(client.gh_read("project", "view", project_number, "--owner", owner, "--format", "json"))
        for pair in updates:
            field_id, option_id = options[pair]
            client.gh("project", "item-edit", "--project-id", project["id"], "--id", task["item_id"],
                      "--field-id", field_id, "--single-select-option-id", option_id)
    # 写前再读，响应不确定时下一轮补缺，不重发已有说明。
    live = client.task(number)
    require(live["state"] == "OPEN" and live.get("body") == task.get("body")
            and live["status"] == task["status"] and set(live["labels"]) == set(task["labels"])
            and not live["blockers"], "需求状态变化，请重新派工")
    if not live["assignees"]:
        client.gh("issue", "edit", str(number), "--repo", client.repo, "--add-assignee", owner)
    if body != (task.get("body") or ""):
        client.gh("issue", "edit", str(number), "--repo", client.repo, "--body-file", "-", stdin=body)
    if task["status"] in {None, "Inbox"}:
        client.set_project_status(number, "待办")
    confirmed = next((t for t in client.tasks() if t["number"] == number), None)
    require(confirmed and not incomplete(confirmed), "需求资料尚未全部写入，等待重新核对")
    client.append({"event": "intake_ready", "issue": number, "key": f"intake-ready:{number}:{intake_key(confirmed)}",
                   "run_id": client.run_id, "at": datetime.now(timezone.utc).isoformat()}, number)
    return {"issue": number, "prepared": True}
