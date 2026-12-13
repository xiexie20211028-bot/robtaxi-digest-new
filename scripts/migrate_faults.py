"""只读预览五张原故障单。正式切换逐项登记后可逆归档，不修改暂停、PR 和正文。"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import development_faults as faults
from app.development_cycle import assert_trusted_checkout, load_policy
from app.development_policy import DevelopmentError, require, digest
from app.development_runtime import GitHub, repository_lock
from scripts.validate_project_task import primary_task_reference_from_pr_body

MIGRATION = "fault-migration-v1"


def is_archived(client, number, item_id):
    query = """query($id:ID!){node(id:$id){... on ProjectV2Item{
      id isArchived project{number owner{... on User{login}}}
      content{... on Issue{number repository{nameWithOwner}}}
    }}}"""
    data = client.api("graphql", payload={"query": query, "variables": {"id": item_id}}, read_only=True)
    item = (data.get("data") or {}).get("node")
    require(item and not data.get("errors") and item["id"] == item_id
            and item["project"]["number"] == client.policy["project_number"]
            and item["project"]["owner"]["login"] == client.policy["project_owner"]
            and item["content"]["number"] == number
            and item["content"]["repository"]["nameWithOwner"] == client.repo
            and type(item["isArchived"]) is bool, f"#{number} 原大盘事项身份无法确认")
    return item["isArchived"]


def archive(client, number, item_id, rollback):
    history = [e for e in client.events(number) if e.get("run_id") == MIGRATION
               and e["event"] in {"fault_archive_planned", "fault_archive_restored"} and e["item"] == item_id]
    planned = bool(history and history[-1]["event"] == "fault_archive_planned")
    if rollback and not planned:
        return
    archived = is_archived(client, number, item_id)
    require(not archived or planned, f"#{number} 已由其他操作归档，保持原样")
    record = {"item": item_id, "run_id": MIGRATION, "key": "archive:" + digest([item_id, len(history)])}
    if not rollback and not planned:
        client.append({**record, "event": "fault_archive_planned"}, number)
    if archived == rollback:
        client.gh("project", "item-archive", str(client.policy["project_number"]),
                  "--owner", client.policy["project_owner"], "--id", item_id, *(["--undo"] if rollback else []))
        require(is_archived(client, number, item_id) != rollback, f"#{number} 大盘归档状态待确认")
    if rollback:
        client.append({**record, "event": "fault_archive_restored"}, number)


def migrate(client, *, apply=False, rollback=False):
    require(not (apply and rollback), "迁移与回退不能同时执行")
    if apply or rollback:
        assert_trusted_checkout(client)
        require(client.api("user")["login"] in client.policy["trusted_actors"], "需要可信登记人")
    client.run_id = MIGRATION
    pending = []
    items = {}
    pulls = {} if rollback else {pr["number"]: pr for pr in client.pulls()}
    for number, (alert_number, pr_number, key) in faults.HISTORICAL.items():
        issue = faults.repository_issue(client, number)
        labels = faults.labels(issue)
        events = client.events(number)
        current = faults.fault_state(events, number)
        registered = any(e.get("event") == "fault_registered" and e.get("run_id") == MIGRATION for e in events)
        tagged = faults.REPAIR_LABEL in labels
        print(f"告警 #{alert_number} → 修复 #{number} → PR #{pr_number}  标签 {sorted(labels)}")
        if rollback:
            if registered and tagged:
                pending.append(number)
                items[number] = current["binding"]["project_item"]
            continue
        require(not tagged or registered, f"#{number} 已有非迁移标签，需核对")
        require(not current or registered, f"#{number} 已由其他流程接管，需核对")
        if registered and tagged:
            faults.load_fault(client, issue)
            items[number] = current["binding"]["project_item"]
            continue
        pr = pulls.get(pr_number)
        require(issue["state"] == "OPEN" and pr and pr["baseRefName"] == "main"
                and primary_task_reference_from_pr_body(pr["body"])[0] == number,
                f"#{number} 或原 PR 已变化，需核对后迁移")
        alert = client.api(f"repos/{client.repo}/issues/{alert_number}")
        task = client.task(number)  # 首次迁移以实时总盘为准。
        fields = task["fields"]
        items[number] = task["item_id"]
        binding = faults.registration(client, issue, key, alert, fields, project_item=items[number])["binding"]
        require(not is_archived(client, number, items[number]), f"#{number} 已归档，需先核对")
        require(not current or current["binding"] == binding, f"#{number} 与原始登记不一致")
        print(f"  原总盘 {items[number]}，继承 {binding['fields']}")
        pending.append((issue, key, alert, fields))
    if rollback:
        for number in pending:
            archive(client, number, items[number], True)
            client.gh("api", "-X", "DELETE", f"repos/{client.repo}/issues/{number}/labels/{faults.REPAIR_LABEL}")
            require(faults.REPAIR_LABEL not in faults.labels(faults.repository_issue(client, number)), "标签回退待核对")
    elif apply and pending:
        available = client.paginate(f"repos/{client.repo}/labels?per_page=100")
        if not any(row["name"] == faults.REPAIR_LABEL for row in available):
            client.api(f"repos/{client.repo}/labels", payload={
                "name": faults.REPAIR_LABEL, "color": "BFD4F2", "description": "关联自检告警的正式故障修复任务"})
        for issue, key, alert, fields in pending:
            faults.register(client, issue, key, alert, fields, project_item=items[issue["number"]])
            require(client.task(issue["number"])["incident_key"] == key, "正式登记回读失败")
    if apply:
        # 所有修复任务可独立读取后才归档。若总盘中断，重跑只补未完成的归档。
        for number, item_id in items.items():
            archive(client, number, item_id, False)
    print(f"{'撤销归档和迁移标签' if rollback else '登记并核对归档' if apply else '预览待迁移'} {len(pending)} 项。")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--apply", action="store_true", help="追加可信故障登记和标签，核对后归档原大盘事项")
    group.add_argument("--rollback", action="store_true", help="恢复本次迁移归档并撤销对应标签，保留完整历史")
    args = parser.parse_args()
    client = GitHub(load_policy())
    if args.apply or args.rollback:
        with repository_lock(client.repo):
            migrate(client, apply=args.apply, rollback=args.rollback)
    else:
        migrate(client)


if __name__ == "__main__":
    try:
        main()
    except (DevelopmentError, RuntimeError, KeyError, ValueError, OSError) as exc:
        sys.exit(f"迁移已停止，保留现有进度：{exc}")
