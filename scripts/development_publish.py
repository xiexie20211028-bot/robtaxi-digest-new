"""从正式控制区为当前 execute 认领创建隔离目录、测试并恢复唯一草稿。"""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.development_cycle import (assert_trusted_checkout, checkpoint, initialize_run,
                                   load_policy, release_task, saved_publication, snapshot)
from app.development_policy import DevelopmentError, classify_change, digest, require
from app.development_recovery import RequestFailure
from app.development_runtime import GitHub, repository_lock, run
from scripts.development_delivery import delivery_lease, prepare_repair
from scripts.validate_development_delivery import local_gate
from scripts.validate_project_task import primary_task_reference_from_pr_body


def git(root, *args, timeout=30):
    return run(["git", "--literal-pathspecs", *args], cwd=root, timeout=timeout).rstrip("\n")


def remote(root, branch):
    ref = "refs/heads/" + branch
    rows = git(root, "ls-remote", "--refs", "origin", ref).splitlines()
    if not rows:
        return None
    require(len(rows) == 1 and re.fullmatch("[0-9a-f]{40}\t" + re.escape(ref), rows[0]), "远端引用不唯一")
    return rows[0][:40]


def ensure_uploaded(root, branch, before, head, guard):
    current = remote(root, branch)
    if current == head:
        return "verified"
    require(current == before, "远端出现其他版本，保留现场")
    guard()
    try:
        git(root, "push", "origin", head + ":refs/heads/" + branch)
    except (DevelopmentError, OSError):
        if remote(root, branch) != head:
            raise
    require(remote(root, branch) == head, "远端未确认提交，停止创建草稿")
    return "uploaded"


def ensure_label(client, pr, lookup, guard):
    """标签写入可能已成功。只回查原申请，绝不重新创建或覆盖其他标签。"""
    label = client.policy["pull_request_label"]
    if label in {v["name"] for v in pr["labels"]}:
        return
    guard()
    try:
        client.api(f"repos/{client.repo}/issues/{pr['number']}/labels", payload={"labels": [label]})
    except RequestFailure as exc:
        if exc.category in {"permission", "authentication", "request_rejected"}:
            raise
    except (OSError, ValueError):
        pass  # 写入响应丢失或无法解析，实际结果以重新读取为准。
    current = lookup()
    require(current and current["number"] == pr["number"]
            and label in {v["name"] for v in current["labels"]}, "草稿标签未确认")
    guard()


def draft(client, issue, branch, head, guard):
    repo = client.repo

    def lookup():
        rows = client.paginate(f"repos/{repo}/pulls?state=all&head={repo.split('/')[0]}:{branch}")
        require(len(rows) <= 1, "存在多个原申请，需核对")
        if not rows:
            return None
        pr = rows[0]
        require(pr["draft"] and pr["state"] == "open" and pr["base"]["ref"] == "main"
                and pr["head"]["repo"]["full_name"] == repo and pr["head"]["sha"] == head
                and pr["head"]["ref"] == branch and primary_task_reference_from_pr_body(pr["body"])[0] == issue,
                "已有申请已关闭或归属、状态、版本不一致")
        return pr

    pr = lookup()
    if not pr:
        guard()
        try:
            client.api(f"repos/{repo}/pulls", payload={"title": f"交付 #{issue}", "head": branch,
                       "base": "main", "draft": True, "body": f"Primary task: Refs #{issue}\n\n测试证据见任务检查点。"})
        except (DevelopmentError, OSError):
            if not lookup():
                raise
        pr = lookup()
    require(pr is not None, "未确认草稿，下一次先查询原申请")
    ensure_label(client, pr, lookup, guard)
    return pr["number"]


def changed(root):
    files = set()
    for args in (("diff", "--name-only", "--no-renames", "-z", "HEAD"),
                 ("diff", "--cached", "--name-only", "--no-renames", "-z"),
                 ("ls-files", "-z", "--others", "--exclude-standard")):
        files.update(filter(None, git(root, *args).split("\0")))
    require(not git(root, "ls-files", "-u"), "存在未解决冲突")
    return sorted(files)


def save(root, contract, policy, marker):
    paths = changed(root)
    if paths:
        classify_change(contract, paths, policy, project_risk=contract["risk"])
        for path in paths:
            require(not (root / path).is_symlink() and (root / path).resolve().is_relative_to(root),
                    "拒绝链接或越界路径")
        git(root, "add", "--all", "--", *paths)
        git(root, "diff", "--cached", "--check")
        git(root, "commit", "-m", marker)
    require(not changed(root), "提交后工作区发生变化")
    return git(root, "rev-parse", "HEAD")


class TestRejected(DevelopmentError):
    """仅实际命令失败消耗一次修复机会，超时、授权和网络错误另计。"""


def repair_allowed(task, head, policy):
    require(task.get("repair_attempts", 0) < policy["max_repair_attempts"], "已达到修复上限，等待新证据")
    for row in task["events"]:
        if (row.get("event") == "run_failed" and row.get("reason") == "tests_failed"
                and row.get("head_sha") == head and row.get("contract_digest") == task["contract_digest"]):
            raise DevelopmentError("此提交已经测试失败，请先修订代码")


def verify(root, base, head, task, policy, remaining):
    result = local_gate(task["contract"], policy, base, head, priority=task["priority"],
                        route=task["route"], project_risk=task.get("risk"))
    env = {"PATH": os.environ["PATH"], "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "PYTHONDONTWRITEBYTECODE": "1"}

    def check(args, cwd=root):
        seconds = int(remaining()) - 125
        require(seconds > 0, "已到收尾时间，保留本地提交")
        try:
            return run([sys.executable, *args], cwd=cwd, env=env, timeout=seconds)
        except DevelopmentError as exc:
            if "退出码" not in str(exc):
                raise
            raise TestRejected("验证未通过 " + " ".join(args[:4])) from exc

    tests = sorted(set(re.findall(r"tests/[\w/]+\.py(?:::\w+)*", "\n".join(task["contract"]["tests"]))))
    if tests:
        check(["-m", "pytest", "-q", *tests])
    output = check(["-m", "pytest", "-q"])
    passed = re.search(r"(\d+) passed", output)
    result["test_count"] = int(passed[1]) if passed else None
    check(["-m", "compileall", "-q", "app", "scripts"])
    git(ROOT, "diff", "--check", base, head)
    check(["-m", "app.validate_sources", "./sources.json"])
    with tempfile.TemporaryDirectory() as tmp:
        check(["scripts/development_replay.py", "--base", base, "--head", head, "--out", tmp + "/proof.json"], ROOT)
        result["replay"] = digest(json.loads(Path(tmp, "proof.json").read_text()))
    return result


def publish(client, policy, issue, prepare):
    base = assert_trusted_checkout(client)
    require(policy["mode"] == "active" and policy.get("split_dispatch") and client.lane in ("fault", "product"),
            "仅限正式分班运行")
    state = snapshot(client, policy, issue)
    task = next(t for t in state["tasks"] if t["number"] == issue)
    previous = next((e for e in reversed(state["events"]) if e.get("event") == "task_claimed"
                     and e.get("issue") == issue and e.get("run_id") == client.run_id), None)
    proof = saved_publication(task, previous, base, policy, allow_test_only=True)

    def guard():
        current = client.task(issue)
        require(current["state"] == "OPEN" and current.get("lane") == client.lane and not current["blockers"]
                and not {policy["labels"][k] for k in ("human", "paused")}.intersection(current["labels"]),
                "任务已暂停、关闭或有依赖")
        contracts = [e["contract"] for e in client.events(issue) if e["event"] == "contract"]
        require(contracts and not contracts[-1]["reserved_decisions"]
                and digest(contracts[-1]) == lease["contract_digest"], "方案已变化或需人工授权")
        require(assert_trusted_checkout(client) == base and delivery_lease(client, client.events(), issue)["key"]
                == lease["key"], "主分支或租约已变化")
        require(client.budget.remaining() > 155, "进入收尾，保留本地版本")

    if proof and not prepare:
        # 草稿已存在，禁止在恢复路径再次创建或推送。先确认仓库、当前分支、提交和主任务。
        number = task["open_pr"]["number"]
        head = proof["tests_passed"]["head_sha"]

        def original():
            pr = client.api(f"repos/{client.repo}/pulls/{number}")
            require(pr["state"] == "open" and pr["draft"] is True and pr["number"] == number
                    and pr["head"]["repo"]["full_name"] == client.repo and pr["head"]["sha"] == head
                    and pr["head"]["ref"] == policy["branch_prefix"] + str(issue)
                    and pr["base"]["ref"] == "main" and pr["base"]["sha"] == base
                    and primary_task_reference_from_pr_body(pr["body"])[0] == issue,
                    "原草稿或版本发生变化，停止补记")
            return pr

        pr = original()
        if "pr_created" not in proof:
            lease = delivery_lease(client, state["events"], issue)
            require(lease["key"] == previous["key"], "补记草稿时认领不符")
            ensure_label(client, pr, original, guard)
            checkpoint(client, policy, state, issue, {"event":"checkpoint", "stage":"pr_created",
                       "head_sha":head, "summary":f"已核实远端原草稿 #{number}"})
        released = release_task(client, policy, state, issue, "waiting_review")
        return {"pr": task["open_pr"]["number"], "head_sha": head,
                "upload":"verified", "tests_key":proof["tests_passed"]["key"], "released":released["key"],
                "next":"dispatch"}
    lease = delivery_lease(client, state["events"], issue)
    contract = task["contract"]
    binding = digest(contract)
    require(lease["action"] == "execute" and lease["contract_digest"] == binding and not task.get("stale")
            and not contract["reserved_decisions"] and contract["issue"] == issue, "执行授权不匹配")
    branch = policy["branch_prefix"] + str(issue)
    root = (Path.home() / ".codex/worktrees" / f"digest-{issue}" / ROOT.name).resolve()
    legacy = Path(git(ROOT, "rev-parse", "--path-format=absolute", "--git-common-dir")).parent / ".worktrees" / f"development-{issue}"
    if not root.exists() and legacy.is_dir() and not legacy.is_symlink():
        root = legacy
    marker = f"研发 #{issue} [{binding}]"
    urls = {f"git@github.com:{client.repo}.git", f"https://github.com/{client.repo}.git",
            f"https://github.com/{client.repo}"}
    for opts in ([], ["--push"]):
        require(git(ROOT, "remote", "get-url", *opts, "--all", "origin") in urls, "远端仓库不符")

    guard()
    run([sys.executable, "scripts/validate_project_task.py", "--issue", str(issue), "--phase", "preflight"],
        cwd=ROOT, timeout=min(90, int(client.budget.remaining()) - 120))
    git(ROOT, "fetch", "origin", "main")
    require(git(ROOT, "rev-parse", "FETCH_HEAD") == base, "正式版本已变化，重新派工")
    before = remote(ROOT, branch)
    pr_now = task.get("open_pr") or {}
    if pr_now:
        require(lease.get("repair_pr") == pr_now["number"] and pr_now.get("headRefName") == branch
                and before == pr_now.get("headRefOid") and (prepare or pr_now.get("isDraft")),
                "现有 PR 必须先核实退修授权并转为草稿")
    known = {e.get("head_sha") for e in task["events"]
             if e.get("event") == "checkpoint" and e.get("stage") == "tests_passed"
             and e.get("claim_key") and e.get("run_id") and e.get("issue") == issue}
    require(before is None or before in known, "远端提交归属未知")
    if lease.get("repair_pr") and prepare and not (task.get("open_pr") or {}).get("isDraft"):
        prepare_repair(client, policy, lease["repair_pr"])
    if not root.exists():
        require(prepare, "请先创建独立工作区")
        if before:
            git(ROOT, "fetch", "origin", "refs/heads/" + branch)
            require(git(ROOT, "rev-parse", "FETCH_HEAD") == before, "任务分支发生变化")
        if git(ROOT, "branch", "--list", branch):
            git(ROOT, "worktree", "add", str(root), branch)
        else:
            git(ROOT, "worktree", "add", "-b", branch, str(root), before or base)
    require(git(root, "branch", "--show-current") == branch and git(root, "rev-parse", "--show-toplevel") == str(root)
            and git(root, "rev-parse", "--path-format=absolute", "--git-common-dir")
            == git(ROOT, "rev-parse", "--path-format=absolute", "--git-common-dir"), "工作区归属不符")
    head = git(root, "rev-parse", "HEAD")
    if before:
        git(root, "merge-base", "--is-ancestor", before, head)
    pending = git(root, "log", "--format=%s", head, "--not", base, *([before] if before else []))
    require(all(line == marker for line in pending.splitlines()), "本地有未确认的提交")
    if git(root, "merge-base", base, head) != base:
        require(prepare and not changed(root), "先在干净的任务分支同步正式版本")
        git(root, "merge", "--no-edit", "-m", marker, base)
    token = Path(git(root, "rev-parse", "--absolute-git-dir")) / "digest-owner"
    owner = digest([issue, branch, binding])
    if changed(root) or not prepare:
        require(token.exists() and token.read_text() == owner, "未登记的工作区修改，保留现场")
    if prepare:
        token.write_text(owner)
        return {"worktree": str(root), "branch": branch, "base_sha": base, "pending": changed(root)}
    guard()
    head = save(root, contract, policy, marker)
    repair_allowed(task, head, policy)
    from scripts.development_replay import export_revision
    try:
        with tempfile.TemporaryDirectory(prefix="digest-verify-") as directory:
            candidate = Path(directory) / "candidate"
            export_revision(head, candidate)
            proof = verify(candidate, base, head, task, policy, client.budget.remaining)
    except TestRejected as exc:
        guard()
        checkpoint(client, policy, state, issue, dict(event="run_failed", stage="blocked",
                   reason="tests_failed", changed=True, head_sha=head, summary=str(exc)))
        raise
    for opts in ([], ["--push"]):
        require(git(root, "remote", "get-url", *opts, "--all", "origin") in urls, "工作区远端仓库不符")
    require(not changed(root) and git(root, "rev-parse", "HEAD") == head, "测试后代码有变化")
    guard()

    def record(stage, summary):
        checkpoint(client, policy, state, issue, {"event": "checkpoint", "stage": stage,
                   "head_sha": head, "summary": summary})

    record("tests_passed", f"本地版本 {head} 全量 {proof['test_count']} 项通过，配置和业务回放通过 {proof['replay']}")
    try:
        status = ensure_uploaded(root, branch, before, head, guard)
    except (DevelopmentError, OSError):
        # 远端或身份未知时不再写正式状态。主机拒绝可能发生在程序启动之前。
        print(json.dumps({"status":"upload_unconfirmed","head":head,"branch":branch,
                          "next":"先查远端和宿主拒绝记录，保留已测提交"},ensure_ascii=False),file=sys.stderr)
        raise
    pr = draft(client, issue, branch, head, guard)
    record("pr_created", f"远端版本已确认，草稿 #{pr}")
    released = release_task(client, policy, state, issue, "waiting_review")
    return {"pr": pr, "head_sha": head, "upload": status, "tests": proof,
            "released":released["key"], "next":"dispatch"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--issue", required=True, type=int)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--prepare", action="store_true")
    args = parser.parse_args()
    policy = load_policy()
    with repository_lock(policy["repository"]):
        client = GitHub(policy)
        initialize_run(client, policy, args.run_id)
        print(json.dumps(publish(client, policy, args.issue, args.prepare), ensure_ascii=False))
