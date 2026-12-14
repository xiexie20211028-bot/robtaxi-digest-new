#!/usr/bin/env python3
"""只读校验研发任务是否符合 Robotaxi Digest 轻量治理规则。"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from http.client import IncompleteRead
from pathlib import Path
from subprocess import TimeoutExpired, run
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / ".github" / "robtaxi-project-governance.json"
GRAPHQL_URL = "https://api.github.com/graphql"
PROJECT_PAGE_SIZE = 20


class GovernanceError(RuntimeError):
    """任务不满足治理规则或无法安全验证时抛出。"""


class ProjectReadError(GovernanceError):
    """只输出固定分类与 HTTP 状态，不把 GitHub 响应或凭据写进日志。"""

    def __init__(self, kind: str, status: int | None = None):
        http = f" status={status}" if status is not None else ""
        super().__init__(f"[project-read-error] kind={kind}{http} 无法读取 GitHub Project")


def _read_failure(detail: str = "", status: int | None = None) -> ProjectReadError:
    # 详情仅用于识别 GitHub 的错误标记，不能拼入异常。
    text = detail.lower()
    if status == 401 or "bad credentials" in text or "unauthenticated" in text:
        kind = "authentication"
    elif status == 429 or "rate limit" in text or "rate_limited" in text:
        kind = "rate_limit"
    elif status == 403 or "forbidden" in text or "insufficient_scopes" in text or "resource not accessible" in text:
        kind = "permission"
    elif status in (408, 504) or "timeout" in text or "timed out" in text:
        kind = "timeout"
    elif status is not None and 500 <= status < 600:
        kind = "service"
    else:
        kind = "unknown"
    return ProjectReadError(kind, status)


def _graphql_payload(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ProjectReadError("invalid_response")
    errors = payload.get("errors")
    if errors:
        if not isinstance(errors, list) or not all(isinstance(error, dict) for error in errors):
            raise ProjectReadError("invalid_response")
        signals = []
        for error in errors:
            signals.extend((str(error.get("type", "")), str(error.get("message", ""))))
            extensions = error.get("extensions")
            if isinstance(extensions, dict):
                signals.append(str(extensions.get("code", "")))
        details = " ".join(signals)
        raise _read_failure(details)
    if not isinstance(payload.get("data"), dict):
        raise ProjectReadError("missing_data")
    return payload


def _clean_token(value: str | None) -> str:
    token = str(value or "").strip()
    if not token or any(character.isspace() for character in token):
        return ""
    return token


def resolve_project_token() -> str:
    """优先使用显式只读 Token；本机无人值守运行可回退到现有 gh 登录。"""
    token = _clean_token(os.environ.get("ROBTAXI_PROJECT_READ_TOKEN"))
    if token:
        return token

    # GitHub Actions 必须继续使用仓库配置的专用 Secret，不能静默借用其他凭据。
    if os.environ.get("GITHUB_ACTIONS", "").strip().lower() == "true":
        raise ProjectReadError("authentication")

    token = _clean_token(os.environ.get("GH_TOKEN"))
    if token:
        return token

    gh_env = {
        "HOME": os.environ.get("HOME", ""),
        "NO_COLOR": "1",
        "PATH": os.environ.get("PATH", ""),
    }
    for name in ("GH_CONFIG_DIR", "XDG_CONFIG_HOME"):
        if os.environ.get(name):
            gh_env[name] = str(os.environ[name])
    try:
        result = run(
            ["gh", "auth", "token"],
            text=True,
            capture_output=True,
            timeout=10,
            check=False,
            env=gh_env,
        )
    except (OSError, TimeoutExpired) as exc:
        raise GovernanceError("缺少可用的 GitHub Project 只读凭据；请恢复 gh 登录后重试") from exc
    token = _clean_token(result.stdout) if result.returncode == 0 else ""
    if not token:
        raise GovernanceError("缺少可用的 GitHub Project 只读凭据；请恢复 gh 登录后重试")
    return token


def load_config(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise GovernanceError(f"无法读取治理配置：{exc}") from exc
    if not isinstance(payload, dict):
        raise GovernanceError("治理配置必须是 JSON object")
    return payload


def issue_number_from_ref(value: str) -> int:
    text = str(value).strip()
    if re.fullmatch(r"#?\d+", text):
        return int(text.lstrip("#"))
    match = re.fullmatch(r"https://github\.com/[^/]+/[^/]+/issues/(\d+)/?", text)
    if match is None:
        raise GovernanceError("--issue 必须是 Issue 编号或完整 Issue URL")
    return int(match.group(1))


def primary_task_reference_from_pr_body(body: str) -> tuple[int, str]:
    match = re.search(r"(?im)^\s*Primary task:\s*(Fixes|Closes|Refs)\s+#(\d+)\s*$", body or "")
    if not match:
        raise GovernanceError("PR 正文必须包含精确的 `Primary task: Fixes|Closes|Refs #<number>`")
    return int(match.group(2)), match.group(1)


def primary_issue_from_pr_body(body: str) -> int:
    """兼容外部调用，只返回 PR 主任务编号。"""
    return primary_task_reference_from_pr_body(body)[0]


def _graphql_query() -> str:
    return """
query($owner: String!, $number: Int!, $after: String) {
  user(login: $owner) {
    projectV2(number: $number) {
      title
      items(first: __PROJECT_PAGE_SIZE__, after: $after) {
        pageInfo { hasNextPage endCursor }
        nodes {
          id isArchived
          fieldValues(first: 30) {
            nodes {
              ... on ProjectV2ItemFieldSingleSelectValue { name field { ... on ProjectV2FieldCommon { name } } }
              ... on ProjectV2ItemFieldNumberValue { number field { ... on ProjectV2FieldCommon { name } } }
              ... on ProjectV2ItemFieldTextValue { text field { ... on ProjectV2FieldCommon { name } } }
            }
          }
          content {
            ... on Issue {
              number url title body state author { login } createdAt
              repository { nameWithOwner }
              assignees(first: 10) { totalCount }
              labels(first: 100) { nodes { name } }
              blockedBy(first: 100) { nodes { number state url } }
            }
          }
        }
      }
    }
  }
}
""".replace("__PROJECT_PAGE_SIZE__", str(PROJECT_PAGE_SIZE))


def request_graphql(token: str, variables: dict[str, Any], *, query: str | None = None) -> dict[str, Any]:
    body = json.dumps({"query": query or _graphql_query(), "variables": variables}).encode("utf-8")
    request = Request(
        GRAPHQL_URL,
        data=body,
        method="POST",
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": "robtaxi-project-task-gate",
        },
    )
    try:
        with urlopen(request, timeout=15) as response:  # nosec B310: 固定 GitHub API 地址
            payload = json.loads(response.read().decode("utf-8"))
    except IncompleteRead:
        return request_graphql_via_gh(token, body)
    except HTTPError as exc:
        detail = ""
        if exc.code == 403:
            headers = exc.headers or {}
            if headers.get("X-RateLimit-Remaining") == "0" or headers.get("Retry-After"):
                detail = "rate limit"
            else:
                # 次级限流也可能只在错误消息中标明。仅在内存匹配，限制读取大小。
                try:
                    detail = exc.read(4096).decode("utf-8", "replace")
                except (OSError, IncompleteRead):
                    pass
        raise _read_failure(detail, exc.code) from None
    except TimeoutError:
        raise ProjectReadError("timeout") from None
    except URLError as exc:
        kind = "timeout" if isinstance(exc.reason, TimeoutError) else "connection"
        raise ProjectReadError(kind) from None
    except OSError:
        raise ProjectReadError("connection") from None
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ProjectReadError("invalid_response") from None
    return _graphql_payload(payload)


def request_graphql_via_gh(token: str, body: bytes) -> dict[str, Any]:
    """在 urllib 响应被截断时，通过 gh 安全重试同一只读查询。"""
    try:
        result = run(
            ["gh", "api", "graphql", "--input", "-"],
            input=body.decode("utf-8"),
            text=True,
            capture_output=True,
            timeout=20,
            check=False,
            env={"PATH": os.environ.get("PATH", ""), "GH_TOKEN": token, "NO_COLOR": "1"},
        )
        if result.returncode:
            detail = result.stderr or ""
            match = re.search(r"\bHTTP\s+([45]\d\d)\b", detail, re.IGNORECASE)
            raise _read_failure(detail, int(match[1]) if match else None)
        payload = json.loads(result.stdout)
    except TimeoutExpired:
        raise ProjectReadError("timeout") from None
    except OSError:
        raise ProjectReadError("unknown") from None
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ProjectReadError("invalid_response") from None
    return _graphql_payload(payload)


def fetch_issue_item(config: dict[str, Any], issue_number: int, token: str) -> dict[str, Any]:
    after: str | None = None
    while True:
        response = request_graphql(
            token,
            {"owner": str(config["project_owner"]), "number": int(config["project_number"]), "after": after},
        )
        user = response["data"].get("user")
        project = user.get("projectV2") if isinstance(user, dict) else None
        items = project.get("items") if isinstance(project, dict) else None
        if not isinstance(items, dict):
            raise ProjectReadError("missing_data")
        nodes = items.get("nodes")
        if not isinstance(nodes, list):
            raise ProjectReadError("invalid_response")
        for item in nodes:
            content = item.get("content") if isinstance(item, dict) else None
            # 对非 Issue 类型的 GraphQL 节点无 number；异常值不能流入异常堆栈。
            if isinstance(content, dict) and "number" in content and type(content["number"]) is not int:
                raise ProjectReadError("invalid_response")
            if isinstance(content, dict) and content.get("number") == issue_number and not item.get("isArchived"):
                return item
        page = items.get("pageInfo")
        if not isinstance(page, dict) or not isinstance(page.get("hasNextPage"), bool):
            raise ProjectReadError("missing_data")
        if not page["hasNextPage"]:
            break
        after = str(page.get("endCursor") or "")
        if not after:
            raise ProjectReadError("missing_data")
    raise GovernanceError(f"Issue #{issue_number} 未加入 Robotaxi Digest 产品研发总盘")


def item_fields(item: dict[str, Any]) -> dict[str, Any]:
    values = (item.get("fieldValues") or {}).get("nodes", [])
    if not isinstance(values, list):
        raise GovernanceError("Project 字段返回格式无效")
    result: dict[str, Any] = {}
    for value in values:
        if not isinstance(value, dict):
            continue
        field = value.get("field")
        name = field.get("name") if isinstance(field, dict) else None
        if not name:
            continue
        if "name" in value:
            result[str(name)] = value["name"]
        elif "number" in value:
            result[str(name)] = value["number"]
        elif "text" in value:
            result[str(name)] = value["text"]
    return result


def _section_has_content(body: str, title: str) -> bool:
    pattern = rf"(?ms)^## {re.escape(title)}\s*$\n(.*?)(?=^## |\Z)"
    match = re.search(pattern, body)
    return bool(match and match.group(1).strip())


def _required_sections(config: dict[str, Any], risk: str) -> list[str]:
    by_risk = config.get("risk_required_sections", {})
    extra = by_risk.get(risk, []) if isinstance(by_risk, dict) else []
    return [str(title) for title in [*config.get("base_required_sections", []), *extra]]


def validate_item(
    item: dict[str, Any],
    config: dict[str, Any],
    phase: str,
    *,
    is_draft: bool = False,
    expected_issue_number: int | None = None,
    pr_labels: set[str] | None = None,
) -> dict[str, Any]:
    content = item.get("content")
    if not isinstance(content, dict) or "number" not in content:
        raise GovernanceError("主任务必须是正式 GitHub Issue，不能是 Project Draft 或 Pull Request")
    issue_number = int(content["number"])
    if expected_issue_number is not None and issue_number != expected_issue_number:
        raise GovernanceError("PR 主任务与请求校验的 Issue 不一致")
    if content.get("repository", {}).get("nameWithOwner") != config.get("repository"):
        raise GovernanceError("Issue 不属于配置的仓库")
    if str(content.get("state", "")).upper() != "OPEN":
        raise GovernanceError("已关闭 Issue 不能作为正在执行的主任务")
    if int((content.get("assignees") or {}).get("totalCount", 0)) < 1:
        raise GovernanceError("主任务必须分配负责人")
    issue_labels = {
        str(label.get("name"))
        for label in (content.get("labels") or {}).get("nodes", [])
        if isinstance(label, dict) and label.get("name")
    }
    if issue_labels.intersection(set(config.get("health_issue_labels", []))):
        raise GovernanceError("自动 Health Issue 不能直接作为工程 PR 的主任务")
    if item.get("incident_key") and issue_labels.intersection({"automation:paused", "automation:human"}):
        raise GovernanceError("修复任务已暂停或待人工处理")
    blockers = (content.get("blockedBy") or {}).get("nodes", [])
    if any(isinstance(blocker, dict) and str(blocker.get("state", "")).upper() == "OPEN" for blocker in blockers):
        raise GovernanceError("主任务存在开放的 Blocked by 依赖")

    fields = item_fields(item)
    missing = [name for name in config.get("required_fields", []) if fields.get(name) in (None, "")]
    if missing:
        raise GovernanceError(f"总盘字段未填写：{', '.join(missing)}")
    if fields.get("Task Type") == "Epic":
        raise GovernanceError("Epic 不能直接作为工程 PR 的主任务")
    if fields.get("Task Type") not in set(config.get("executable_task_types", [])):
        raise GovernanceError(f"Task Type 不允许执行：{fields.get('Task Type')}")
    if fields.get("Priority") not in set(config.get("allowed_priorities", [])):
        raise GovernanceError(f"Priority 不合法：{fields.get('Priority')}")
    risk = str(fields.get("Change Risk"))
    if risk not in set(config.get("allowed_risks", [])):
        raise GovernanceError(f"Change Risk 不合法：{risk}")

    body = str(content.get("body") or "")
    missing_sections = [title for title in _required_sections(config, risk) if not _section_has_content(body, title)]
    if missing_sections:
        raise GovernanceError(f"Issue 正文缺少有效章节：{', '.join(missing_sections)}")
    if not re.search(r"(?m)^- \[[ xX]\] .+", body):
        raise GovernanceError("验收标准必须包含 checklist")

    status = str(fields["Status"])
    if phase in {"preflight", "pr"} and status in {"Inbox", "待办", "观察中", "已取消"}:
        raise GovernanceError(f"当前 Status 不允许执行：{status}")
    if phase == "preflight" and status != config.get("preflight_status"):
        raise GovernanceError("preflight 要求任务状态为“开发中”")
    if phase == "pr" and status not in set(config.get("pr_statuses", [])):
        raise GovernanceError(f"PR 当前状态不合法：{status}")
    if phase == "pr" and risk == "High" and not is_draft:
        approval_label = str(config.get("high_risk_approval_label", ""))
        if not approval_label or approval_label not in (pr_labels or set()):
            raise GovernanceError("High 风险 Ready PR 缺少 high-risk-approved 批准标记")
    if phase == "postflight" and status not in set(config.get("postflight_statuses", [])):
        raise GovernanceError("postflight 要求任务状态为“待验证”“观察中”或“已完成”")
    if phase == "postflight" and status == "已完成" and "验收完成" not in body:
        raise GovernanceError("无 PR 完成任务必须在 Issue 正文写明“验收完成”")
    return {"issue": issue_number, "status": status, "risk": risk, "phase": phase}


def event_pr_context(path: Path) -> tuple[int, bool, set[str]]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        pull_request = payload["pull_request"]
        issue_number, _ = primary_task_reference_from_pr_body(str(pull_request.get("body") or ""))
        labels = {
            str(label.get("name"))
            for label in pull_request.get("labels", [])
            if isinstance(label, dict) and label.get("name")
        }
        return issue_number, bool(pull_request.get("draft")), labels
    except (OSError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise GovernanceError("无法从 GitHub event 读取 PR 主任务") from exc


def task_item(config: dict, number: int) -> dict:
    """先用仓库权限识别故障单。普通任务继续使用专用总盘凭据。"""
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from app import development_faults as faults
    from app.development_policy import DevelopmentError
    from app.development_runtime import GitHub
    client = GitHub(load_config(ROOT / ".github/robtaxi-autonomy.json"))
    if client.repo != config.get("repository"):
        raise GovernanceError("治理仓库与执行仓库不一致")
    owner, name = client.repo.split("/")
    token = _clean_token(os.environ.get("GH_TOKEN")) or resolve_project_token()
    payload = request_graphql(token, {"owner": owner, "name": name, "number": number},
                              query=faults.REPOSITORY_ISSUE)
    try:
        issue = faults.verified_issue(client, number, payload)
        if faults.REPAIR_LABEL in faults.labels(issue):
            return faults.fault_item(client, issue)
    except DevelopmentError as exc:
        raise GovernanceError(str(exc)) from exc
    token = resolve_project_token()
    if os.environ.get("GITHUB_ACTIONS") == "true":
        os.environ["GH_TOKEN"] = token
    return fetch_issue_item(config, number, token)


def main() -> int:
    parser = argparse.ArgumentParser(description="只读校验 Robotaxi Digest 研发任务轻量治理规则")
    parser.add_argument("--issue", default="", help="Issue 编号或 URL；PR 阶段可从 --event 推导")
    parser.add_argument("--phase", choices=("preflight", "pr", "postflight"), required=True)
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--event", default="", help="GitHub pull_request event JSON")
    parser.add_argument("--draft", action="store_true", help="本地模拟 Draft PR")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    try:
        config = load_config(Path(args.config))
        issue_number = issue_number_from_ref(args.issue) if args.issue else 0
        is_draft = args.draft
        pr_labels: set[str] = set()
        if args.phase == "pr" and args.event:
            event_number, is_draft, pr_labels = event_pr_context(Path(args.event))
            if issue_number and issue_number != event_number:
                raise GovernanceError("--issue 与 PR Primary task 不一致")
            issue_number = event_number
        if not issue_number:
            raise GovernanceError("必须提供 --issue，或为 PR 阶段提供 --event")
        item = task_item(config, issue_number)
        if args.phase == "pr" and args.event and not is_draft:
            event = json.loads(Path(args.event).read_text())
            pr = event.get("pull_request", {})
            automated = pr.get("head", {}).get("ref", "").startswith("codex/development-") or "codex-development" in pr_labels
            if automated:
                # 只在可信新门禁全部验证后替代旧逐项人工批准；标签本身不提供自动复核授权。
                if str(ROOT) not in sys.path:
                    sys.path.insert(0, str(ROOT))
                from app.development_cycle import load_policy
                from app.development_policy import DevelopmentError, require
                from app.development_runtime import GitHub
                from scripts.validate_development_delivery import github_gate
                try:
                    policy = load_policy()
                    require(policy["mode"] in {"pilot", "active"}, "自动发布尚未启用")
                    github_gate(GitHub(policy), policy, pr, pr["base"]["sha"], pr["head"]["sha"])
                except DevelopmentError as exc:
                    raise GovernanceError(str(exc)) from exc
                pr_labels.add(str(config["high_risk_approval_label"]))
        result = validate_item(
            item,
            config,
            args.phase,
            is_draft=is_draft,
            expected_issue_number=issue_number,
            pr_labels=pr_labels,
        )
    except GovernanceError as exc:
        print(f"[project-task-gate] FAIL: {exc}", file=sys.stderr)
        return 1
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write(f"fault={'true' if item.get('incident_key') else 'false'}\n")
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        print(f"[project-task-gate] PASS: Issue #{result['issue']} ({result['phase']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
