# Codex 单平台无人值守研发执行手册

本手册供 Codex 桌面端项目定时任务显式读取。GitHub 是正式状态，本地工作区和 `.local/` 缓存可丢弃。新闻生产、行业研究和复盘仍由现有 GitHub Actions 运行。

按[定时入口](codex-scheduled-prompt.txt)选择 fault 或 product，整轮截止不因恢复延长。开始先 `inspect --start-run --run-id ID --trigger schedule --lane 流程`，其他有效整轮存在时只记录并发跳过。健康 `apply` 也必须传同一 `--run-id ID`；全部输出使用 `.local/robtaxi-development/runs/ID/`，避免不同上下文共享产物。心跳拒绝不属于本轮的健康回执。结束前执行 `python3.11 -m app.development_cycle finish --run-id ID --decision FILE --health-sync FILE --outcome no_eligible_task`（按实际结果选择 progress/waiting_production/needs_approval/no_eligible_task/failed）；结束后旧上下文不可再写，已过期时仅保留本地证据。

## 授权与费用

- 最新主分支 `.github/robtaxi-autonomy.json` 决定本轮授权范围。运行开始时读取该文件的版本和模式。
- pilot 只允许 `pilot_issue`，active 才开放合格队列。v2 每天最多领取一个任务、合并一个 PR；v3 按预算手册顺序推进，不设固定任务/合并数量上限。
- 进入 pilot 前必须把只读调度、网络恢复、普通交付门禁模拟和费用关闭证据写入 `activation_evidence`；其中 `normal_delivery` 是固定证据的无写入交付模拟，不代表已合并。进入 active 还必须补充 #69 的真实 `pilot_delivery` 证据。
- Codex 使用 ChatGPT 套餐；不得读取或切换到 API Key，不得充值或启用额外付费渠道。
- 90 分钟由 GitHub 租约限制写入和交付。桌面端没有已验证的硬进程终止保证，因此租约不是模型费用硬上限。

## 每日顺序

1. 确认 Shadowrocket、GitHub、项目目录和 Codex 登录可用；读取最新 main 的治理文件。网络失败时不领取任务。调度器自身 worktree 作为只读控制工作区，开发使用独立的同仓库任务 worktree，不能在控制工作区切换到任务分支。
2. active v3 按预算手册直接调用 `development_cycle dispatch --apply --run-id ID`。派工结果含现有会话应执行的唯一任务。v2/pilot 登记本轮后执行 `python3.11 -m app.development_cycle sync-health --apply --run-id 本次Codex任务ID`，统一重建、判断和逐项保存。来源不等待无关业务复盘；复盘只在真实日期及生产关联可信时补录，不轮询。公共权限、租约、状态或整份报告异常仍全轮停止。
3. v2/pilot 执行 `python3.11 -m app.development_cycle verify-production --apply --run-id 本次Codex任务ID`，先核验已合并任务。
4. v2/pilot 执行 `python3.11 -m app.development_cycle inspect --run-id 本次Codex任务ID`，从本轮独立快照读取 next_action 和排除原因。v3 每次阶段释放后重新运行 dispatch，在剩余预算内继续。
5. 只有故障入口核验本轮健康回执，需求入口不需健康回执。两条流程各自收尾，晚班合并日报，严重异常按事件另行提醒。来源同步与业务复盘分别陈述，不以缺复盘解释为零异常。

## 规划与领取

plan 在当前运行内完成，不再启动 `codex exec`。合同使用 `robtaxi-execution-v1`，包含 issue、version、base_sha、goal、acceptance、allowed_paths、relevant_paths、risk、risk_reason、dependencies、tests、production、rollback_conditions 和 reserved_decisions。

合同写入文件：

```json
{"event":"contract","contract":{}}
```

每次运行开始先 `python3.11 -m app.development_cycle inspect --start-run --run-id 本次Codex任务ID --trigger schedule --lane fault或product`，登记当前时段截止时间；所有后续控制器命令传同一 --run-id。预算含健康对账、规划、等待和恢复，不允许换ID重置。控制和开发worktree持久保存在项目内，禁止使用易清理的系统临时目录。

v3 的 dispatch 自动完成 claim，按时段和当日累计时间计算。然后运行 `python3.11 -m app.development_cycle checkpoint --issue N --event FILE --run-id 本次Codex任务ID`。脚本验证版本、主分支基线、实际依赖和保留事项，并更新自动化标签。无关提交不会使合同失效；命中 allowed/relevant 路径才重新规划。

收到 replan_required，先核对原分支、原 PR、审核意见和本次失败原因，再对照代码修订上一版合同。版本加一，原目标、测试、验收、风险下限和回退条件保留。先核准最小修改范围，检查 protected_paths 和 reserved_conflicts。只需补传业务状态时限定在传递与展示层。确实必须改受保护机制时列明文件和原因并设置 reserved_decisions，交由用户决定。不可绕开独立复核、降低门槛或另起分支。

需求的 GitHub 正式阻塞优先。合同中的必要依赖 required 和部分依赖 partial 留在 dependencies，部分依赖只能先独立开发到草稿。仅关联的 related 移出 dependencies。对新版及上一版 dependencies 中每个编号，在合同 dependency_evidence 记录分类、影响与当前主分支文件中的原文，path 同时列入 relevant_paths。示例：

```json
{"dependency_evidence":{"62":{"kind":"partial","path":"app/filter_rules.py","quote":"search_result_unverified_published","reason":"先保存未核实的日期候选，跨日重新入选仍需去重。"}}}
```

执行中遇到方案错误，保留实际代码和分支，提交 run_failed 检查点，stage=blocked、reason=replan_required、changed 按实际填写。summary 写明缺口和证据。漏文件时另列 missing_path，使用与 summary 一致的仓库相对路径。按 blocked 释放后再派工。同一缺口最多修订两次。涉及受保护决定时用 reason=reserved_decision。网络失败和测试失败按原规则记录，不能冒充规划问题。

需求每班参考分配为恢复 3 分钟、必要规划 5 分钟、开发测试审核交付 29 分钟、收尾 3 分钟。先续做可执行工作，没任务时才整理新需求。规划保持待办，合同保存后 release --stage planned 再 dispatch，拿到 execute 后才设为开发中并通过 preflight。提交审核后待验证，合并后观察中，真实验收后已完成。claim 在控制Issue和任务Issue记录同一事件；同运行恢复有效租约不重复扣额、不延长截止时间，另一运行被拒绝；v2 当天第二项被拒绝，v3 已释放任务按预算重新计算队列。旧无run_id的有效租约先登记唯一归属；过期租约不能复活。系统不得把Project“开发中”误当作正在持有租约。

## 开发与PR

- 在控制工作区的同级目录创建或恢复独立任务 worktree，分支固定为 `codex/development-N`。开始前查询同一 Issue 的开放 PR；已有一个就续做，超过一个立即停止对账。所有领取、检查点和交付脚本从保持在最新 main 的控制工作区运行，代码与测试在任务 worktree 运行。
- 只修改合同 allowed_paths。先做最小复现，再实现、定向测试、全量 pytest、配置校验、compileall 和 diff-check；内容逻辑还需固定输入业务回放。
- 每次有实际修改但验证失败，记录一次 `run_failed`；同一证据下最多两轮实际修复，修订合同不重置次数。网络重试不计为修复轮次。
- 使用 `Primary task: Fixes #N` 或需要生产观察时使用 `Primary task: Refs #N`，添加 `codex-development` 标签并将状态设为待验证。
- 进度用 `checkpoint` 事件记录 planned、code_changed、tests_passed、pr_created、waiting_ci 或 blocked；摘要不得包含凭据、完整错误输出、提示词或模型思考。

检查点命令会在访问 GitHub 前检查本地输入，只读取文件一次。复核示例（用实际版本和证据替换占位符）：

```json
{"event":"review","review":{"head_sha":"当前提交的40位值","base_sha":"主分支的40位值","contract_digest":"执行说明的64位摘要","verdict":"changes_requested","evidence":["实际检查结果和需要补充的证据"]}}
```

可加 `--check-only` 单独检查格式，返回 `submitted=false`，不产生正式回执。正式命令仅在退出码 3 且错误为 `invalid_checkpoint_input` 时表示本次输入尚未提交。在原任务仍有效、未进入收尾时间且没有待对账写入的情况下，修正文件后用原命令、原运行编号和原任务再提交，保持原截止时间。不得更换版本来套用旧证据。无法修正时按失败收尾。原有并发、过期、已结束、授权、任务归属、路径、版本、验收及写入结果不明的停止与对账规则照常执行。

## 复核、交付与恢复

普通任务通过可信检查后可在当前租约内交付。高影响任务必须等到PR创建后的下一天，由新的定时运行领取 review；复核事件必须绑定当前 head、main 和合同摘要，PR变化后自动失效。

`python3.11 scripts/development_delivery.py --pr N --run-id 本次Codex任务ID` 从最新可信main重查范围、依赖、复核与测试证据，负责Ready、CI等待（30秒轮询/15分钟上限）、最终版本与额度检查、合并和回执。只看必要检查的最新可信结果，不让历史失败永久阻塞，也不用旧绿覆盖新pending。高影响复核通过后同次运行可交付。合并尝试结果不明只查询，不重复合并。不得使用admin、强推或绕过规则。

本地review JSON明确绑定 head_sha、base_sha、contract_digest，再写入正式Issue；恢复时不重新绑定旧证据，版本变化必须重新复核。去重标识含三项绑定和结论。独立复核要求修改时，保存 changes_requested 评语，再用 `release --stage changes_requested` 释放本次认领，让原 PR 回到开发修复。正式review已存在时可恢复未完成的标签更新。

回退只通过 revert PR，且必须满足合同预定义条件、已有验收版本、无冲突和必要测试。不能安全回退时写发布冻结并通知用户。

## 运行环境

### 生产验收与排序

生产验收只从正常schedule、main分支、指定生产workflow获取原始产物，核对合并版本祖先关系、run_id/attempt和来源参与情况。#69注册 report_compat_v1，检查八个字段缺失、报告可解析、render/notify及build/deploy/notify作业成功、原有两渠道通知状态；无关self_check告警不能代替本任务结论。source_health_v1 由正式同步证明绑定工程单及来源，要求连续两次有效恢复。无可信验收器不自动关闭。

verify-production 默认为只读；--apply 才按证据写production_verified/production_requeue、关闭或重开Issue并同步总盘。证据先写，状态后写，中断后从正式记录恢复。产物缺失或未执行来源保持观察，明确失败回到待办并重新规划。该入口不得触发生产工作流或额外推送。

试点仅允许 #69。v3/active 先恢复有效认领，优先处理有可信证据且可代码修复的 critical。在其余合格任务中按 P0→P3 排序，同级依次复核、交付、续做、规划，再按 Target、编号排序。每次释放后重新检查依赖、人工保留、验收绑定和交付影响。Project“开发中”不是进程锁；只有多个有效正式租约才属于执行冲突。

本机需保持开机并登录，Codex 桌面端与 Shadowrocket 设置为登录启动和自动重连。定时任务使用独立 worktree，模型 `gpt-5.6-sol`、推理强度 medium、北京时间故障 09:30、21:30，需求 11:00。超过36小时没有成功 heartbeat 时，现有云端复盘工作流去重告警。

云端读盘失败时，仓库管理员在 GitHub 核对专用只读凭证的有效期及 Project 访问权限。若需续期，在仓库 Actions secrets 更新 `ROBTAXI_PROJECT_READ_TOKEN`，并按新有效期设置提前提醒。保存后，从 `main` 手动运行一次 `Robtaxi Project Governance`，输入一张处于“待验证”或“观察中”的开放工程单编号。保存成功运行的链接作为云端恢复凭据。该工作流只校验总盘，原 PR 的复核、必需检查与生产验收仍分别执行。

本机执行 `validate_project_task.py` 时，校验器优先使用显式的 `ROBTAXI_PROJECT_READ_TOKEN` 或 `GH_TOKEN`；两者均未提供时，只在非 GitHub Actions 环境通过固定参数 `gh auth token` 读取现有钥匙串登录。凭据只保存在校验器进程内，不打印、不落盘、不写入检查点，也不交给模型。GitHub Actions 缺少专用 `ROBTAXI_PROJECT_READ_TOKEN` 时继续 fail closed，不能使用此本机回退。

计划任务保持 `workspace-write`，不启用完全访问。沙盒外命令只允许使用 `.codex/rules/robotaxi-digest.rules` 中已审计的简单命令前缀；新增或扩大规则属于自动化权限变更，必须由用户批准并在合并后同步安装到用户层。需要权限的命令不得用循环、环境变量赋值或复合 shell 包装，否则规则无法精确匹配并应立即 fail closed。

控制器先做两次短重试；临时连接/超时/服务错误可按30/90/180秒有限恢复，累计网络恢复不超过10分钟且不能越过运行截止。限流遵守服务端时间，无明确恢复时间或预算不足则停止；认证、权限、数据与门禁错误立即停止。写入未知先查正式状态，确认已生效则续做，不能因暂时查不到就重发。

脱敏诊断在 .local/robtaxi-development/diagnostics 保留14天，仅记录接口类别、时长、次数、错误类型、可获得的HTTP状态/请求编号；不保存原始stderr、凭据、正文或签名链接。GitHub恢复后同步摘要。读取本地证据不能代替GitHub授权；90分钟预算不是模型费用硬上限。

计划运行在正式开始记录trigger=schedule；手动协助用manual，触发类型不随恢复重置。统一finish负责日报、待发送和释放；同步或控制器失败自动收尾，已结束上下文不能重试写入。

### 历史交付限定验收

已合并且没有旧执行合同的任务先用 `app.development_history` 核对并登记，不能重新规划全部工作。登记以任务/PR/合并版本保持稳定身份，验收范围或绑定变化生成新修订；未知影响保守阻塞。业务离线验收只能使用代码中绑定该任务的固定验收器，不能将普通测试成功或 #69 验收器当作业务验收。#73 缺可信 shadow 噪声对照时保持未知。

`verify-production --issue N --historical-maintenance` 可只读核验指定的已登记历史任务；加 `--apply --run-id 本轮ID` 才写回，必须从可信 main、有效租约及预算运行。该入口在 pilot 下只维护该任务的历史交付，不授予领取、开发、合并其他任务的权限；没有登记、存在通用执行交付、未知验收器或剩余实现/依赖时不能关闭。每个验收结果绑定任务、交付、登记修订和验收器；离线通过明确记录 offline_replay，不算正常生产或来源恢复次数。

以 dispatch 返回的 remaining_seconds、deadline 和 allowed_action 为准。work_remaining 返回原任务。输入错误不消耗代码修复次数，最多改两次，released=true 后重新 dispatch，不得重领阻塞项。复核记录采用嵌套 review 对象，先执行 checkpoint --check-only。

独立复核提供原始五字段后，运行 python3.11 -m app.development_input --review FIELDS.json > REVIEW.json 生成嵌套检查点。禁止自动替换已审版本，提交前先做本地校验。

### 云端交付

以正式 main 的 cloud_merge 为准。启用时，自动任务必须由下一自然日的新定时会话审核。只从控制区调用 development_delivery.py。返回 released 后继续 dispatch。cloud.actions_run_id 只证明已发起，缺失时记录待核实。禁止手工补发、本地合并或重复写入已保存的检查点。GitHub 根据 #100 交接记录与唯一运行身份独立核准，归档接收、尝试与结果。下一班从实际 PR 和控制记录恢复。仅在确认合并、重新同步主分支后，继续原生产观察。云端结果未知时保留任务和提交，先查原 Actions 编号和 PR 状态。
