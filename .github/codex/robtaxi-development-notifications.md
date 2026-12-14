# 研发通知送达与补偿

正式请求与逐渠道回执保存在控制 Issue；本地文件仅缓存。请求键是稳定事件ID的摘要，渠道尝试键包含请求键、渠道、尝试次数和结果。两渠道都成功才是完整送达；未配置属于失败，未知结果不能按成功处理。

常规研发摘要仅在已登记的有效研发运行内提交。

```text
python3.11 -m app.development_notifications enqueue --run-id ID --request .local/robtaxi-development/runs/ID/notification.json --out .local/robtaxi-development/runs/ID/notification-result.json
```

请求JSON包含 `event_id` 与 `text`；每日摘要使用 `daily:YYYY-MM-DD`，严重异常使用稳定事故及状态变更ID。正文不得包含凭据、原始日志或私密内容，只放摘要和证据链接。相同ID不同正文会拒绝，不能通过换ID绕过去重。同日后续严重变化使用独立事故事件。

双入口每班先在 #100 保存正式结果。21:30 班释放任务并登记 `run_finished` 后，才触发现有 review 工作流的 `notification_only=true`。云端从当天的 `run_outcome` 汇成一份日报，沿用同一日期键和逐渠道回执。已有明确入队正文时优先使用原文。严重告警继续单独入队。

提前收尾只有在计划时段、报告、结束结论和任务释放都相符时，才计入连续调度。晚班正式结束但执行失败或预算耗尽时立即汇报，连续成功次数归零。晚班漏跑或没有确认结束时，现有云端检查最早在 21:55 后补报并注明缺口。预算计时沿用当天正式开始至结束记录，中断未结束按预留截止计算。等待隔日审核、生产验收和未到排期不记为停滞。

整理方案、修改代码、测试、提交审核、自动合并和正式线上验收分别取证。离线回放和人工协助不计入自动上线成果。仅通知路径不执行生产或复盘模型，云端复用既有密钥、固定并发组和正常复盘时的补偿检查。本地不读取 Webhook 密钥。派发失败保留正式依据供下轮恢复，只有渠道成功回执才能证明送达。

#219 的两周验收单独核对 A、B。只有项目所有者可在北京时间 2026 年 12 月 18、21、25 日 08:15 后，通过已合并主分支的 `python3.11 -m app.development_outcomes ab-review --summary 'JSON'` 提交第 3、6、10 天总结。JSON 填写天数 `day` 和六项中文短句 `verdict`、`fault`、`product`、`block`、`next`、`decision`。每次仅处理这一份飞书复盘，以 #100 中对应阶段的飞书成功回执为准。复盘不占用研发班次，不进入双渠道补发。没有明确回执时在验收会话说明，禁止盲目重发。其他日期和第 14 天总结仅保留在原验收会话。

使用正常产业简报前缀改善机器人关键词兼容性；机器人实际规则须在真实验证时核实，不关闭关键词安全校验。已确认关键词错误不进行同轮重试。暂时连接失败最多三次，等待30/90秒；限流遵守Retry-After并受总预算约束。

每次发送前先保存 sending；进程崩溃或响应丢失后按unknown处理，不盲重发。已成功渠道不再发送；另一渠道提示未知结果。双路失败或unknown保留失败Actions与正式回执，不能声称用户已收到。人工核验未知送达后，只有确切证据才可补记同请求/渠道/attempt的success回执；未核验前保持unknown。

受保护规则需先批准合并上线。真实测试消息须在发送授权范围内进行；离线测试与真实渠道成功回执分开记录，不手动触发新闻生产凑验收。

English: Requests and per-channel receipts are durable; enqueueing is not delivery. Unknown outcomes require reconciliation rather than blind retries.
