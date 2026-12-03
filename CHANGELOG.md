# 变更记录

格式：`## [版本] - YYYY-MM-DD`，只记对外可见的行为变化。

## [0.1.1] - 2026-12-02

- 适配 AstrBot **4.30.0**：主动轮改用 `AgentWakeupEvent` + `build_main_agent`，事件需要 `platform_meta`，通过 `context.get_platform_inst()` 解析；平台缺失时跳过该会话。
- `build_main_agent` 传入的构建配置去掉 4.30 已删除的 `apply_reset` 参数，并显式开启 `enable_message_delivery`，保留「她自己用工具发消息」这条路径。
- `MessageSession` 改为独立导入，官方管线不可用时仍能走降级路径，不再因管线导入失败连带报 `name 'MessageSession' is not defined`。
- 补回主动轮标记 `mark_proactive`（`proactive_heartbeat`），保持给其他插件识别的对外契约。
- 行为与 0.1.0 一致：闸门、上下文组装、沉默判定、提示词占位符均未变。

## [0.1.0] — 首个版本

- 定时把「当前状态 + 最近对话 + 时间信息」递给模型，由模型自己决定开不开口；沉默标记则不发消息、不写历史。
- 提供 `/心跳 status`、`/心跳 dry`、`/心跳 now` 三个命令。
- 可选读取 `status_monitor` 的当前状态；支持免打扰、发言间隔闸门、发送失败保护与未回复提醒。
