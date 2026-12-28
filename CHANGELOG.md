# 变更记录

格式：`## [版本] - YYYY-MM-DD`，只记对外可见的行为变化。

## [0.2.1] - 2026-12-28

- M125 心跳与用户消息并发撞车加固（方案 B，不改 AstrBot 核心）：每轮在「准备前 / 组完上下文 / 读完历史 / 进模型前 / 模型返回后发送前」多次复查主人最近一次说话时间，只要晚于本轮起点就安静放弃这一轮（不调模型、不发消息、不写历史）。
- 捕获 AstrBot `ConversationConflictError`（及同文本异常）：心跳构建/执行撞上会话被用户消息推进时直接放弃本轮，不再转降级路径重问一次。
- 收紧默认闸门：`min_gap_after_user_min` 默认 25 → 45 分钟，`startup_delay_sec` 默认 60 → 180 秒（重启后不再很快撞上第一条用户消息）。并发窗口缩小但未完全消除。
## [0.2.0] - 2026-12-28

- 新增可选的个人消息端阅读状态接入（H14，默认关）：`read_state_enabled` 开启后，每轮心跳（仅主人私聊）向本机个人消息端的只读接口问一次阅读/未读状态，在上下文里多一节【你的个人消息端阅读状态】；个人端离线、无可靠已读记录或请求失败一律写明「读不到，不作数」，并明确「未读只代表没在个人消息端读，不代表没看见」。
- 新增 6 个配置项：`read_state_enabled`、`read_state_url`、`read_state_token_file`、`read_state_conversation`、`read_state_timeout_sec`、`read_state_nudge_min`；口令只从文件读、不进日志；失败按 10 分钟限频 WARN。
- `read_state_nudge_min` > 0 时，只有「个人端在线 + 有可靠已读记录 + 有未读 + 等待满阈值分钟」才在提示词末尾追加一句轻提示（默认 0 = 关）。
- 离线测试：`test_offline.py` 补 63 项 H14 断言（默认 229 项）。

## [0.1.2] - 2026-12-27

- 主动轮的模型选择改为**跟随 AstrBot 的默认配置**：读取 `agent.config.model.provider_id`（由框架解析），并把 `fallback_provider_ids`、`request_max_retries` 与 `agent.config.misc.max_steps` 传给 `MainAgentBuildConfig`，主模型请求失败时按候选链自动重试。
- `fixed_provider` 不可用时不再静默失败：该 ID 不存在、或选到了非对话模型（无 `text_chat`，如 embedding/tts），自动回落到默认模型并记一条 WARN。
- 全部模型都失败时（框架返回 `role="err"` 的响应）不再把 `All chat models failed: …` 当成回复发出去、也不写进会话历史，只记 WARN 并跳过本轮。
- 主动轮构建配置改用官方 `MainAgentBuildConfig.from_config()`：压缩、超时、步数改从 AstrBot 的 `agent.config` 读取（原先手拼的字段并不存在，WebUI 上的相关配置静默失效）；只覆盖流式、消息投递、安全检查和 computer_use 四项。
- 心跳带上的会话历史过长时**自动分段汇总**：老历史每 20 条压成一段摘要，再合并成一份前情摘要；最近若干条原样保留（按条数与字符双上限，尾巴预算为总上限的 60%）；摘要缓存落盘，只重算有变化的那段；摘要压不出来时退回截断（只保留最近若干条）。
- 新增 8 个 `hist_*` 配置项：`hist_compress_enabled`、`hist_total_char_cap`、`hist_tail_keep`、`hist_chunk_size`、`hist_recompress_min_new`、`hist_seg_summary_chars`、`hist_total_summary_chars`、`hist_chunk_msg_chars`（默认值与代码兜底一致，可在配置页调整）。
- 离线测试：`test_offline.py` 补 8 条 `hist_*` 配置项断言（默认 166 项）；测试日志改写到临时目录，不再写入线上 `astrbot.log`。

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
