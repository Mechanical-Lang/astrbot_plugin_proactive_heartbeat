# 主动心跳（astrbot_plugin_proactive_heartbeat）

> 给「她」一个自己决定开不开口的机会，而不是由计时器替她开口。

---

## 一句话

**每 20 分钟把「现在的情况」递给她一次，由她自己决定说不说话。**
不想说就回 `<沉默>`，一条消息都不发。

| | 定时播报类插件 | 本插件 |
|---|---|---|
| 问的问题 | 到点了，该说什么 | 现在，**你想不想说话** |
| 谁决定说不说 | 计时器 + random | **模型自己** |
| 能不能不说 | 不能，被叫起来就必须产文字 | **能**，沉默是合法结果 |

所以 20 分钟一次也不会烦人：挡在她和"打扰你"之间的不是计时器，是她自己的判断。

---

## 它是怎么跑一轮的

```
定时循环（每 N 分钟 + 随机抖动）
  ├─ 在免打扰时段？              quiet_hours
  ├─ 你刚说过话（<N 分钟）？      min_gap_after_user_min
  └─ 通道是否连续失败？           send_guard_enabled
        ↓
组装上下文：当前状态（status_monitor）+ 最近对话历史 + 时间信息
        ↓
走 AstrBot 官方 Agent 管线（人设 / 工具 / 记忆钩子都在），请求她「现在想说什么」
        ↓
她输出沉默标记 → 什么都不发，不写历史
她输出文字     → 作为主动消息发出，历史里带 history_mark 前缀
```

主动轮用 `AgentWakeupEvent` + `build_main_agent`，不是绕开框架直接问 provider ——
所以人设、工具调用、状态注入这些钩子在主动轮里同样生效（AstrBot 4.30.0 适配版本）。

---

## 安装

1. 把整个仓库目录放进 `AstrBot/data/plugins/astrbot_plugin_proactive_heartbeat/`
2. 面板 → 插件 → 重载
3. 在插件配置里至少设置 **目标会话**（`target_sessions`）或打开 `auto_discover_targets`

要求 AstrBot `>= 4.30.0`（用到了 4.30 才有的 `AgentWakeupEvent`/`astr_agent_runtime`）；`status_monitor` 插件可选，装了才会带「当前状态」。本机个人消息端的只读阅读状态接口也可选接入（`read_state_enabled`，默认关；关着时不发请求、不改变上下文与提示词）。

---

## 常用命令

```
/心跳 status    # 配置、目标会话、你上次说话、上次心跳、上次开口、会话历史条数、状态读取
/心跳 dry       # 把「要递给她的一切」+「最终递给模型的话」发回给你看（不发消息、不写历史）
/心跳 now       # 立刻走一次完整流程（绕过所有闸门；她仍可选择沉默）
```

`now` / `dry` 都会绕过闸门 —— 敲命令的那一刻本身就是"你刚说过话"，不绕过就永远被
`min_gap_after_user_min` 拦住。

---

## 主要配置项

| key | 默认 | 说明 |
|---|---|---|
| `enable` | true | 总开关 |
| `heartbeat_interval_min` | 20 | 固定间隔 |
| `jitter_sec` | 120 | 每轮额外随机抖动，避免准点 |
| `quiet_hours` | `02:00-08:00` | 免打扰时段，支持跨天；留空 = 不限制 |
| `min_gap_after_user_min` | 45 | 你刚说过话就不插嘴（M125 起由 25 收紧） |
| `startup_delay_sec` | 180 | 启动后延迟多少秒才开始第一轮心跳（M125 起由 60 收紧） |
| `target_sessions` | `[]` | 目标会话 umo，如 `cat_bot:FriendMessage:123456789`；留空配合自动发现 |
| `auto_discover_targets` | true | 从记忆库/最近会话自动发现私聊目标 |
| `include_status` | true | 是否带 `status_monitor` 的当前状态 |
| `read_state_enabled` | false | 是否向本机个人消息端只读接口问一次主人的阅读/未读状态（仅主人私聊；离线/无已读记录/失败一律「读不到，不作数」，未读不代表没看见） |
| `read_state_nudge_min` | 0 | 未读轻提示阈值（分钟）；0 = 关，只在「在线+有可靠已读+未读≥阈值」时于提示词末尾加一句轻提示 |
| `prompt_template` | 内置模板 | 发给模型的提示词；清空 = 回到内置模板 |
| `silence_mark` | `<沉默>` | 沉默标记，只输出它就不发消息 |
| `history_mark` | `[心跳主动]` | 写进会话历史的标记 |
| `fixed_provider` | 空 | 固定用某个 provider；**建议设成便宜的小模型** |
| `context_char_cap` | 4000 | 上下文总量硬上限 |
| `send_guard_enabled` | false | 某平台连续发送失败达阈值后暂停其主动消息 |
| `no_reply_note_enabled` | true | 把「连着 N 次没被接住」如实写进提示词（不拦截，只是让她知道） |
| `no_reply_decay_enabled` | false | 未回复后按概率跳过整轮（跳过就不调模型） |

提示词可用占位符：`{context}`、`{silence_mark}`、`{now}`、`{last_user}`、`{last_ai}`、
`{time_since_last_chat}`、`{status}`。

---

## 成本

她沉默也要付一次完整调用 —— 判断本身就要问模型一次。默认 20 分钟一轮约 72 次/天，
建议把 `fixed_provider` 设成便宜的小模型；判断不需要旗舰模型。

---

## 离线测试

不启动 AstrBot、不连 QQ、不发消息，只跑断言：

```powershell
$env:ASTRBOT_ROOT="C:\path\to\AstrBot"   # 指向含 astrbot/ 包的安装目录
python test_offline.py
```

覆盖闸门、上下文组装、管线调用与降级、沉默判定、提示词占位符等；改动前后都应为全绿。

---

## 已知边界

- 主动轮会带上原会话历史，长会话时 token 成本会上去（`context_char_cap` 只限上下文片段，不限历史本身）。
- 沉默是合法结果，连续多轮不说话属正常，不是故障。
- 未回复统计只用于提示，不会自动降低频率（除非手动开 `no_reply_decay_enabled`）。

---

作者：Mechanical_Lang · 许可证：MIT
