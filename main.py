"""astrbot_plugin_proactive_heartbeat — 把「决定权」还给模型的心跳主动插件。

和 Conversa 的根本区别：
    Conversa 问的是「到点了，**该说什么**」——答案由插件的计时器和随机数决定，
    被叫起来就必须产出文字，于是只能说废话。
    本插件问的是「现在，**你想不想说话**」——答案由她自己给，
    「不说」是一个合法结果（输出沉默标记即可）。

      —— 这是本插件相对 Conversa 的**唯一核心增量**。其余机制都对齐 Conversa。

素材从哪来：
    · 对话历史 ← **接上原会话**（req.conversation = 当前会话对象）。
                 这是主证据：她看到的是你们真实的对话，不是拼出来的资料。
                 见 DESIGN §2 —— 不显式挂 conversation 就等于没有历史。
    · 当前状态 ← astrbot_plugin_status_monitor 的 compose(consume=False)，
                 无损读取，不干扰它自己的去重/心跳状态。
    · 长期记忆 ← 默认**不带**（接上原会话后属重复携带，且拖碎提示词缓存）。

写会话历史（对齐 Conversa）：
    · 提示词只发给模型；历史里只留一句 `history_mark` 占位（默认 `[心跳主动]`）
    · 用官方 `conversation_manager.add_message_pair` + segment 类追加
    · **发送成功之后**才写（避免发送失败时提前污染历史）

设计取舍与边界见 README 的「它是怎么跑一轮的」「已知边界」两节
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import re
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.message_components import Plain
from astrbot.api.star import Context, Star, StarTools, register

# 官方"追加一对消息"的 API（写会话历史用）—— 照 Conversa：
#   UserMessageSegment / AssistantMessageSegment 是框架内部格式，
#   配合 conversation_manager.add_message_pair 追加，
#   比"读出整份 history 再整体写回"更稳，也不会在插件层放大历史。
try:
    from astrbot.core.agent.message import (
        AssistantMessageSegment,
        TextPart,
        UserMessageSegment,
    )

    HAS_MESSAGE_SEGMENT = True
except ImportError:  # 老版本框架：降级成 dict 格式
    HAS_MESSAGE_SEGMENT = False

# --- 官方 Agent Pipeline（主动请求必须走这条路，才能带上人格/工具/记忆钩子） ---
#
# 4.30.0 起：`astrbot.core.astr_main_agent` → `astrbot.core.astr_agent_runtime.main_agent`；
# `astrbot.core.cron.events.CronMessageEvent` 整体移除，主动轮改用
# `astrbot.core.platform.agent_wakeup_event.AgentWakeupEvent`（需要 platform_meta）。
try:
    from astrbot.core.astr_agent_runtime.main_agent import (
        MainAgentBuildConfig,
        build_main_agent,
    )
    from astrbot.core.platform.agent_wakeup_event import AgentWakeupEvent
    from astrbot.core.pipeline.context_utils import call_event_hook
    from astrbot.core.provider.entities import ProviderRequest
    from astrbot.core.star.star_handler import EventType

    HAS_AGENT_PIPELINE = True
except ImportError:  # 老版本框架：降级为直接调 provider
    HAS_AGENT_PIPELINE = False

# 降级路径也要用；单独 import，别被上面的管线一起拖下水。
try:
    from astrbot.core.platform.message_session import MessageSession

    HAS_MESSAGE_SESSION = True
except ImportError:
    HAS_MESSAGE_SESSION = False

PLUGIN_NAME = "astrbot_plugin_proactive_heartbeat"

# ============================ ★ 对外契约：主动轮标记 ============================
# 键名：`proactive_heartbeat`（值恒为 True）
#
# 含义：**这一轮不是用户在跟 AI 聊天，是本插件自己发起的一次主动开口。**
# 不管是自动心跳轮，还是 `/心跳 now` 手动轮，事件上都会带上这个标记。
#
# 给别的插件用（他们那边只要一行）：
#
#     from astrbot.api.event import AstrMessageEvent
#
#     @staticmethod
#     def _is_proactive(event) -> bool:
#         if str(event.get_platform_name() or "").lower() == "cron":
#             return True
#         if event.get_extra("conversa_proactive"):
#             return True
#         if event.get_extra(PROACTIVE_MARK):     # ← 加这一条
#             return True
#         return False
#
#     # 然后在**抄录/采集**的钩子里也用它（这是关键，光在注入处用不够）：
#     @filter.on_llm_response()
#     async def on_llm_response(self, event, resp):
#         if self._is_proactive(event):
#             return                              # 主动轮不进原始档案
#         ...
#
# 为什么要这个：她选择沉默时 completion 就是 `<沉默>` 这五个字符。
# 不知道"这是主动轮"的插件会把它当成一句**她真说过的话**抄进档案，
# 于是记忆库里堆一串 `<沉默>`（2026-10-16 实测：11:38~11:53 录了 8 条）。
# 这些标记**不会**进会话历史（本插件沉默时一条历史都不写），所以只脏档案、不脏上下文。
PROACTIVE_MARK = "proactive_heartbeat"


def mark_proactive(event) -> bool:
    """在事件上打「这是主动轮」标记。失败返回 False（不抛，别拖垮心跳）。"""
    try:
        event.set_extra(PROACTIVE_MARK, True)
        return True
    except Exception:
        return False


def is_proactive_event(event) -> bool:
    """这个事件是不是主动轮（本插件自己用 + 给别人抄的参考实现）。"""
    try:
        return bool(event.get_extra(PROACTIVE_MARK))
    except Exception:
        return False

def _is_conversation_conflict(exc: BaseException) -> bool:
    """是不是 AstrBot 4.30 的会话乐观并发冲突（ConversationConflictError）。

    M125：心跳与用户消息同时改写同一会话时，AstrBot 的 create_event_writer /
    step 写入会抛 ConversationConflictError（"Conversation changed while preparing
    the request"）。插件不 import 核心异常类（版本间位置可能变），按类名和文本认。
    """
    try:
        if type(exc).__name__ == "ConversationConflictError":
            return True
        return "Conversation changed" in str(exc)
    except Exception:
        return False


# ==============================================================================

# 沉默标记的容错匹配：允许 <沉默> / [沉默] / 【沉默】 / (沉默) / 沉默: 等写法，
# 也允许模型只回这几个字并带上省略号或空格。
SILENCE_PATTERNS = (
    r"^[<\[【（(]\s*沉默\s*[>\]】）)]\s*[。.…!！~～]*$",
    r"^沉默\s*[。.…!！~～]*$",
    r"^[<\[【（(]\s*(no|silent|skip|pass)\s*[>\]】）)]\s*[。.…!！]*$",
    r"^[<\[【（(]\s*不说\s*[>\]】）)]\s*[。.…!！]*$",
    # ---- 「这条不出手」这类**自言自语**（2026-10-16 加，见 _is_self_talk）----
    r"^[<\[【（(]\s*不出手\s*[>\]】）)]\s*[。.…!！]*$",
    r"^[<\[【（(]\s*不开口\s*[>\]】）)]\s*[。.…!！]*$",
    r"^[<\[【（(]\s*先不说\s*[>\]】）)]\s*[。.…!！]*$",
    r"^[<\[【（(]\s*暂不发\s*[>\]】）)]\s*[。.…!！]*$",
)
_SILENCE_RE = [re.compile(p, re.IGNORECASE) for p in SILENCE_PATTERNS]

# 她"在心里嘀咕"而不是对用户说话的几种典型写法（**只在整条都像时才算**）。
#
# 为什么需要这个：线上实测她说出过
#     「（还没到 11:08。这条不出手。）」「11:07，还差一分钟。憋着。」
#     「（现在是 11:10。16 分我会说的等。）」
# —— 这些是**给自己看的进度备注**，不是要发给人看的话。
# 插件原来只认 `{silence_mark}` 那几个精确写法，于是把这些整段发出去（还写进了历史）。
# 判据做得很保守：必须**整条**满足「带括号 / 含明显元话术 / 不超过 40 字」，
# 宁可不判（照发），也不误吞一句真话。
_SELF_TALK_PATTERNS = (
    # 明确的"我这条不发 / 不出手 / 憋着"元话术
    r"我(这|本)?条.{0,6}(不(发|说|出)|算了|免了)",
    r"(这|本)(一)?(条|次|轮).{0,8}(不(发|说|出|开口)|算了|跳过)",
    r"(先|还是)?(憋|忍)(着|住)",
    r"不(出手|开口|发送)",
    # "还差一分钟 / 还差 3 分 / 差半分钟" —— 对表，不是说话
    r"(还)?差.{0,6}(分钟|分|秒|小时)",
    r"等.{0,4}(到|到点|点再)",
    # 沉默标记**后面**跟的"我改一下 / 我是想…"（见 _is_silence 的 ①b 条）
    r"(让|等)我(改|修|重来|重写)",
    r"其实(我)?(该|得|要|应该)",
    # 注意：这里**不能**写 `^(嗯|我|这|那)` —— 那会把
    # 「我这边看不见什么"系统发的东西"。」这种正经话也判成碎念（踩过，测试当场变红）。
)

# 「现在/已经 + 几点几分」这种纯报时的整句（她给自己对表用）。
# 只有**整条**满足才算，避免误吞「现在是 11 点，你睡不睡？」这类真话。
_CLOCK_TALK_RE = re.compile(
    # 「…几点几分…」 + 「…
    # 分…会/再/等/憋/忍…」—— 两句都是对表口气，整条才判
    r"^\s*[（(【\[]?[\s\S]{0,10}?"
    r"([一二三四五六七八九十两0-9]{0,3}\s*(分钟|分|秒|点)|差[\s\S]{0,4}(分钟|分|秒))"
    r"[\s\S]{0,30}?"
    r"(会|再|来|说|发|等|憋|忍|还|到)[\s\S]{0,12}[）)】\]]?\s*$"
)
_SELF_TALK_RE = [re.compile(p) for p in _SELF_TALK_PATTERNS]

# ★ 默认提示词模板。**必须与 `_conf_schema.json` 里 `prompt_template` 的 default 逐字相同。**
#   schema 里那份是为了让配置页显示出模板（不然是个空白框）；这里这份是兜底。
#   test_offline.py 有断言盯着两处相等 —— 改一处忘另一处会当场失败。
DEFAULT_PROMPT_TEMPLATE = (
    "（系统心跳：这不是她在跟你说话，也不是谁在问你 —— 是系统隔一会儿给你一次开口的机会而已。）\n"
    "（你此刻有没有**非说不可**的事？有就正常说；没有就不说。）\n"
    "（不说不是失职，也不用交代。不想说时**只输出 {silence_mark} 这一个词**，"
    "前面后面都别加任何字 —— 这样系统一条消息都不会发出去，她那边看不见任何东西。）\n\n"
    "{context}"
)


def _strip_mark(text: str, mark: str) -> str:
    """剃掉历史占位标记 —— 万一模型把它原样复述出来。

    照 Conversa 的 `_strip_proactive_summary_prefix`（main.py:154-158）：
    历史里写的是短标记（如 `[心跳主动]`），模型有时会把它当成话的一部分复述出来。
    """
    t = (text or "").strip()
    m = (mark or "").strip()
    if not t or not m:
        return t
    if t.startswith(m):
        t = t[len(m):].strip()
    return t


def _fmt_now(ts: float, fmt: str = "%Y-%m-%d %H:%M") -> str:
    try:
        return datetime.fromtimestamp(float(ts)).strftime(fmt)
    except Exception:
        return ""


def _is_self_talk(text: str) -> bool:
    """判断这是不是她**对自己**说的话（心里嘀咕），而不是要发给用户的话。

    只在"整条都像"时才返回 True，判据故意保守（宁可不判，也不误吞一句真话）：

      1. 长度 ≤ 60（自言自语都是短的）；
      2. 或者**整条被括号包住**（`（…）` / `(…)` / `【…】`），或者
         句子里出现明显的自我对话词（"我" / "这条" / "本" / "先" / "等"）并且
         命中 `_SELF_TALK_PATTERNS` 里的元话术；
      3. 必须命中至少一条 `_SELF_TALK_PATTERNS`。

    反例（必须**不**判成自言自语）：
      · 「（敲字）睡不着……正听着歌呢。」—— 有括号但没有元话术
      · 「我这边看不见什么"系统发的东西"。」—— 有"我"但没有元话术
    """
    t = (text or "").strip()
    if not t or len(t) > 60:
        return False
    # 纯报时的整句（「现在是 11:10。16 分我会说的等。」）—— 单独一条规则
    inner = re.sub(r"^[（(【\[]|[）)】\]]$", "", t).strip()
    if _CLOCK_TALK_RE.match(inner):
        return True
    if not any(r.search(t) for r in _SELF_TALK_RE):
        return False
    # 整条被括号包住 → 更像旁白
    if re.match(r"^[（(【\[].*[）)】\]]$", t, re.DOTALL):
        return True
    # 或者短句里带自我指向词
    return bool(re.search(r"(我|这条|本轮|本|先|还是|现在)", t)) and len(t) <= 40


def _is_chat_provider(prov) -> bool:
    """这个 provider 能不能当对话模型用（不 import 具体类，跨版本也不炸）。

    `get_provider_by_id()` 返回的是**所有类型**的 provider 实例
    （chat / tts / stt / embedding / rerank / decision）。插件的 `fixed_provider`
    是个自由填写的下拉框，填错类型（或那个 ID 后来被改成别的模型）时，
    直接塞给 `build_main_agent` 只会在下游报一句看不懂的错。
    对话模型一定有 `text_chat()`，别的没有 —— 用它判断够用且不用管版本差异。
    """
    return callable(getattr(prov, "text_chat", None))


def _is_silence(text: str) -> bool:
    """她这条算不算「不说话」。

    ★ 2026-10-16 真实故障（用户截图实证）：她不是干净地只回一个标记，而是
    **先写一句给自己看的旁白，再另起一行写沉默标记**：

        （还没到 11:08。这条不出手。）
        沉默。

        （现在是 11:10。16 分我会说的等。）
        <沉默>

    旧实现只看「**整条**是不是一个标记」，于是这两条都被当成话发出去了 ——
    用户在 QQ 里收到的就是这两段旁白。

    所以判据改成（顺序不能反）：
      ① **末尾**是沉默标记 → 整条都算沉默（旁白 + 标记 = 她其实不想说）；
      ①b 标记出现在中间、**它后面只剩"我改一下"这类碎念** → 也算沉默
          （线上实测 11:36：她写对了标记，后面又跟了一句 `Hmm，我这输出其实得是纯这一条。让我改。`）；
      ② 整条就是一个标记（老的严格写法，保住 `<沉默>` / `[沉默]` …）；
      ③ 整条是"自言自语"（给自己对表、说"这条不出手"）→ 也算沉默（兜底）。
    """
    t = (text or "").strip()
    if not t:
        return True
    # ① / ①b 看沉默标记出现的位置
    mark = _mark_position(t)
    if mark == "tail":
        return True
    if mark == "mid":
        return True
    # ② 整条就是一个标记
    if len(t) <= 24 and any(r.match(t) for r in _SILENCE_RE):
        return True
    # ③ 整条像自言自语
    return _is_self_talk(t)


def _mark_position(text: str) -> str | None:
    """沉默标记在这条回复里的位置：``"tail"``（末尾）/ ``"mid"``（后面只剩碎念）/ None。

    为什么不能只看"最后一行"：线上实测她会**写对标记之后又补一句碎念** ——

        小浪，又来了一个心跳。
        ……
        <沉默>

        Hmm，我这输出其实得是纯这一条。让我改。

    这是本来就要沉默的一轮，不能因为尾巴上多了一句自我纠正就把整条发出去。
    """
    lines = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
    if not lines:
        return None
    idx = None
    for i in range(len(lines) - 1, -1, -1):
        cand = re.sub(r"[。.…!！~～\s]+$", "", lines[i]).strip()
        if cand and len(cand) <= 24 and any(r.match(cand) for r in _SILENCE_RE):
            idx = i
            break
    if idx is None:
        return None
    head = "\n".join(lines[:idx]).strip()
    if len(head) > 200:          # 前面已经是"一篇正经话" → 不吞
        return None
    tail = lines[idx + 1:]
    if not tail:
        return "tail"
    # 标记后面只允许"碎念"：短，且每行都像自言自语
    if len("\n".join(tail)) <= 120 and all(
        _looks_like_self_talk_line(ln) for ln in tail
    ):
        return "mid"
    return None


def _looks_like_self_talk_line(line: str) -> bool:
    s = (line or "").strip()
    if not s or len(s) > 60:
        return False
    return any(r.search(s) for r in _SELF_TALK_RE)



def _hhmm(ts: float) -> str:
    try:
        return datetime.fromtimestamp(float(ts)).strftime("%H:%M")
    except Exception:
        return "??:??"


def _human_gap(seconds: float) -> str:
    s = max(0.0, float(seconds))
    if s < 90:
        return f"{int(s)} 秒"
    if s < 5400:
        return f"{s / 60:.0f} 分钟"
    if s < 86400:
        return f"{s / 3600:.1f} 小时"
    return f"{s / 86400:.1f} 天"


# ============================ 阅读状态（H14，个人消息端只读接口） ============================
# 契约见对外接口文档「个人消息端」§3.7（仓库里不写本机路径，这里只记要点）：
#   GET /api/ai/read-state?conversation=p_<主人的QQ号>   Authorization: Bearer <口令>
# 语义红线：QQ/OneBot 没有已读回执。「未读」只说明她没在**个人消息端**读，不代表没看见
# （完全可能正在 QQ / 手机上看了）。个人端离线、lastReadAt=null、请求失败时一律按「不知道」处理。
READ_STATE_DEFAULT_URL = "http://127.0.0.1:6200/api/ai/read-state"
READ_STATE_TITLE = "【你的个人消息端阅读状态】"
READ_STATE_WARN_INTERVAL_SEC = 600.0  # 持久失败时限频 WARN：10 分钟最多一条
READ_STATE_CACHE_TTL_SEC = 120.0  # _gather 到 _build_prompt 之间复用同一份结果的最长时间


def _build_read_state_url(base_url: str, conversation: str = "") -> str:
    """拼只读接口 URL；conversation 留空 = 用接口默认（主人私聊）。"""
    base = str(base_url or "").strip()
    if not base:
        return ""
    conv = str(conversation or "").strip()
    if not conv:
        return base
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}{urllib.parse.urlencode({'conversation': conv})}"


def _http_get_read_state(url: str, token: str, timeout: float = 3.0) -> dict:
    """同步 GET 个人消息端只读接口并解析 JSON。失败抛异常（异常文本里不出现 token）。"""
    if urllib.parse.urlparse(url).scheme not in ("http", "https"):
        raise ValueError("只支持 http/https 地址")
    req = urllib.request.Request(
        url,
        method="GET",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    data = json.loads(raw.decode("utf-8", errors="replace"))
    if not isinstance(data, dict) or data.get("ok") is not True:
        raise ValueError("接口返回 ok!=true")
    return data


def _read_state_online(data) -> bool:
    if not isinstance(data, dict) or data.get("ok") is not True:
        return False
    try:
        clients = int(data.get("clients") or 0)
    except Exception:
        clients = 0
    return bool(data.get("personalActive")) or clients > 0


def _read_state_is_reliable(data) -> bool:
    """读数是否「有信息」：在线（有连接或 personalActive）且有可靠已读记录。"""
    return _read_state_online(data) and data.get("lastReadAt") is not None


def _fmt_read_state_block(data, now_ts: float) -> str:
    """把接口响应格式化成上下文里的一节。任何不可靠情形都明说「读不到，不作数」。"""
    lines = [READ_STATE_TITLE]
    if not isinstance(data, dict) or data.get("ok") is not True:
        lines.append("- 这次没读到（接口没响应/配置不全），按「不知道」处理，不作数")
        return "\n".join(lines)
    if not _read_state_online(data):
        lines.append("- 她那边个人消息端没开着（离线），读不到她的阅读状态，不作数")
        return "\n".join(lines)
    last_read_at = data.get("lastReadAt")
    if last_read_at is None:
        lines.append(
            "- 个人消息端在线，但没有可靠的已读记录（历史消息没标过已读），读不到，不作数"
        )
        return "\n".join(lines)
    try:
        clients = int(data.get("clients") or 0)
    except Exception:
        clients = 0
    try:
        unread = max(0, int(data.get("unreadCount") or 0))
    except Exception:
        unread = 0
    try:
        unread_sec = max(0.0, float(data.get("unreadSinceSec") or 0))
    except Exception:
        unread_sec = 0.0
    try:
        read_ts = float(last_read_at) / 1000.0
    except Exception:
        read_ts = 0.0
    lines.append(
        f"- 她那边个人消息端在线（{clients} 个连接）"
        if clients > 0
        else "- 她那边个人消息端在线"
    )
    if unread > 0:
        lines.append(
            f"- 没在个人消息端读：你发过的消息有 {unread} 条未读，"
            f"最新一条已等了 {_human_gap(unread_sec)}"
        )
    else:
        lines.append(
            f"- 已读到最后一条（最近读完 {_hhmm(read_ts)}，"
            f"{_human_gap(max(0.0, float(now_ts or 0) - read_ts))}前）"
        )
    if bool(data.get("typing")):
        lines.append("- 她正在个人消息端输入…")
    lines.append(
        "- 注意：未读只说明她没在个人消息端看，不代表没看见（可能用 QQ 看了）；"
        "别据此质问，也别当成被晾着的证据"
    )
    return "\n".join(lines)


def _read_state_nudge_line(data, nudge_min: int, now_ts: float = 0.0) -> str:
    """轻提示：仅「在线+有可靠已读记录+unreadCount>0+等待分钟数≥阈值」才给，其余一律空串。"""
    try:
        m = int(nudge_min or 0)
    except Exception:
        m = 0
    if m <= 0 or not _read_state_is_reliable(data):
        return ""
    try:
        unread = max(0, int(data.get("unreadCount") or 0))
        unread_sec = max(0.0, float(data.get("unreadSinceSec") or 0))
    except Exception:
        return ""
    if unread <= 0 or unread_sec < m * 60:
        return ""
    return (
        f"（顺带一提：她那边个人消息端开着，你发过的消息还有 {unread} 条没在那边读，"
        f"已经等了 {_human_gap(unread_sec)}。这只是个事实，不代表她没看见；"
        f"想不想开口仍然由你自己决定。）"
    )


def _in_quiet(now: datetime, spec: str) -> bool:
    """quiet_hours 形如 "23:00-07:00"，支持跨天。空串=不设。"""
    spec = (spec or "").strip()
    if not spec or "-" not in spec:
        return False
    try:
        a, b = spec.split("-", 1)
        ah, am = (int(x) for x in a.strip().split(":"))
        bh, bm = (int(x) for x in b.strip().split(":"))
    except Exception:
        return False
    cur = now.hour * 60 + now.minute
    start = ah * 60 + am
    end = bh * 60 + bm
    if start == end:
        return False
    if start < end:
        return start <= cur < end
    return cur >= start or cur < end  # 跨天


@register(
    PLUGIN_NAME,
    "Mechanical_Lang",
    "每 20 分钟把状态+记忆+最近对话递给她一次，由她自己决定开不开口；输出沉默标记则不发消息。",
    "v0.1.1",
)
class ProactiveHeartbeat(Star):
    def __init__(self, context: Context, config: dict):
        super().__init__(context)
        self.context = context
        self.cfg = config or {}

        self._task: asyncio.Task | None = None
        self._stopped = False
        self._state_path: str | None = None
        # 并发护栏：自动轮和 `/心跳 now` 可能撞在一起。
        # 一轮里有 13 个 await 点，事件循环完全可能在中间切走 ——
        # 两边都读到"没跑过"、都过闸门，结果同一分钟发两条。
        # 用一把锁保证同一时刻只有一轮在跑。
        self._beat_lock = asyncio.Lock()

        # 离线保护（照 Conversa main.py:500-544）：按**平台**统计连续发送失败。
        # 只放内存，不落盘 —— 重启即清零。理由：通道恢复后本来就该立刻能说话，
        # 把"被封"状态持久化反而会让它在通道已恢复时还哑着。
        self._send_fail_counts: dict[str, int] = {}
        self._blocked_platforms: set[str] = set()

        # H14 阅读状态：最近一次拉取结果（给 _build_prompt 拼轻提示用）+ 限频 WARN 状态
        self._last_read_state: dict | None = None
        self._rs_last_warn_ts: float = 0.0
        self._rs_warn_suppressed: int = 0
        self._rs_failed_before: bool = False

    # ------------------------------------------------------------------ 生命周期

    async def initialize(self):
        try:
            data_dir = StarTools.get_data_dir(PLUGIN_NAME)
        except Exception:
            data_dir = os.path.join(os.getcwd(), "data", "plugin_data", PLUGIN_NAME)
        os.makedirs(str(data_dir), exist_ok=True)
        self._state_path = os.path.join(str(data_dir), "heartbeat_state.json")

        if not bool(self.cfg.get("enable", True)):
            logger.info(f"[{PLUGIN_NAME}] enable=false，心跳未启动")
            return

        self._task = asyncio.create_task(self._loop())
        interval = self._interval_min()
        logger.info(
            f"[{PLUGIN_NAME}] 心跳已启动 — interval={interval}min, "
            f"silence_mark={self._silence_mark()}, sessions={len(self._targets())}"
        )

    async def terminate(self):
        self._stopped = True
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
        logger.info(f"[{PLUGIN_NAME}] 心跳已停止")

    # ------------------------------------------------------------------ 配置读取

    def _g(self, key, default=None):
        v = self.cfg.get(key, default)
        return default if v is None else v

    @staticmethod
    def _clip(text: str, cap: int) -> str:
        """按字符数截断，超长时保留信息量更大的前半段。cap<=0 表示不截。"""
        t = (text or "").strip()
        if cap and cap > 0 and len(t) > cap:
            return t[:cap].rstrip() + " …（截断）"
        return t

    def _interval_min(self) -> float:
        try:
            v = float(self._g("heartbeat_interval_min", 20))
        except Exception:
            v = 20.0
        return max(1.0, v)

    def _silence_mark(self) -> str:
        return str(self._g("silence_mark", "<沉默>") or "<沉默>").strip()

    def _targets(self) -> list[str]:
        """目标会话 umo 列表。留空则自动从 persona_memory 的 session_map 推断私聊。"""
        raw = self._g("target_sessions", []) or []
        out = [str(x).strip() for x in raw if str(x).strip()]
        if out:
            return out
        if bool(self._g("auto_discover_targets", False)):
            return self._discover_targets()
        return []

    def _discover_targets(self) -> list[str]:
        """从 session_map 里挑出「私聊且最近活跃」的会话。"""
        qq = str(self._g("qq", "") or "").strip()
        found: list[str] = []
        try:
            db = self._memory_db()
            if not db or not os.path.exists(db):
                return found
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
            try:
                rows = conn.execute(
                    "SELECT umo, qq, last_seen FROM session_map "
                    "WHERE umo LIKE '%FriendMessage%' ORDER BY last_seen DESC"
                ).fetchall()
            finally:
                conn.close()
            for umo, q, _seen in rows:
                if str(umo).startswith("webchat:"):
                    continue  # 网页聊天不算「找她聊天」的场景
                if qq and str(q) != qq:
                    continue
                if umo not in found:
                    found.append(str(umo))
        except Exception as e:
            logger.warning(f"[{PLUGIN_NAME}] 自动发现会话失败: {e}")
        return found

    def _qq_of(self, umo: str) -> str:
        qq = str(self._g("qq", "") or "").strip()
        if qq:
            return qq
        # umo 形如 cat_bot:FriendMessage:123456789
        parts = str(umo).split(":")
        if len(parts) >= 3 and parts[-1].isdigit():
            return parts[-1]
        return ""

    def _memory_db(self) -> str:
        p = str(self._g("memory_db", "") or "").strip()
        if p:
            return p
        base = str(self._g("memory_data_dir", "") or "").strip()
        if not base:
            base = os.path.join(
                os.getcwd(), "data", "plugin_data", "astrbot_plugin_persona_memory"
            )
        return os.path.join(base, "memory.db")

    # ------------------------------------------------------------------ 阅读状态（H14）

    def _read_state_enabled(self) -> bool:
        return bool(self._g("read_state_enabled", False))

    def _is_owner_private(self, umo: str) -> bool:
        """只对「主人私聊」拉个人端阅读状态；群聊/别人会话/其他平台都不拉。"""
        u = str(umo or "").strip()
        if "FriendMessage" not in u:
            return False
        owner = str(self._g("qq", "") or "").strip()
        if not owner:
            parts = u.split(":")
            if len(parts) < 3 or not parts[-1].isdigit():
                return False
            owner = parts[-1]
        return u.rsplit(":", 1)[-1] == owner

    def _rs_warn(self, msg: str, token: str = "") -> None:
        """限频 WARN：持久失败 10 分钟最多打一条；token 永不进日志。"""
        self._rs_failed_before = True
        now = time.time()
        if now - self._rs_last_warn_ts < READ_STATE_WARN_INTERVAL_SEC:
            self._rs_warn_suppressed += 1
            return
        extra = ""
        if self._rs_warn_suppressed:
            extra = f"（期间另有 {self._rs_warn_suppressed} 次同类失败未重复打印）"
            self._rs_warn_suppressed = 0
        text = str(msg)
        if token:
            text = text.replace(token, "***")
            text = text.replace(urllib.parse.quote(token, safe=""), "***")
        self._rs_last_warn_ts = now
        try:
            logger.warning(f"[{PLUGIN_NAME}] 个人端阅读状态读取失败：{text}{extra}")
        except Exception:
            pass

    async def _read_state_section(self, umo: str, now_ts: float) -> tuple[str, dict | None]:
        """拉一次个人端阅读状态并格式化成上下文一节。返回 (节文本, 原始 data 或 None)。"""
        if not self._read_state_enabled():
            return "", None
        base = str(self._g("read_state_url", READ_STATE_DEFAULT_URL) or "").strip()
        url = _build_read_state_url(base, str(self._g("read_state_conversation", "") or ""))
        if not url:
            self._rs_warn("read_state_url 为空")
            return _fmt_read_state_block(None, now_ts), None
        token_file = str(self._g("read_state_token_file", "") or "").strip()
        token = ""
        if not token_file:
            self._rs_warn("read_state_token_file 未配置")
        else:
            try:
                with open(token_file, "r", encoding="utf-8") as f:
                    token = f.read().strip()
                if not token:
                    self._rs_warn("token 文件为空")
            except OSError as e:
                self._rs_warn(f"读 token 文件失败：{type(e).__name__}: {e}")
        if not token:
            return _fmt_read_state_block(None, now_ts), None
        try:
            timeout = float(self._g("read_state_timeout_sec", 3) or 3)
        except Exception:
            timeout = 3.0
        timeout = max(0.5, min(30.0, timeout))
        try:
            data = await asyncio.to_thread(_http_get_read_state, url, token, timeout)
        except Exception as e:
            self._rs_warn(f"{type(e).__name__}: {e}", token)
            return _fmt_read_state_block(None, now_ts), None
        if self._rs_failed_before:
            self._rs_failed_before = False
            self._rs_warn_suppressed = 0
            try:
                logger.info(f"[{PLUGIN_NAME}] 个人端阅读状态读取恢复正常")
            except Exception:
                pass
        return _fmt_read_state_block(data, now_ts), data

    def _read_state_nudge(self, umo: str) -> str:
        """提示词末尾的轻提示（H14 可选）：只在刚拉过、够新、够了阈值时给。"""
        try:
            nudge_min = int(self._g("read_state_nudge_min", 0) or 0)
        except Exception:
            nudge_min = 0
        if nudge_min <= 0:
            return ""
        st = self._last_read_state
        if not isinstance(st, dict) or st.get("umo") != str(umo or ""):
            return ""
        now = time.time()
        if now - float(st.get("ts") or 0.0) > READ_STATE_CACHE_TTL_SEC:
            return ""
        return _read_state_nudge_line(st.get("data"), nudge_min, now)

    # ------------------------------------------------------------------ 心跳主循环

    async def _loop(self):
        # 启动后先等一会儿，别和 AstrBot 的初始化抢资源
        await asyncio.sleep(float(self._g("startup_delay_sec", 180) or 180))
        while not self._stopped:
            interval = self._interval_min()
            try:
                await self._beat()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"[{PLUGIN_NAME}] 心跳异常: {e}", exc_info=True)
                interval = max(interval, 5.0)
            # 加一点抖动，避免每天同一分钟准点开口（这才是真随机）
            jitter = random.uniform(0, float(self._g("jitter_sec", 120) or 0))
            try:
                await asyncio.sleep(interval * 60 + jitter)
            except asyncio.CancelledError:
                raise

    async def _beat(self, force: bool = False):
        """跑一轮心跳。force=True 由手动命令用 —— 绕过所有闸门。

        为什么必须支持 force：`/心跳 now` 是你敲的，而敲命令本身就是"你刚说过话"。
        不加 force 的话，每次手动触发都会被 min_gap_after_user_min 拦掉，
        表现就是「发了命令，日志说跳过，什么都没发生」——踩过两次。

        并发护栏：整轮套一把 `_beat_lock`。自动轮和手动命令撞在一起时，
        后来者**直接返回**（不是排队）——排队没意义，等它排到时机早过了。
        """
        if self._beat_lock.locked():
            logger.info(f"[{PLUGIN_NAME}] 已有一轮心跳在跑，本次跳过（避免重复开口）")
            return

        async with self._beat_lock:
            targets = self._targets()
            if not targets:
                logger.warning(
                    f"[{PLUGIN_NAME}] 没有目标会话（config.target_sessions 为空且未开启自动发现），跳过"
                )
                return

            now = datetime.now()
            if not force and _in_quiet(now, str(self._g("quiet_hours", "") or "")):
                logger.debug(f"[{PLUGIN_NAME}] 免打扰时段，跳过")
                return

            for umo in targets:
                if self._stopped:
                    return
                try:
                    await self._beat_one(umo, force=force)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error(f"[{PLUGIN_NAME}] {umo} 心跳失败: {e}", exc_info=True)
                await asyncio.sleep(float(self._g("between_sessions_sec", 5) or 5))

    async def _beat_one(self, umo: str, force: bool = False):
        qq = self._qq_of(umo)
        now_ts = time.time()

        # ① 你刚说过话就别插嘴（避免抢在真实对话中间）—— 手动触发时跳过
        last_user_ts = self._last_user_ts(qq)
        gap_after_user = float(self._g("min_gap_after_user_min", 45) or 0) * 60
        if not force and last_user_ts and gap_after_user > 0 and (now_ts - last_user_ts) < gap_after_user:
            logger.info(
                f"[{PLUGIN_NAME}] {umo} 跳过：你 {_human_gap(now_ts - last_user_ts)}前刚说过话"
            )
            return

        # ①b 你说过话了 → 「连续没回」计数清零
        ent = self._entry(umo)
        spoke = float(ent.get("last_spoke_ts") or 0)
        if spoke and last_user_ts > spoke and int(ent.get("no_reply_count") or 0) > 0:
            ent["no_reply_count"] = 0
            st_all = self._load_state()
            st_all[umo] = ent
            self._save_state(st_all)
            logger.info(f"[{PLUGIN_NAME}] {umo} 你回话了，「连续没回」计数已清零")

        # ② 距上次心跳太近就跳过 —— 手动触发时跳过
        last_beat = float(ent.get("last_beat_ts") or 0)
        if not force and last_beat and (now_ts - last_beat) < self._interval_min() * 60 * 0.8:
            logger.debug(f"[{PLUGIN_NAME}] {umo} 跳过：距上次心跳过近")
            return

        # ②b 离线保护（照 Conversa main.py:509-544）
        #     这个平台连续发送失败达阈值 → 暂停主动，省掉后续昂贵的 Agent 调用。
        #     注意位置：在**调用模型之前**拦，否则钱已经花了。
        if self._blocked(umo):
            logger.warning(
                f"[{PLUGIN_NAME}] {umo} 跳过：该平台处于离线保护中"
                f"（连续发送失败 {self._send_fail_counts.get(self._platform_of(umo), 0)} 次）"
            )
            return

        # ③ 防重放（照 Conversa 的 has_fired / mark_fired 思路）
        #    同一分钟内重复触发会被挡掉 —— 比如手动命令和自动轮撞在一起、
        #    或者状态文件读写竞态导致同一轮跑两遍。
        tag = f"beat@{_fmt_now(now_ts, '%Y-%m-%d %H:%M')}"
        if not force and tag in (ent.get("fired_tags") or {}):
            logger.info(f"[{PLUGIN_NAME}] {umo} 跳过：本轮（{tag}）已经触发过")
            return

        # ③b 【乙】连续没得到回应 → 插件自己降触发概率（照 Conversa main.py:1261）
        #     掷骰子决定这一轮要不要**整个跳过**。位置很关键：在**调用模型之前**，
        #     所以跳过就是真省钱（不只是一句提醒）。
        #     手动触发不掷骰子 —— 你敲了命令就一定要跑。
        if self._should_skip_for_probability(umo, force=force):
            # 记 last_beat_ts，让间隔闸门照常生效；但不写 fired_tags，
            # 这样这只是"这一轮没触发"，不是"这一轮已经跑过"。
            self._mark_fired(umo, tag, now_ts, spoke=False, mark_tag=False)
            return

        # ④ 组装她看到的一切
        # ①c 【M125】准备上下文期间你又说话了 → 放弃这轮（不调模型、不发、不写历史）
        if not force and self._user_spoke_since(qq, now_ts):
            logger.info(
                f"[{PLUGIN_NAME}] {umo} 跳过：本轮准备期间你又发消息了，放弃这轮（M125）"
            )
            return

        context_text = await self._gather(umo=umo, qq=qq, now_ts=now_ts)

        # ①d 【M125】组上下文本身也要花时间，组完再确认一次
        if not force and self._user_spoke_since(qq, now_ts):
            logger.info(
                f"[{PLUGIN_NAME}] {umo} 跳过：本轮准备期间你又发消息了，放弃这轮（M125）"
            )
            return

        if bool(self._g("dry_run", False)):
            logger.info(f"[{PLUGIN_NAME}] [dry_run] 将发给 {umo} 的上下文：\n{context_text}")
            self._mark_fired(umo, tag, now_ts, spoke=False)
            return

        # ⑤ 交给她决定
        decision = await self._ask(context_text=context_text, umo=umo, now_ts=now_ts, force=force)
        if decision is None:
            return  # 调用失败，不记状态，下轮再试

        text, sent_by_agent = decision
        if not text or _is_silence(text):
            logger.info(
                f"[{PLUGIN_NAME}] 🔇 {umo} 她选择不说话（{(text or '').strip()[:20]!r}）"
                f" —— 不写入会话历史"
            )
            self._mark_fired(umo, tag, now_ts, spoke=False)
            return

        logger.info(f"[{PLUGIN_NAME}] 💬 {umo} 她说: {text[:60]}...")
        self._mark_fired(umo, tag, now_ts, spoke=True)

    # ------------------------------------------------------------------ 素材收集

    async def _gather(self, *, umo: str, qq: str, now_ts: float) -> str:
        """组装 `{context}` —— **只放状态**，别的一律不放。

        对话历史**不在这里**：它由 `_history_contexts()` 取出后装到 `req.contexts`（见 `_ask_pipeline`）。
        长期记忆**已整块删除**（DESIGN D9/D10）：接上原会话后属重复携带，
        且那块内容随日期变化会让提示词前缀失效 —— 官方缓存只认"从头一模一样"，
        命中 0.1 元/百万 token、未命中 1 元/百万，差 10 倍。
        记忆注入由 persona_memory 在正常对话轮里做，不归本插件。
        """
        parts: list[str] = []
        self._last_read_state = None

        now_str = datetime.fromtimestamp(now_ts).strftime("%Y-%m-%d %H:%M")
        last_user_ts = self._last_user_ts(qq)
        since = _human_gap(now_ts - last_user_ts) if last_user_ts else "未知（查不到记录）"

        parts.append(
            "【现在】\n"
            f"- 当前时间：{now_str}\n"
            f"- 距离你上次说话：{since}"
        )

        # 状态（无损读，不干扰 status_monitor 自己的去重状态；平时为空）
        if bool(self._g("include_status", True)):
            status = self._read_status()
            if status:
                parts.append("【你正在干什么】（来自状态监控）\n" + status)
            else:
                parts.append("【你正在干什么】\n- （没读到状态：状态监控没开、游戏端失联，或当前窗口都在跳过名单里）")

        # 阅读状态（H14）：仅「开关打开 + 主人私聊」才拉；其余情况不碰网络、上下文与改造前一致。
        if self._read_state_enabled() and self._is_owner_private(umo):
            rs_text, rs_data = await self._read_state_section(umo, now_ts)
            if rs_text:
                parts.append(rs_text)
            self._last_read_state = {
                "umo": str(umo or ""),
                "ts": time.time(),
                "data": rs_data,
            }
            try:
                if rs_data:
                    logger.info(
                        f"[{PLUGIN_NAME}] 阅读状态：online={_read_state_online(rs_data)} "
                        f"unread={rs_data.get('unreadCount')} "
                        f"unreadFor={rs_data.get('unreadSinceSec')}s "
                        f"typing={bool(rs_data.get('typing'))} "
                        f"lastReadAt={'null' if rs_data.get('lastReadAt') is None else 'ok'}"
                    )
                else:
                    logger.info(f"[{PLUGIN_NAME}] 阅读状态：这轮没读到（失败原因已按限频 WARN 记录）")
            except Exception:
                pass

        # 长期记忆**不带**（DESIGN D9）。
        # 接上原会话后她看到的就是你们真实的对话，再叠画像+压缩记忆属于重复携带，
        # 而且那块内容随日期变化会让提示词前缀失效 —— 官方缓存只认"从头一模一样"，
        # 命中 0.1 元/百万 token、未命中 1 元/百万，差 10 倍。
        # 记忆本身由 persona_memory 在正常对话轮里注入，不归本插件管。

        joined = "\n\n".join(parts)

        # 总量闸：每轮都要发，上下文必须有硬上限。
        total_cap = int(self._g("context_char_cap", 4000) or 0)
        if total_cap > 0 and len(joined) > total_cap:
            joined = joined[:total_cap].rstrip() + "\n\n…（上下文过长已截断）"
        return joined

    def _read_status(self) -> str:
        """从 status_monitor 无损读取当前状态文本。失败返回空串（诊断见 _status_diag）。"""
        text, _why = self._read_status_verbose()
        return text

    def _read_status_verbose(self) -> tuple[str, str]:
        """返回 (状态文本, 为什么没有)。诊断要能一眼看出卡在哪一步。"""
        star = self._find_star("astrbot_plugin_status_monitor")
        if star is None:
            return "", "找不到 astrbot_plugin_status_monitor 实例（它没加载？）"

        fn = getattr(star, "compose", None)
        if not callable(fn):
            return "", f"找到了实例 {type(star).__name__}，但它没有 compose() 方法"

        # compose(consume=False) 是它自己的「只渲染不消费」入口 ——
        # 不去动它的 _last_inject_text / _last_inject_at，所以不会打乱它的注入节奏。
        try:
            text = fn(consume=False)
        except TypeError:
            try:
                text = fn(False)
            except Exception as e:
                return "", f"compose(False) 抛异常: {e!r}"
        except Exception as e:
            return "", f"compose(consume=False) 抛异常: {e!r}"

        text = str(text or "").strip()
        if not text:
            snap = getattr(star, "_snapshot", None)
            last = getattr(star, "_last_contact", 0) or 0
            if not snap:
                return "", "compose() 返回空：status_monitor 还没拿到过快照（游戏端刚连上？）"
            if last and (time.time() - last) > 60:
                return "", f"compose() 返回空：与游戏端失联 {_human_gap(time.time() - last)}"
            return "", "compose() 返回空：当前状态不值一提（例如全部在跳过名单里）"
        return text, ""

    def _find_star(self, name: str):
        """按插件名找**插件实例**（可调方法的那一个），找不到返回 None（不抛）。

        坑：Context.get_all_stars() 返回的是 StarMetadata 列表，不是实例。
        真正能用的是 metadata.star_cls（可能就是实例本身，也可能是类）。
        之前直接拿 metadata 去调 compose()，AttributeError 被静默吞掉，
        表现就是「状态一直读不到」而日志里什么都没有。
        """
        candidates = []

        # ① 官方入口：Context.get_all_stars() → StarMetadata 列表
        try:
            getter = getattr(self.context, "get_all_stars", None)
            if callable(getter):
                for md in getter() or []:
                    if self._meta_matches(md, name):
                        candidates.extend(self._unwrap(md))
        except Exception as e:
            logger.debug(f"[{PLUGIN_NAME}] get_all_stars 失败: {e}")

        # ② 兜底：直接翻 star manager 的实例表（老版本属性名不一）
        if not candidates:
            try:
                mgr = getattr(self.context, "_star_manager", None) or getattr(
                    self.context, "star_manager", None
                )
                if mgr is not None:
                    for attr in ("star_insts", "stars", "_stars"):
                        insts = getattr(mgr, attr, None)
                        if not insts:
                            continue
                        it = insts.values() if isinstance(insts, dict) else insts
                        for inst in it:
                            if self._star_matches(inst, name):
                                candidates.append(inst)
            except Exception as e:
                logger.debug(f"[{PLUGIN_NAME}] star_manager 兜底失败: {e}")

        # ③ 挑一个真的有 compose 的
        for inst in candidates:
            if inst is not None and callable(getattr(inst, "compose", None)):
                return inst
        # 没有 compose 也返回第一个真实例，让上层拿到明确信息
        for inst in candidates:
            if inst is not None:
                return inst
        logger.debug(f"[{PLUGIN_NAME}] 找不到插件实例 {name}")
        return None

    @staticmethod
    def _unwrap(md):
        """把 StarMetadata 拆成可能持有 compose 的候选对象，实例优先、类兜底。"""
        out = []
        inst = getattr(md, "star_cls", None)
        if inst is not None:
            out.append(inst)
            # star_cls 有时是「实例的类」；实例方法拿不到就试类上的
            if not callable(getattr(inst, "compose", None)):
                cls_type = getattr(md, "star_cls_type", None)
                if cls_type is not None and cls_type is not inst:
                    out.append(cls_type)
        return out

    @staticmethod
    def _meta_matches(md, name: str) -> bool:
        for attr in ("name", "root_dir_name"):
            if str(getattr(md, attr, "") or "") == name:
                return True
        mod = getattr(md, "module_path", None) or ""
        return name in str(mod)

    @staticmethod
    def _star_matches(inst, name: str) -> bool:
        if inst is None:
            return False
        for attr in ("name", "root_dir_name"):
            if str(getattr(inst, attr, "") or "") == name:
                return True
        cls = getattr(inst, "__class__", None)
        for attr in ("name", "root_dir_name"):
            if str(getattr(cls, attr, "") or "") == name:
                return True
        return name in (getattr(cls, "__module__", "") or "")

    # 说明：曾经有一个 `_read_memory()` 在这里，只读打开 memory.db 把
    # 「画像 + 锁定事实 + 私密画像 + 近期压缩记忆」拼进提示词（由 `include_memory`
    # 等一组开关控制）。**已整块删除**（DESIGN D9/D10），理由：
    #   · 接上原会话后她看到的就是真实对话，这些属于重复携带；
    #   · 那块内容随日期变化 → 提示词前缀失效 → 官方缓存（0.1 vs 1 元/百万 token）白丢；
    #   · 记忆注入本来就是 persona_memory 在正常对话轮里做的事，不归本插件。
    # 注意 `memory.db` **仍然要用**，但只用于两件轻量的事：
    #   `_last_user_ts()`（距上次说话多久）与 `_discover_targets()`（自动发现私聊会话）。

    def _last_user_ts(self, qq: str) -> float:
        """读你最后一次说话的**真实**时间（只读）。"""
        db = self._memory_db()
        if not qq or not os.path.exists(db):
            return 0.0
        try:
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
            try:
                row = conn.execute(
                    "SELECT MAX(ts) FROM raw_messages WHERE qq=? AND role='user'",
                    (qq,),
                ).fetchone()
            finally:
                conn.close()
            return float(row[0]) if row and row[0] else 0.0
        except Exception:
            return 0.0

    def _user_spoke_since(self, qq: str, since_ts: float) -> bool:
        """【M125】自 since_ts 之后你又发过消息吗？只读记忆库，读不到按没说过处理。"""
        try:
            ts = self._last_user_ts(qq)
        except Exception:
            return False
        return bool(ts and ts > float(since_ts or 0.0))

    # ------------------------------------------------------------------ 让她决定

    async def _ask(self, *, context_text: str, umo: str, now_ts: float | None = None,
                   force: bool = False):
        """把上下文递给她，返回 (文本, 是否已被工具发出去) 或 None（失败）。

        **历史自己挂**（`req.contexts`）—— 见 `_ask_pipeline` 里那段长注释：
        官方管道在这个调用姿势下**不会**替我们装历史（实测：`collected_request`
        为 False，`collect_initial_request` 根本不跑），所以必须显式把
        `conversation.history` 装进 `req.contexts`，否则她看到的历史是空的。
        """
        # `{last_user}` / `{last_ai}` 只在模板真的用到时才去解析历史。
        #
        # 为什么值得省这一步：`conv.history` 是整份 JSON 字符串（本机实测那个会话有
        # 341 万字符），`json.loads` 必须读完整串才能取出最后两条 —— 是一笔不小的
        # 每轮固定开销。而内置模板根本不用这两个占位符。
        last_user = last_ai = ""
        if self._template_wants_last_messages():
            last_user, last_ai = await self._last_messages(umo)
        prompt = self._build_prompt(context_text, umo=umo, now_ts=now_ts,
                                    last_user=last_user, last_ai=last_ai)

        # 会话历史：管道不替我们装，所以在 `_ask_pipeline` 里自己取、装到 req 上。
        # 这里传 None 表示"还没取"（见 `_ask_pipeline` 开头）。

        if not HAS_AGENT_PIPELINE:
            text = await self._ask_legacy(prompt, umo)
            return (text, False) if text is not None else None

        try:
            return await self._ask_pipeline(prompt, umo, None, now_ts=now_ts, force=force)
        except Exception as e:
            if _is_conversation_conflict(e):
                # 【M125】心跳撞上用户消息：安静放弃，绝不走降级重新问一次再发
                logger.info(
                    f"[{PLUGIN_NAME}] {umo} 心跳准备期间会话被你的消息推进，放弃本轮（M125）: {e}"
                )
                return None
            logger.error(f"[{PLUGIN_NAME}] Agent Pipeline 失败，转降级: {e}", exc_info=True)
            text = await self._ask_legacy(prompt, umo)
            return (text, False) if text is not None else None

    def _template_wants_last_messages(self) -> bool:
        """当前提示词模板是否用到 `{last_user}` / `{last_ai}`。

        用来避免为一个用不上的占位符去整份解析会话历史（可能几百 MB 字符）。
        """
        tpl = str(self._g("prompt_template", "") or "").strip()
        if not tpl:
            return False          # 内置模板不含这两个占位符
        return "{last_user}" in tpl or "{last_ai}" in tpl

    def _default_template(self) -> str:
        """没配 prompt_template 时用的内置模板。

        **与 `_conf_schema.json` 里 `prompt_template` 的 default 必须保持一致。**
        两处是同一个字符串的两个落点：
          · schema 里那份 → 让配置页**显示出**默认模板（不然是个空白框，你得猜）
          · 这里这份      → 兜底（配置为空、或被清空时仍能用）
        改默认模板时**两处一起改**，`test_offline.py` 里有断言盯着它们相等。
        """
        return DEFAULT_PROMPT_TEMPLATE

    def _soften_note(self, umo: str) -> str:
        """【甲】把"你已经连着 N 次开口都没被接住"如实写进提示词。

        这一条**只加压力，不拦触发** —— 决定权仍在她。
        真正降触发概率的是【乙】`_no_reply_trigger_factor`，两件事彼此独立。

        次数如实报真实值（不封顶）：`no_reply_soften_cap = 0` 表示不封顶。
        """
        if not umo or not self._no_reply_note_enabled():
            return ""
        try:
            raw = int(self._entry(umo).get("no_reply_count") or 0)
        except Exception:
            raw = 0
        if raw <= 0:
            return ""
        # 报给她的次数：cap<=0 = 不封顶，如实说真实次数。
        # 注意别用 `int(self._g(...) or 5)` —— 0 是假值会被换成默认值。
        try:
            cap = max(0, int(self._g("no_reply_soften_cap", 0)))
        except Exception:
            cap = 0
        n = raw if cap <= 0 else min(cap, raw)
        return (
            f"【重要】你已经连着 {n} 次主动开口，她都没接。"
            f"这一次请把开口门槛抬得更高：除非你手上有一件**具体、非说不可**的事，"
            f"否则直接回 {self._silence_mark()}。"
            f"这不是任务，你也可以只是安静地待着。"
        )

    def _build_prompt(self, context_text: str, *, umo: str = "", now_ts: float | None = None,
                      last_user: str = "", last_ai: str = "") -> str:
        """组装**发给模型**的提示词（可用模板配置）。

        注意与「写进历史的占位标记」是两样东西 —— 见 DESIGN §3：
        提示词只发给模型；历史里只留 `history_mark`。

        占位符（对齐 Conversa 的 `_proactive_reply`，另加本插件自己的）：
          {context}  {silence_mark}  {now}
          {last_user}  {last_ai}  {time_since_last_chat}  {status}  {soften_note}
        """
        tpl = str(self._g("prompt_template", "") or "").strip() or self._default_template()

        ts = float(now_ts or time.time())
        qq = self._qq_of(umo) if umo else ""
        last_user_ts = self._last_user_ts(qq) if qq else 0.0
        since = _human_gap(ts - last_user_ts) if last_user_ts else "未知"

        status_text = ""
        if bool(self._g("include_status", True)):
            status_text, _why = self._read_status_verbose()

        soften = self._soften_note(umo)

        values = {
            "context": context_text,
            "silence_mark": self._silence_mark(),
            "now": _fmt_now(ts),
            "last_user": self._clip(last_user, 200),
            "last_ai": self._clip(last_ai, 200),
            "time_since_last_chat": since,
            "status": status_text or "",
            "soften_note": soften,
        }
        try:
            out = tpl.format(**values)
        except KeyError as e:
            # 未知占位符：别让整轮崩掉，退化成原样返回并告警
            logger.warning(f"[{PLUGIN_NAME}] 提示词模板含未知占位符 {e}，已按原样使用")
            out = tpl
        except Exception as e:
            logger.warning(f"[{PLUGIN_NAME}] 提示词模板格式化失败: {e!r}，已按原样使用")
            out = tpl

        # 软化提醒：内置模板不含 {soften_note}，所以要额外挂上去；
        # 自定义模板若已用过该占位符就不再重复追加。
        if soften and "{soften_note}" not in tpl:
            out = out.rstrip() + "\n\n" + soften
        # 阅读状态轻提示（H14，可选）：只有 nudge_min>0 且「在线+未读+等待≥阈值」才追加；
        # 关着 / 不满足条件时一个字都不加（与改造前完全一致）。
        try:
            nudge = self._read_state_nudge(umo)
        except Exception:
            nudge = ""
        if nudge:
            out = out.rstrip() + "\n\n" + nudge
        return out

    async def _ask_pipeline(self, prompt: str, umo: str, history: list[dict] | None,
                            now_ts: float | None = None, force: bool = False):
        """走官方 Agent Pipeline 问她一次。

        `history` 是当前会话的整份历史；传 None 表示**在这里自己取**
        （`_history_contexts()`），取到后**原样装到 `req.contexts`** ——
        管道不会替我们装，见下面对 `req` 的注释。
        """
        qq = self._qq_of(umo)
        round_ts = float(now_ts) if now_ts else time.time()
        if not force and now_ts is not None and self._user_spoke_since(qq, round_ts):
            # 【M125】进入管道前你又发消息了 → 安静放弃本轮
            logger.info(
                f"[{PLUGIN_NAME}] {umo} 跳过：心跳准备期间你刚发过消息，放弃这轮（M125）"
            )
            return None
        if history is None:
            history = await self._history_contexts(umo)
        # 【M125】读历史也可能花几秒（线上历史很大），读完再确认一次
        if not force and now_ts is not None and self._user_spoke_since(qq, round_ts):
            logger.info(
                f"[{PLUGIN_NAME}] {umo} 跳过：读取历史期间你又发消息了，放弃这轮（M125）"
            )
            return None
        session = MessageSession.from_str(umo)
        # 4.30：CronMessageEvent 没了，主动轮事件换成 AgentWakeupEvent。
        # 它要求 platform_meta 与 session.platform_id 一致，所以先解析平台。
        platform = self.context.get_platform_inst(session.platform_id)
        if platform is None:
            logger.warning(f"[{PLUGIN_NAME}] 找不到平台适配器 {session.platform_id}，本轮跳过: {umo}")
            return None
        cron_event = AgentWakeupEvent(
            context=self.context,
            session=session,
            platform_meta=platform.meta(),
            prompt=prompt,
            source="plugin",
            source_id=PLUGIN_NAME,
        )
        mark_proactive(cron_event)

        sent_flag = {"sent": False}

        astr_conf = self.context.get_config(umo=umo) or {}
        provider_settings = astr_conf.get("provider_settings", {}) if astr_conf else {}

        # ★ 模型选择要**跟着 AstrBot 的默认配置走**（2026-12-04 修）。
        #
        # 4.x 的模型选择与候选链都在 `agent.config.model` 里：
        #   provider_id            = 默认模型（`_resolve_using_provider` 只在这个位置读）
        #   fallback_provider_ids  = 候选模型，官方 runner 会按顺序逐个重试
        #   request_max_retries    = 单模型的请求重试次数
        # 以前插件一个都没读，只认自己的 `fixed_provider`：
        #   · 填了固定模型 → 只传它一个，**候选链一条都没递进去**
        #     → 它一挂（本机 lm_studio 没起 / 401 / 模型改名），这轮就整轮失败；
        #   · 没填 → 交给管道选默认模型，但同样没有候选兜底。
        # 日志里那句 "All chat models failed: APIConnectionError" 就是这么来的
        # （2026-12-04 实测：15:31~20:32 每轮一条，还被当成"她说过的话"发出去并写进历史）。
        # 官方 runner 本来就支持 `[主模型, *候选]` 依次重试（tool_loop_agent_runner
        # `_iter_llm_responses_with_fallback`），我们要做的只是把候选名单递进去。
        agent_conf = astr_conf.get("agent") or {}
        runner_conf = agent_conf.get("config") or {}
        model_conf = runner_conf.get("model") or {}
        fallback_ids = [
            str(x).strip()
            for x in (model_conf.get("fallback_provider_ids") or [])
            if isinstance(x, str) and str(x).strip()
        ]

        # ★ H7（2026-12-06）：构建配置改用官方 `MainAgentBuildConfig.from_config()`。
        #
        # 旧做法从 `provider_settings` 手拼 kwargs，但 4.x 的压缩/超时/步数设置在
        # `agent.config.misc` 与 `agent.config.compression`——provider_settings 里
        # 根本没有那些键，于是 WebUI 配置（max_turns=100 / trim_turns=50 /
        # llm_compress / 超时180）全部静默失效，每轮把整份历史原样发
        # （12-04 实测 107 条 / 299,210 字符）；H6 候选链生效后，本地模型一挂
        # 这几十万字符就直接打付费 deepseek。
        # from_config 从官方位置读，与官方 runner 同一入口。
        config = MainAgentBuildConfig.from_config(astr_conf)
        # 只覆盖插件明确要求的几项（其余一律跟官方解析走）：
        config.streaming_response = False        # 主动轮必须非流式
        config.enable_message_delivery = True    # 4.30 起 send 工具默认不注入，主动轮必须显式开
        config.llm_safety_mode = False           # 插件有意关闭（保持引入前行为）
        # 保持现状：旧代码此项默认 "local"，from_config 默认 "none"；
        # provider_settings 没有该键时仍回落 "local"，不悄悄改行为。
        config.computer_use_runtime = provider_settings.get("computer_use_runtime", "local")
        # 候选名单沿用 H6 的空串过滤（from_config 不过滤）
        config.fallback_provider_ids = fallback_ids

        # 固定模型（插件自己的配置项）：填了优先用它，但**它不可用时要回落到默认模型**，
        # 而不是拿着 None 一路走下去 / 或者在候选链里重复它。
        fixed_id = str(self._g("fixed_provider", "") or "").strip()
        provider = self.context.get_provider_by_id(fixed_id) if fixed_id else None
        if provider is not None and not _is_chat_provider(provider):
            # 选到了非对话模型（embedding / tts / rerank 之类），传过去只会报错
            logger.warning(
                f"[{PLUGIN_NAME}] 固定模型 {fixed_id} 不是对话模型，改用默认模型: {umo}"
            )
            provider = None
        if fixed_id and provider is None:
            logger.warning(
                f"[{PLUGIN_NAME}] 固定模型 {fixed_id} 不可用（被删/没加载），"
                f"改用默认模型 + 候选: {umo}"
            )
        if fallback_ids:
            logger.info(
                f"[{PLUGIN_NAME}] 本轮模型：{fixed_id or '默认'} | 候选 {fallback_ids}: {umo}"
            )

        # ★ 接上「原对话」——这是整件事的关键，也是最容易搞错的一步。
        #
        # 【2026-10-16 修正】原来这里只挂 `req.conversation`、**故意不设 `req.contexts`**，
        # 指望管道自己用 `conversation.history` 填。**那个指望是错的**：
        #   `astr_main_agent.py` 里 `req.contexts = json.loads(conversation.history)`
        #   只有两处（:1499 / :1693），都在 `collect_initial_request()` 内部；
        #   而 `build_main_agent` 只在
        #       collected_request = req is None or (有 Reply 组件 and ...)
        #   为真时才调 `collect_initial_request`。
        #   我们的主动轮事件是纯 Plain、而且我们自己传了 req
        #   → `collected_request = False` → 那段赋值**一次都不会执行**
        #   → `req.contexts` 永远是空的。
        #   实测症状：她说「系统推给我就一句死问句，没有前文」，也不记得约好的「10 点 / 11:30」。
        # 所以现在**自己把历史装进 `req.contexts`**（与官方 `:1693` 完全一样的做法）。
        # `conversation` 仍然挂着：记忆插件、工具、档案都靠它认会话。
        req = ProviderRequest()
        req.prompt = prompt
        try:
            conv = await self._current_conversation(umo)
            if conv is not None:
                req.conversation = conv
            else:
                logger.warning(f"[{PLUGIN_NAME}] 取不到会话对象，本轮没有对话历史: {umo}")
        except Exception as e:
            logger.error(f"[{PLUGIN_NAME}] 挂载会话失败（本轮无历史）: {e}", exc_info=True)

        if history:
            req.contexts = list(history)
        logger.info(
            f"[{PLUGIN_NAME}] 本轮带上会话历史 {len(req.contexts)} 条"
            f"（{sum(len(json.dumps(m, ensure_ascii=False)) for m in req.contexts)} 字符）| {umo}"
        )

        # 【M125】快照/历史准备完、即将进模型前，再确认一次你还没发新消息
        if not force and now_ts is not None and self._user_spoke_since(qq, round_ts):
            logger.info(
                f"[{PLUGIN_NAME}] {umo} 跳过：进模型前你又发消息了，放弃这轮（M125）"
            )
            return None
        try:
            result = await build_main_agent(
                event=cron_event,
                plugin_context=self.context,
                config=config,
                provider=provider,
                req=req,
            )
        except Exception as e:
            if _is_conversation_conflict(e):
                # 【M125】build_main_agent 里的 create_event_writer 发现会话已被你的消息推进
                logger.info(
                    f"[{PLUGIN_NAME}] {umo} 心跳构建时会话被你的消息推进，放弃本轮（M125）: {e}"
                )
                return None
            raise
        if not result or not result.agent_runner:
            logger.warning(f"[{PLUGIN_NAME}] build_main_agent 无结果: {umo}")
            return None

        if await call_event_hook(cron_event, EventType.OnLLMRequestEvent, result.provider_request):
            if getattr(result, "reset_coro", None):
                result.reset_coro.close()
            logger.info(f"[{PLUGIN_NAME}] 请求被其它插件拦截，本次跳过")
            return None

        if getattr(result, "reset_coro", None):
            await result.reset_coro

        runner = result.agent_runner
        try:
            async for _ in runner.step_until_done(30):
                pass
        except Exception as e:
            if _is_conversation_conflict(e):
                logger.info(
                    f"[{PLUGIN_NAME}] {umo} 心跳执行时会话被你的消息推进，放弃本轮（M125）: {e}"
                )
                return None
            raise

        # 【M125】模型思考期间你又说话了 → 这句主动消息已过时，不发也不写历史
        if not force and now_ts is not None and self._user_spoke_since(qq, round_ts):
            logger.info(
                f"[{PLUGIN_NAME}] {umo} 跳过：模型思考期间你又发消息了，放弃发送（M125）"
            )
            return None

        resp = runner.get_final_llm_resp()

        # ★ 全模型都失败时，runner 会吐一条 `role="err"` 的响应，正文是
        #   "All chat models failed: XXXError: ..."（tool_loop_agent_runner.py:894-900）。
        # 以前这里只取 `completion_text`，于是这句**报错**被她"说"了出去，
        # 还写进了会话历史（2026-12-04 实测：每轮一条，历史被污染）。
        # 失败就是失败：不发消息、不写历史、不记状态，下轮再试。
        if resp is not None and str(getattr(resp, "role", "") or "").lower() == "err":
            err_text = (getattr(resp, "completion_text", "") or "").strip()
            logger.warning(
                f"[{PLUGIN_NAME}] ⚠️ 本轮模型全部失败，跳过（不发消息、不写历史）: "
                f"{err_text[:200]} | {umo}"
            )
            return None

        text = (getattr(resp, "completion_text", "") or "").strip() if resp else ""

        # 剃掉历史占位标记：万一模型把它当成话的一部分复述出来
        text = _strip_mark(text, self._history_mark())

        # 她已经用工具自己把消息发出去了
        if getattr(cron_event, "_has_send_oper", False):
            return (text or "(已由工具发送)", True)

        # 沉默 / 空回复：什么都不写（这正是「沉默不计入」）
        if not text or _is_silence(text):
            return ("", sent_flag["sent"])

        # ★ 核对"到底发出去没有"（2026-10-16 加）。
        #
        # 为什么要这一层：`CronMessageEvent.send()` 是这么写的 ——
        #     if not await self.context_obj.send_message(self.session, message):
        #         return                      # ← 没发出去就这么静默返回，**不抛异常**
        # 而 `Context.send_message()` 找不到平台时只打一条 warning 后 `return False`
        #   （context.py:710-713）。
        # 两边都不抛异常 → 我们这边 `await` 正常返回 → 当成"发送成功" → 照样写会话历史
        # → 日志还打「💬 她说」。**假记录会污染下一轮的上下文**，而且你不知道消息没到。
        #
        # 做法：**照旧走 `cron_event.send`**（保住平台发送该有的副作用），
        # 只在这一次调用期间把 `context.send_message` 包一层，把真实 bool 记下来核对。
        # 拿不到返回值（老版本框架 / 别的发送实现）时按老行为放过
        # —— 宁可漏报，也不要把正常发送误判成失败。
        _real = {"val": None}
        _orig_ctx_send = getattr(self.context, "send_message", None)

        async def _spy_ctx_send(session, message, *a, **kw):
            r = await _orig_ctx_send(session, message, *a, **kw)
            _real["val"] = r
            return r

        if callable(_orig_ctx_send):
            try:
                self.context.send_message = _spy_ctx_send
            except Exception:
                _orig_ctx_send = None

        try:
            await cron_event.send(self._chain(text))
        except Exception as e:
            self._mark_send_fail(umo, e)
            logger.error(f"[{PLUGIN_NAME}] 发送失败: {e}", exc_info=True)
            return None
        finally:
            if _orig_ctx_send is not None:
                try:
                    self.context.send_message = _orig_ctx_send
                except Exception:
                    pass

        sent_flag["sent"] = True
        if _real["val"] is False:
            sent_flag["sent"] = False
            self._mark_send_fail(umo, "send_message returned False")
            logger.warning(
                f"[{PLUGIN_NAME}] ⚠️ 消息没发出去（send_message 返回 False："
                f"找不到平台 / 平台不在线），**不写会话历史**：{umo}"
            )
            return ("", False)
        self._mark_send_ok(umo)
        # 标记"已经发过了"，免得后面有人再走一遍发送（对照官方 event.send 的行为）
        try:
            cron_event._has_send_oper = True
        except Exception:
            pass

        # 开口了 → 写会话历史。**发送成功之后**才写，照 Conversa 的注释：
        #   "主动回复会在确认发送成功后调用此方法，避免发送失败时提前污染历史。"
        # 历史里写的是 history_mark（短占位），不是发给模型的那整段 prompt。
        await self._remember_turn(umo, text=text)
        return (text, sent_flag["sent"])

    def _chain(self, text: str) -> MessageChain:
        return MessageChain([Plain(text)])

    async def _ask_legacy(self, prompt: str, umo: str):
        """老版本框架的降级路径：直接问 provider，不走 agent。"""
        if not HAS_MESSAGE_SESSION:
            logger.warning(f"[{PLUGIN_NAME}] 框架无 MessageSession，降级路径不可用")
            return None
        try:
            fixed_id = str(self._g("fixed_provider", "") or "").strip()
            provider = self.context.get_provider_by_id(fixed_id) if fixed_id else None
            if not provider:
                provider = self.context.get_using_provider(umo=umo)
            if not provider:
                logger.warning(f"[{PLUGIN_NAME}] 找不到 provider")
                return None
            resp = await provider.text_chat(prompt=prompt, contexts=[], system_prompt="")
            text = (getattr(resp, "completion_text", "") or "").strip()
            if not text or _is_silence(text):
                return ""
            # 同样要核对返回值：`send_message` 返回 False 就是**没发出去**
            # （找不到平台 / 平台不在线），不能当成说过了。
            if not await self.context.send_message(MessageSession.from_str(umo), self._chain(text)):
                logger.warning(f"[{PLUGIN_NAME}] ⚠️ 消息没发出去（send_message 返回 False）: {umo}")
                return ""
            return text
        except Exception as e:
            logger.error(f"[{PLUGIN_NAME}] 降级调用失败: {e}", exc_info=True)
            return None

    async def _current_conversation(self, umo: str):
        """取这个会话**当前那一个对话对象**（拿不到就新建一个）。

        照抄官方 `astr_main_agent._get_session_conv` 的做法
        （astr_main_agent.py:272-286），几个方法都是 **async**：
            get_curr_conversation_id(umo) / new_conversation(umo, platform_id)
            / get_conversation(umo, cid)

        之前这里写成了同步调用 `get_conversation(cid, umo)` —— 参数顺序也是反的，
        而且用的是自造的 cid（`{插件名}:{umo}`），等于在一个**不存在的对话**上读写。
        所以那个版本既没接上真实历史，落的历史也没人看得见。
        """
        mgr = getattr(self.context, "conversation_manager", None)
        if mgr is None:
            return None
        cid = await mgr.get_curr_conversation_id(umo)
        if not cid:
            cid = await mgr.new_conversation(umo, self._platform_of(umo))
        conv = await mgr.get_conversation(umo, cid)
        if conv is None:
            cid = await mgr.new_conversation(umo, self._platform_of(umo))
            conv = await mgr.get_conversation(umo, cid)
        return conv

    @staticmethod
    def _platform_of(umo: str) -> str:
        """umo 形如 cat_bot:FriendMessage:123456789 → 平台名 cat_bot。"""
        parts = str(umo).split(":")
        return parts[0] if parts and parts[0] else "unknown"

    async def _hist_len(self, umo: str) -> int:
        """当前会话历史的条数（读不到返回 -1）。用来判断管道有没有替我们写过。"""
        try:
            conv = await self._current_conversation(umo)
            raw = getattr(conv, "history", "") or "[]"
            return len(json.loads(raw)) if isinstance(raw, str) else len(raw or [])
        except Exception:
            return -1

    async def _history_brief(self, umo: str) -> str:
        """给 `/心跳 status` 用：这一轮实际会装给模型的历史有多少条、多少字符。

        这是 2026-10-16 修「心跳不带历史」时加的**可核对**输出 ——
        以前 `status` 只报「会话历史 N 条」（那是会话里存的），
        和她**实际拿到手**的不是一回事，所以查了半天。
        """
        msgs = await self._history_contexts(umo)
        if not msgs:
            return "0 条（★ 她本轮看不到任何对话历史）"
        chars = sum(len(json.dumps(m, ensure_ascii=False)) for m in msgs)
        return f"{len(msgs)} 条 / {chars} 字符（整份会话历史，原样发给她）"

    def _history_mark(self) -> str:
        """写进会话历史的占位标记（不是发给模型的提示词）。

        照 Conversa：历史里只留一句短标记，用户翻记录时一眼能认出"这句是她主动说的"，
        而历史不会被整段提示词撑大。见 DESIGN §3。
        """
        return str(self._g("history_mark", "[心跳主动]") or "[心跳主动]").strip()

    async def _remember_turn(self, umo: str, text: str):
        """把「她主动说的这句」追加进**当前对话**的历史。

        为什么必须自己写（DESIGN §5 实测）：
          `internal.py:516` 那个保存虽然无条件，但实测「条件全满足
          （is_stopped=False / was_aborted=False / conversation 有 / 回复 49 字）
          却历史 168 → 168 不增」—— 它拿的是 `agent_runner.run_context.messages`，
          在「外部自己 step_until_done」这种调用方式下那份消息列表不含本轮问答。
          这是绕过管道自己跑 agent 的固有代价。

        为什么用 `add_message_pair`（照 Conversa `_add_message_pair_to_history`）：
          它是官方"追加一对"的专用 API，配合 segment 类就是框架内部格式；
          而"读出整份 history 再整体写回"既笨重，又容易在插件层放大历史。

        历史里写的是 `history_mark`，**不是**发给模型的那整段 prompt。
        """
        mark = self._history_mark()
        try:
            mgr = self.context.conversation_manager
            conv = await self._current_conversation(umo)
            if conv is None or not getattr(conv, "cid", None):
                logger.info(f"[{PLUGIN_NAME}] 落历史跳过：拿不到会话对象 {umo}")
                return
            cid = conv.cid

            if HAS_MESSAGE_SEGMENT:
                try:
                    user_msg = UserMessageSegment(content=[TextPart(text=mark)])
                    assistant_msg = AssistantMessageSegment(
                        content=[TextPart(text=text)]
                    )
                    await mgr.add_message_pair(
                        cid=cid, user_message=user_msg, assistant_message=assistant_msg
                    )
                    logger.info(f"[{PLUGIN_NAME}] 📝 已写入会话历史 {umo} | cid={cid}")
                    return
                except Exception as e:
                    logger.warning(f"[{PLUGIN_NAME}] add_message_pair(segment) 失败: {e}，转 dict 降级")

            # 降级：dict 格式（老版本框架用）
            await mgr.add_message_pair(
                cid=cid,
                user_message={"role": "user", "content": mark},
                assistant_message={"role": "assistant", "content": text},
            )
            logger.info(f"[{PLUGIN_NAME}] 📝 已写入会话历史(dict) {umo} | cid={cid}")
        except Exception as e:
            logger.error(f"[{PLUGIN_NAME}] 落历史失败: {e!r}", exc_info=True)

    async def _history_contexts(self, umo: str) -> list[dict]:
        """取当前会话的**整份历史**，直接交给 `req.contexts`。

        ★ 为什么必须自己取（2026-10-16 查实）：
          DESIGN §2 原来写的是「把 conversation 挂到 req 上，管道 before_request
          会用 `conversation.history` 填 `req.contexts`」。**这个说法在 v4.28.2 不成立** ——
          全仓库里 `req.contexts = json.loads(conversation.history)` 只有两处
          （`astr_main_agent.py:1499` / `:1693`），**都在 `collect_initial_request()` 里**；
          而 `build_main_agent` 只有在
              collapsed_request = req is None or (事件里有 Reply 组件 and ...)
          为真时才会调它。我们的 CronMessageEvent 是纯 Plain、且我们**自己传了 req**
          → `collected_request = False` → 那段赋值一次都不会执行。
          结果：`req.contexts` 永远是空的，她**看不到任何对话历史**。
          症状就是她说「系统推给我就一句死问句，没有前文」、也不记得「10 点 / 11:30」的约定。
          所以这里把历史自己装上（与官方 `:1693` 同样的做法），别指望管道。

        `conversation.history` 是 JSON **字符串**（框架里到处 `json.loads` 它）；
        读不到就返回空列表（退化成旧行为：没有历史，但也别让整轮崩掉）。
        """
        try:
            conv = await self._current_conversation(umo)
            raw = getattr(conv, "history", None) if conv is not None else None
            if isinstance(raw, str):
                msgs = json.loads(raw) if raw.strip() else []
            elif isinstance(raw, list):
                msgs = raw
            else:
                msgs = []
            if not isinstance(msgs, list):
                msgs = []
            msgs = [m for m in msgs if isinstance(m, dict)]
            return await self._cap_history(msgs, umo)
        except Exception as e:
            logger.warning(f"[{PLUGIN_NAME}] 取会话历史失败（本轮没有历史）: {e!r}")
            return []

    # ★ 2026-12-14 新增：历史太长就「分段汇总」，不是直接砍掉（主人定的做法）
    #
    # 【为什么必须做】实测 2026-12-13 17:44 日志：
    #     本轮带上会话历史 283 条（1052738 字符）
    # 而 agent.config 的 compression（max_turns=100 / trim_turns=50 /
    # overflow_strategy=llm_compress）**在这条路径上根本不生效** ——
    # `_ask_pipeline` 自己传了 `req`，`build_main_agent` 就不会走
    # `collect_initial_request()`，压缩那段一次都不执行。
    # 于是每个心跳轮都把**整份历史**原样发出去。
    #
    # 后果（同一天日志实测）：
    #   · strata 21:31–23:43 反复挂：16 次 Connection error（每次 5 轮重试）
    #     + 2 次 409 "That model ID is not loaded"
    #   · 挂了就回落 deepseek-flash，而 request_max_retries=5
    #     → 整段上下文最多重发 5 次再回落，直接烧钱
    #   · strata max_context_tokens=256000，1M 字符早就超了
    #
    # 【怎么做｜主人 2026-12-14 01:50 定】不要"砍前面只留最近"——那等于把老对话扔了。
    # 改成 map-reduce：
    #   1. 尾巴最近 `hist_tail_keep` 条**原样保留**（她说话要贴着最近的话）
    #   2. 前面的老历史按 `hist_chunk_size` 条（默认 20）切段，每段单独压成一小段摘要
    #   3. 各段摘要再合并成一份总摘要
    #   4. 装回去＝ [system(若有)] + [一段"这是前情摘要"] + 尾巴原文
    #
    # 【为什么不会每轮都重算】分段是从**前面**切的，段边界稳定：
    # 老历史只在末尾变长，所以只有最后一段需要重压，前面的段直接吃缓存。
    # 缓存落盘在 plugin_data 下，重启也不丢。合并那步只在某段摘要变了才重跑。
    # 再加 `hist_recompress_min_new`（默认 10）：最后一段没攒够新消息就沿用旧摘要。
    #
    # 【任何一步失败都退回截断】绝不让整轮崩掉——摘要压不出来就退化成
    # "保留最近 N 条"，最差也就是丢前文，不会比修之前更糟。
    _HIST_CACHE_NAME = "hist_summary_cache.json"

    def _hist_cache_path(self):
        import os
        try:
            base = os.path.dirname(os.path.abspath(__file__))
            d = os.path.join(os.path.dirname(base), "astrbot_plugin_proactive_heartbeat")
            os.makedirs(d, exist_ok=True)
            return os.path.join(d, self._HIST_CACHE_NAME)
        except Exception:
            return None

    def _hist_cache_load(self) -> dict:
        p = self._hist_cache_path()
        if not p:
            return {}
        try:
            import os
            if not os.path.exists(p):
                return {}
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception as e:
            logger.warning(f"[{PLUGIN_NAME}] 历史摘要缓存读取失败（当作空的）: {e!r}")
            return {}

    def _hist_cache_save(self, data: dict) -> None:
        p = self._hist_cache_path()
        if not p:
            return
        try:
            import os, tempfile
            fd, tmp = tempfile.mkstemp(dir=os.path.dirname(p), suffix=".tmp")
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            os.replace(tmp, p)          # 原子替换，写一半崩了也不会留半个文件
        except Exception as e:
            logger.warning(f"[{PLUGIN_NAME}] 历史摘要缓存写入失败: {e!r}")

    @staticmethod
    def _hist_fp(msgs: list[dict]) -> str:
        """一段历史的指纹：条数 + 内容哈希。用来判断这段有没有变。"""
        import hashlib
        h = hashlib.md5()
        h.update(str(len(msgs)).encode())
        for m in msgs:
            c = m.get("content", "")
            if isinstance(c, list):
                c = json.dumps(c, ensure_ascii=False)
            h.update(str(c).encode("utf-8", "ignore"))
        return h.hexdigest()[:16]

    @staticmethod
    def _hist_text(m: dict) -> str:
        c = m.get("content", "")
        if isinstance(c, list):
            out = []
            for part in c:
                if isinstance(part, dict):
                    out.append(str(part.get("text") or part.get("type") or ""))
                else:
                    out.append(str(part))
            c = " ".join(x for x in out if x)
        return str(c or "").strip()

    def _hist_fmt(self, msgs: list[dict], per_msg_chars: int) -> str:
        """把一段历史拼成给模型看的文本；单条太长就截，免得一段本身就爆。"""
        lines = []
        for m in msgs:
            role = "小浪" if m.get("role") == "user" else ("汐澜" if m.get("role") == "assistant" else m.get("role", ""))
            t = self._hist_text(m).replace("\n", " ")
            if per_msg_chars > 0 and len(t) > per_msg_chars:
                t = t[:per_msg_chars] + "…"
            lines.append(f"{role}: {t}")
        return "\n".join(lines)

    async def _hist_llm(self, prompt: str, umo: str) -> str | None:
        """调一次纯文本补全。拿不到模型就返回 None（交给上层退化成截断）。"""
        try:
            provider = None
            try:
                provider = self.context.get_using_provider(umo=umo)
            except Exception:
                provider = None
            if provider is None:
                try:
                    cfg = self.context.get_config(umo=umo) or {}
                    pid = ((cfg.get("agent") or {}).get("config") or {}).get("model", {}).get("provider_id")
                    if pid:
                        provider = self.context.get_provider_by_id(pid)
                except Exception:
                    provider = None
            if provider is None:
                return None
            resp = await provider.text_chat(prompt=prompt)
            return (getattr(resp, "completion_text", "") or "").strip() or None
        except Exception as e:
            logger.warning(f"[{PLUGIN_NAME}] 历史摘要模型调用失败: {e!r}")
            return None

    async def _cap_history(self, msgs: list[dict], umo: str) -> list[dict]:
        if not msgs:
            return msgs

        enabled = bool(self._g("hist_compress_enabled", True))
        tail_keep = int(self._g("hist_tail_keep", 30) or 0)
        chunk_size = int(self._g("hist_chunk_size", 20) or 20)
        total_cap = int(self._g("hist_total_char_cap", 100000) or 0)

        if not enabled:
            return msgs
        # total_cap<=0 = 不限字符 → 没有要守的上限，就别压（保持旧行为）
        if total_cap <= 0:
            return msgs
        cur_chars = sum(len(json.dumps(m, ensure_ascii=False)) for m in msgs)
        # 没超字符上限 → 不用压，原样发
        if cur_chars <= total_cap:
            return msgs
        # 条数本来就不多 → 也不压
        if tail_keep <= 0 or len(msgs) <= tail_keep:
            return msgs

        pinned = 1 if msgs[0].get("role") == "system" else 0
        head = msgs[:pinned]                     # 人设那条永远原样留
        body = msgs[pinned:]

        # ★ 尾巴不能只按"条数"留——2026-12-14 自测发现：
        #   30 条 × 3700 字＝11.1 万字符，光尾巴就超了 10 万的上限，
        #   于是摘要白做、最后又被兜底打回去，等于什么都没干。
        #   改成"条数 + 字符"双上限：从后往前加，加到哪个先到就停。
        #   尾巴预算给总上限的 60%，剩下的留给摘要和余量。
        tail_budget = int(total_cap * 0.6) if total_cap > 0 else 0
        tail, tchars = [], 0
        for m in reversed(body):
            n = len(json.dumps(m, ensure_ascii=False))
            if tail and ((tail_keep and len(tail) >= tail_keep)
                         or (tail_budget and tchars + n > tail_budget)):
                break
            tail.append(m)
            tchars += n
            if tail_keep and len(tail) >= tail_keep:
                break
        tail.reverse()

        if not tail:
            return msgs
        taken = len(body) - len(tail)
        older = body[:taken]
        if not older:
            return msgs

        chunk_size = max(1, chunk_size)
        per_msg_chars = int(self._g("hist_chunk_msg_chars", 1500) or 0)
        seg_target = int(self._g("hist_seg_summary_chars", 200) or 200)
        total_target = int(self._g("hist_total_summary_chars", 900) or 900)
        recompress_min_new = int(self._g("hist_recompress_min_new", 10) or 0)

        cache = self._hist_cache_load()
        key = str(umo)
        st = cache.get(key) if isinstance(cache.get(key), dict) else {}
        segs = st.get("segs") if isinstance(st.get("segs"), list) else []

        # ---- 第一层：把 older 按 chunk_size 切段，逐段压 ----
        chunks = [older[i:i + chunk_size] for i in range(0, len(older), chunk_size)]
        new_segs = []
        changed = False
        for idx, ch in enumerate(chunks):
            fp = self._hist_fp(ch)
            old = segs[idx] if idx < len(segs) and isinstance(segs[idx], dict) else None
            if old and old.get("fp") == fp:
                new_segs.append(old)             # 没变，直接吃缓存
                continue
            # 最后一段：新消息没攒够就沿用旧摘要（省钱）
            if (old and idx == len(chunks) - 1 and recompress_min_new > 0):
                covered = int(old.get("n") or 0)
                if len(ch) - covered < recompress_min_new:
                    new_segs.append(old)
                    continue
            text = await self._hist_llm(
                "下面是两个人聊天的一段记录。请把它压成一小段摘要，"
                f"{seg_target} 字以内，保留：聊了什么事、得出的结论、约定的时间、"
                "他身体的情况（吃了没、难受不难受）、还没做完的事。"
                "只输出摘要本身，不要加标题、不要客套。\n\n" + self._hist_fmt(ch, per_msg_chars),
                umo,
            )
            if text:
                new_segs.append({"fp": fp, "n": len(ch), "text": text.strip()})
                changed = True
            elif old:
                new_segs.append(old)      # 这段压不出来但还有旧摘要，先用旧的
            else:
                new_segs.append(None)     # 没旧的也没新的 → 下面整轮退化

        if not new_segs or any(not s for s in new_segs):
            # 有一段压不出来 → 整轮退化成截断，别拼半份摘要误导她
            return self._hist_fallback(msgs, pinned, tail_keep, total_cap, umo)

        # ---- 第二层：各段摘要合并成一份 ----
        merged_fp = self._hist_fp([{"content": s["text"]} for s in new_segs])
        summary = st.get("total") if isinstance(st.get("total"), str) else ""
        if st.get("total_fp") != merged_fp or not summary:
            txt = await self._hist_llm(
                "下面是同一场聊天的几段摘要，按时间先后排列。"
                f"请把它们合并成一份连贯的前情摘要，{total_target} 字以内，"
                "保留：最近聊了什么、约定的事、他的身体状况、还没做完的事。"
                "用第三人称叙述，不要分点、不要标题。\n\n"
                + "\n\n".join(f"【第{i+1}段】{s['text']}" for i, s in enumerate(new_segs)),
                umo,
            )
            if txt:
                summary = txt.strip()
                st["total"] = summary
                st["total_fp"] = merged_fp
                changed = True
            elif not summary:
                return self._hist_fallback(msgs, pinned, tail_keep, total_cap, umo)

        st["segs"] = new_segs
        st["updated"] = time.strftime("%Y-%m-%d %H:%M:%S")
        cache[key] = st
        self._hist_cache_save(cache)

        # ---- 装回去 ----
        out = list(head)
        out.append({
            "role": "user",
            "content": (
                "【以下是我们之前聊天的前情摘要，不是你现在要回的话】\n" + summary
            ),
        })
        out.append({"role": "assistant", "content": "好，我知道了，我接着。"})
        out.extend(tail)

        # 兜底：摘要本身可能写长了，把尾巴再往回收一点，直到进上限。
        # （尾巴已经按 60% 预算选过，正常不会触发；这里只防摘要超长）
        if total_cap > 0:
            while len(out) > pinned + 1:
                out_chars = sum(len(json.dumps(m, ensure_ascii=False)) for m in out)
                if out_chars <= total_cap:
                    break
                # 从尾巴那头收（倒数第二条起才是原文，摘要那两条不能动）
                cut = None
                for k in range(len(out) - 1, pinned, -1):
                    if out[k].get("role") in ("user", "assistant"):
                        cut = k
                        break
                if cut is None:
                    break
                out.pop(cut)
            else:
                out = list(head)
        out_chars = sum(len(json.dumps(m, ensure_ascii=False)) for m in out)

        logger.info(
            f"[{PLUGIN_NAME}] 历史已分段汇总：{len(msgs)} 条 → {len(out)} 条"
            f"（摘要 {len(summary)} 字 / 覆盖前 {len(older)} 条 / {len(new_segs)} 段，"
            f"尾巴原样 {len(tail)} 条）；{cur_chars} → {out_chars} 字符"
            f"{'（本轮重算了摘要）' if changed else '（全部吃缓存）'} | {umo}"
        )
        return out

    def _hist_fallback(self, msgs, pinned, tail_keep, total_cap, umo) -> list:
        """摘要压不出来时的退路：保留最近 tail_keep 条（外加钉住的 system）。

        ★ 这里也必须按字符收——2026-12-14 自测发现只按条数留 30 条时，
          30×3700 字＝11.2 万字符，照样超上限，等于退化完还是爆。
        """
        head = msgs[:pinned]
        body = msgs[pinned:]
        budget = int(total_cap * 0.8) if total_cap > 0 else 0
        keep, chars = [], 0
        for m in reversed(body):
            n = len(json.dumps(m, ensure_ascii=False))
            if keep and ((tail_keep and len(keep) >= tail_keep)
                         or (budget and chars + n > budget)):
                break
            keep.append(m)
            chars += n
            if tail_keep and len(keep) >= tail_keep:
                break
        keep.reverse()
        out = list(head) + keep
        logger.warning(
            f"[{PLUGIN_NAME}] 历史摘要没做成，这一轮退回截断："
            f"只保留最近 {len(keep)} 条 / {chars} 字符（原 {len(msgs)} 条）| {umo}"
        )
        return out

    async def _last_messages(self, umo: str) -> tuple[str, str]:
        """从会话历史里取最近的 user / assistant 各一句（给占位符用）。

        照 Conversa `_get_last_messages`（1977-2014）：倒着扫，各取第一条。
        `content` 可能是字符串，也可能是 parts 列表，两种都要认。
        """
        last_user = ""
        last_ai = ""
        try:
            conv = await self._current_conversation(umo)
            raw = getattr(conv, "history", None)
            msgs = json.loads(raw) if isinstance(raw, str) else (raw or [])
            if not isinstance(msgs, list):
                return last_user, last_ai
            for msg in reversed(msgs):
                if not isinstance(msg, dict):
                    continue
                role = msg.get("role", "")
                content = msg.get("content", "")
                if isinstance(content, list):
                    content = " ".join(
                        p.get("text", "")
                        for p in content
                        if isinstance(p, dict) and p.get("type") == "text"
                    )
                content = " ".join(str(content).split())
                if role == "user" and not last_user:
                    last_user = content
                elif role == "assistant" and not last_ai:
                    last_ai = content
                if last_user and last_ai:
                    break
        except Exception as e:
            logger.debug(f"[{PLUGIN_NAME}] 取最近消息失败: {e!r}")
        return last_user, last_ai

    # ------------------------------------------------------------------ 状态持久化

    def _entry(self, umo: str) -> dict:
        """取某个会话的状态条目（不存在就返回空 dict，不写盘）。"""
        st = self._load_state()
        ent = st.get(umo)
        return ent if isinstance(ent, dict) else {}

    # ------------------------------------------------------------------ 离线保护

    def _send_guard_enabled(self) -> bool:
        return bool(self._g("send_guard_enabled", True))

    def _send_guard_threshold(self) -> int:
        try:
            return max(1, int(self._g("send_guard_threshold", 3) or 3))
        except Exception:
            return 3

    def _blocked(self, umo: str) -> bool:
        if not self._send_guard_enabled():
            return False
        return self._platform_of(umo) in self._blocked_platforms

    def _mark_send_ok(self, umo: str):
        """发送成功 → 清零并解除该平台的封禁（通道恢复）。"""
        if not self._send_guard_enabled():
            return
        key = self._platform_of(umo)
        if key in self._blocked_platforms or self._send_fail_counts.get(key, 0) > 0:
            logger.info(f"[{PLUGIN_NAME}] 消息通道已恢复，解除离线保护: {key}")
        self._send_fail_counts[key] = 0
        self._blocked_platforms.discard(key)

    def _mark_send_fail(self, umo: str, error=None):
        """发送失败 → 计数；连续达阈值就封禁该平台，省下后续 API 调用。"""
        if not self._send_guard_enabled():
            return
        key = self._platform_of(umo)
        n = self._send_fail_counts.get(key, 0) + 1
        self._send_fail_counts[key] = n
        th = self._send_guard_threshold()
        logger.warning(
            f"[{PLUGIN_NAME}] 主动消息发送失败，离线保护计数 {n}/{th}: {key} ({umo})"
            + (f" ({error})" if error else "")
        )
        if n >= th and key not in self._blocked_platforms:
            self._blocked_platforms.add(key)
            logger.warning(
                f"[{PLUGIN_NAME}] 平台 {key} 连续发送失败 {th} 次，"
                f"已进入离线保护：该平台的主动消息暂停（省 API）。"
                f"通道恢复（下一次发送成功）会自动解除。"
            )

    # ------------------------------------------------------------------ 不用回就别一直找

    def _seen_user_ok(self, umo: str) -> bool:
        """上一轮开口之后，你有没有说过话。

        没说过 → `no_reply_count` +1；说过了 → 清零。
        判据用"上次开口时间"和"你最后一次说话时间"比，不依赖额外状态。
        """
        ent = self._entry(umo)
        spoke = float(ent.get("last_spoke_ts") or 0)
        if not spoke:
            return True                      # 还没开过口，不算"没回"
        last_user = self._last_user_ts(self._qq_of(umo))
        return bool(last_user and last_user > spoke)

    def _no_reply_note_enabled(self) -> bool:
        """甲：把"你已经连着 N 次没被接住"写进提示词。**只加压力，不拦。**"""
        return bool(self._g("no_reply_note_enabled", True))

    def _no_reply_decay_enabled(self) -> bool:
        """乙：插件自己降触发概率。**真的会少调模型，省钱。**"""
        return bool(self._g("no_reply_decay_enabled", True))

    def _no_reply_decay(self) -> float:
        """乙的参数：**未回复之后，下一次的回复概率**（累计相乘）。

        例如 0.8：连着 1 次没回 → 这次只有 80% 会问；
                  连着 2 次没回 → 80% × 80% = 64%；
                  连着 3 次 → 51.2% …（照 Conversa `main.py:1261` 的指数递减）
        设 1.0 = 不降概率。
        """
        try:
            v = float(self._g("no_reply_decay", 0.8))
        except Exception:
            v = 0.8
        return min(1.0, max(0.0, v))

    def _no_reply_trigger_factor(self, umo: str) -> float:
        """乙：这一轮应该被触发的概率（1.0 = 不降）。count=0 时恒为 1.0。"""
        if not self._no_reply_decay_enabled():
            return 1.0
        n = int(self._entry(umo).get("no_reply_count") or 0)
        if n <= 0:
            return 1.0
        return self._no_reply_decay() ** n

    def _no_reply_note_factor(self, umo: str) -> float:
        """甲：是否要在提示词里提醒她（1.0 = 不提醒）。

        注意这**不是**概率 —— 甲的语义只是"要不要说这句话"。
        真正的降概率在乙（`_no_reply_trigger_factor`）。
        保留 0/1 语义是为了让调用点和测试都简单：>= 1.0 就不提醒。
        """
        if not self._no_reply_note_enabled():
            return 1.0
        if int(self._entry(umo).get("no_reply_count") or 0) <= 0:
            return 1.0
        return 0.0

    def _should_skip_for_probability(self, umo: str, force: bool = False) -> bool:
        """乙的落地：掷骰子决定这一轮要不要**整个跳过**（连模型都不调）。

        手动触发（force）不掷骰子 —— 你敲了命令就一定要跑。
        """
        if force or not self._no_reply_decay_enabled():
            return False
        factor = self._no_reply_trigger_factor(umo)
        if factor >= 1.0:
            return False
        roll = self._rng()
        skip = roll >= factor
        logger.info(
            f"[{PLUGIN_NAME}] {umo} 触发概率 {factor:.0%}"
            f"（连续没回 {self._entry(umo).get('no_reply_count')} 次，"
            f"decay={self._no_reply_decay()}）→ 掷出 {roll:.2f} → "
            + ("跳过本轮（省一次模型调用）" if skip else "仍触发")
        )
        return skip

    def _rng(self) -> float:
        """掷骰子。抽成方法是为了测试能替换它做确定性验证。"""
        return random.random()

    def _mark_fired(self, umo: str, tag: str, now_ts: float, *, spoke: bool,
                    mark_tag: bool = True):
        """记录一轮心跳已跑过（照 Conversa 的 mark_fired 思路）。

        `fired_tags` 用来防重放；只保留最近 `fired_tag_keep` 条，防文件无限增长。

        `mark_tag=False`：只更新 last_beat_ts，不记"这一轮已跑过"。
        用于【乙】降概率跳过的那一轮 —— 那是"这轮没触发"，不是"这轮跑过了"，
        记了 tag 反而会把同一分钟内的后续重试一起挡掉。
        """
        try:
            st = self._load_state()
            ent = st.get(umo)
            if not isinstance(ent, dict):
                ent = {}
            ent["last_beat_ts"] = now_ts
            if spoke:
                ent["last_spoke_ts"] = now_ts
            # 连续没得到回应计数：只在"上一轮开口之后你仍没说话"时累加
            if spoke:
                ent["no_reply_count"] = 0 if self._seen_user_ok(umo) else (
                    int(ent.get("no_reply_count") or 0) + 1
                )
            tags = ent.get("fired_tags")
            if not isinstance(tags, dict):
                tags = {}
            if mark_tag:
                tags[tag] = now_ts
                keep = int(self._g("fired_tag_keep", 20) or 20)
                if keep > 0 and len(tags) > keep:
                    for k in sorted(tags, key=lambda x: tags[x])[:-keep]:
                        tags.pop(k, None)
            ent["fired_tags"] = tags
            st[umo] = ent
            self._save_state(st)
        except Exception as e:
            logger.debug(f"[{PLUGIN_NAME}] 记录心跳状态失败: {e!r}")

    def _load_state(self) -> dict:
        if not self._state_path or not os.path.exists(self._state_path):
            return {}
        try:
            with open(self._state_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_state(self, data: dict):
        if not self._state_path:
            return
        try:
            tmp = self._state_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self._state_path)
        except Exception as e:
            logger.debug(f"[{PLUGIN_NAME}] 保存状态失败: {e}")

    # ------------------------------------------------------------------ 命令

    @filter.command("心跳")
    async def cmd_heartbeat(self, event: AstrMessageEvent):
        """手动触发心跳。dry 会把「要递给她的一切」直接发回给你看。"""
        args = (event.message_str or "").strip().split()
        sub = args[1] if len(args) > 1 else "now"

        # ★ 打主动轮标记。**必须在最前面**，而且要在 `_beat()` 之前：
        #   `/心跳 now` 会在这个函数里跑完一轮 LLM，别人的 `on_llm_response`
        #   钩子是在 `_beat()` 内部触发的 —— 标记晚了就赶不上。
        # 见文件顶部 `PROACTIVE_MARK` 的说明（这是给别的插件用的对外契约）。
        mark_proactive(event)

        if sub == "now":
            # 手动触发必须绕过闸门（否则你敲命令的那一刻就是"刚说过话"）
            await self._beat(force=True)
            yield event.plain_result("已触发一次心跳（强制，已绕过闸门），结果看日志。")

        elif sub == "dry":
            # 诊断命令**不能**被正常流程的闸门（免打扰 / 刚说过话 / 间隔）拦住，
            # 否则你一发命令就已经「刚说过话」，永远看不到东西。
            targets = self._targets()
            if not targets:
                yield event.plain_result("没有目标会话（target_sessions 为空，且自动发现没找到）。")
                return
            umo = targets[0]
            qq = self._qq_of(umo)
            ctx = await self._gather(umo=umo, qq=qq, now_ts=time.time())

            last = self._last_user_ts(qq)
            head = (
                f"目标会话: {umo}\n"
                f"你上次说话: {_hhmm(last) if last else '查不到'}"
                f"{'（' + _human_gap(time.time() - last) + '前）' if last else ''}\n"
                f"上下文长度: {len(ctx)} 字符\n"
                f"（下面就是原样递给她的一切）\n"
                f"{'-' * 24}"
            )
            logger.info(f"[{PLUGIN_NAME}] [dry] {umo} 上下文如下：\n{ctx}")

            blob = head + "\n" + ctx
            # 分块发，别被平台单条长度上限截断
            step = 1300
            for i in range(0, len(blob), step):
                piece = blob[i:i + step]
                if i + step < len(blob):
                    piece += "\n…（还有，往下看）"
                yield event.plain_result(piece)

            # 再把「最终递给模型的话」也发出来 —— 决定她开口还是沉默的是这段，
            # 只给上下文等于只给了一半证据。
            prompt = self._build_prompt(ctx, umo=umo, now_ts=time.time())
            if len(prompt) > 2500:
                prompt = prompt[:2500] + "\n…（截断）"
            for i in range(0, len(prompt), step):
                piece = prompt[i:i + step]
                if i + step < len(prompt):
                    piece += "\n…（还有，往下看）"
                yield event.plain_result(piece)

        elif sub == "status":
            targets = self._targets()
            umo0 = targets[0] if targets else ""
            qq = self._qq_of(umo0) if umo0 else ""
            last = self._last_user_ts(qq)
            ent = self._entry(umo0) if umo0 else {}
            status_text, why = self._read_status_verbose()
            hist = await self._hist_len(umo0) if umo0 else -1
            hist_brief = await self._history_brief(umo0) if umo0 else "读不到"
            lines = [
                f"启用: {bool(self._g('enable', True))}",
                f"间隔: {self._interval_min()} 分钟（固定）",
                f"沉默标记: {self._silence_mark()}",
                f"历史占位: {self._history_mark()}",
                f"免打扰: {self._g('quiet_hours', '')!r}",
                f"目标会话({len(targets)}): " + (", ".join(targets) or "（空）"),
                f"你上次说话: {_hhmm(last) if last else '查不到'}",
                f"上次心跳: "
                + (_hhmm(ent.get('last_beat_ts')) if ent.get('last_beat_ts') else '无'),
                f"上次开口: "
                + (_hhmm(ent.get('last_spoke_ts')) if ent.get('last_spoke_ts') else '无'),
                f"会话历史: {hist} 条" if hist >= 0 else "会话历史: 读不到",
                "本轮会带上给模型的历史: " + hist_brief,
                f"状态: {status_text if status_text else '读不到 — ' + why}",
                "个人端阅读状态: "
                + (
                    f"开（nudge_min={self._g('read_state_nudge_min', 0)}）"
                    if self._read_state_enabled()
                    else "关（read_state_enabled=false）"
                ),
            ]
            yield event.plain_result("\n".join(lines))
        else:
            yield event.plain_result("用法：/心跳 now | dry | status")
