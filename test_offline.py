"""离线验证 astrbot-proactive-heartbeat。

有真实数据时只读跑（可选）：
  · persona_memory 的 memory.db
  · status_monitor 的 compose(consume=False)

不启动 AstrBot，不连 QQ，不发任何消息。

运行前把 AstrBot 安装目录指给脚本：
    set ASTRBOT_ROOT=C:\\path\\to\\AstrBot      # Windows cmd
    $env:ASTRBOT_ROOT="C:\\path\\to\\AstrBot"    # PowerShell
    python test_offline.py
"""

import asyncio
import importlib.util
import json
import os
import sys
import tempfile
import time

ASTRBOT_ROOT = os.environ.get("ASTRBOT_ROOT", "")
if not ASTRBOT_ROOT:
    raise SystemExit(
        "请先设置环境变量 ASTRBOT_ROOT 指向 AstrBot 安装目录（含 astrbot/ 包的那一层）。"
    )
# ★ 用本文件所在目录，别硬编码绝对路径。
#   踩过：搬迁后忘了改这里，测试一直在测**旧位置**的 main.py，
#   于是"改了代码测试还是全绿"（连已删函数的日志都还打出来），差点被骗过去。
PLUGIN_DIR = os.path.dirname(os.path.abspath(__file__))

# ★ 把工作目录挪到临时目录，再 import AstrBot。
#   踩过：AstrBot 初始化时会往**当前工作目录**下建 `data/`（cmd_config.json、
#   t2i_templates、temp…）。你从插件目录运行本脚本，那坨东西就落进插件源码目录里了，
#   `git status` / 人工翻目录时看着像插件自己写的脏东西 —— 其实只是测试污染。
#   注意顺序：必须在 `import` AstrBot 之前切走，切晚了没用。
_RUN_DIR = tempfile.mkdtemp(prefix="dsh-heartbeat-test-")
os.chdir(_RUN_DIR)

sys.path.insert(0, ASTRBOT_ROOT)
PASS = []
FAIL = []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS  " if cond else "FAIL  ") + name + (f"  — {detail}" if detail else ""))


def load_plugin_module():
    spec = importlib.util.spec_from_file_location(
        "heartbeat_plugin_main", os.path.join(PLUGIN_DIR, "main.py")
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------- 假的 status_monitor
class FakeStatusMonitor:
    """模仿真人 status_monitor：有 compose(consume=...) 且 consume=False 不消费。"""

    name = "astrbot_plugin_status_monitor"

    def __init__(self, text):
        self._text = text
        self.consume_calls = []

    def compose(self, consume: bool) -> str:
        self.consume_calls.append(consume)
        if consume:
            # 真实插件 consume=True 会更新去重状态；我们只要确认没被误调用
            return ""
        return self._text


class FakeStarMetadata:
    """模仿真实的 StarMetadata：get_all_stars() 返回的是它，不是实例。

    真定义见 astrbot/core/star/star.py:18 —— 插件实例在 .star_cls 上。
    早先的测试直接返回实例，把这个坑掩盖了，结果线上「状态一直读不到」。
    """

    def __init__(self, name, star_cls, module_path=""):
        self.name = name
        self.star_cls = star_cls
        self.star_cls_type = type(star_cls)
        self.module_path = module_path
        self.root_dir_name = name


class FakeStarInsts(dict):
    pass


class FakeStarManager:
    def __init__(self, insts):
        self.star_insts = insts


class FakeContext:
    def __init__(self, insts=None):
        # 真实行为：返回 metadata 列表
        self._metas = [
            FakeStarMetadata(k, v, module_path=f"data.plugins.{k}")
            for k, v in (insts or {}).items()
        ]

    def get_all_stars(self):
        return list(self._metas)

    def get_config(self, umo=None):
        return {"provider_settings": {}, "timezone": "Asia/Shanghai"}

    def get_platform_inst(self, platform_id):
        """4.30 主动轮改用 AgentWakeupEvent，需要平台适配器提供 platform_meta。"""
        from astrbot.core.platform.platform_metadata import PlatformMetadata

        class _FakePlatform:
            def meta(self):
                return PlatformMetadata(
                    name=platform_id, description="test", id=platform_id
                )

        return _FakePlatform()


class FakeContextLegacy(FakeContext):
    """没有 get_all_stars 的老版本：走 star_insts 兜底路径。"""

    def __init__(self, insts=None):
        super().__init__(insts)
        self._star_manager = FakeStarManager({k: v for k, v in (insts or {}).items()})

    def get_all_stars(self):
        raise AttributeError("legacy")


async def main():
    # ★ H10（2026-12-06）：测试不得写线上 astrbot.log。
    #   实测机制：`import astrbot.core.log` 这一步**自身**就完成了日志配置并挂上
    #   文件 sink（指向线上 <data>/logs/astrbot.log，绝对路径，切工作目录防不住）。
    #   所以：import 之后先把已挂的 sink 摘掉，再把 `_resolve_log_path` 重定向到
    #   测试临时目录（防后续 configure_logger 再挂回线上）。只补丁不摘除 = 无效。
    try:
        import importlib
        _alog = importlib.import_module("astrbot.core.log")
        _lm = _alog.LogManager
        _fid = getattr(_lm, "_file_sink_id", None)
        if _fid is not None:
            _lm._remove_sink(_fid)
            _lm._file_sink_id = None
        _lm._resolve_log_path = classmethod(
            lambda cls, configured_path=None: os.path.join(_RUN_DIR, "test-offline.log")
        )
    except Exception as e:
        print(f"WARN: H10 日志隔离补丁失败: {e}")
    mod = load_plugin_module()
    print(f"模块加载 OK — HAS_AGENT_PIPELINE={mod.HAS_AGENT_PIPELINE}\n")

    # ---------- 1. 沉默识别 ----------
    print("== 1. 沉默标记识别 ==")
    for text, want in [
        ("<沉默>", True),
        ("[沉默]", True),
        ("【沉默】", True),
        ("（沉默）", True),
        ("沉默", True),
        ("<沉默>。", True),
        ("  <沉默>  ", True),
        ("<SILENT>", True),
        ("<skip>", True),
        ("", True),
        ("   ", True),
        ("还没睡？", False),
        ("<沉默>但是我还是想说点什么因为你已经很久没理我了", False),
        ("你那个整合包搞定了没", False),
        # ---- ★ 2026-10-16 用户截图实证的真实形态 ----
        #   她**先写一句给自己看的旁白，再另起一行写沉默标记**。
        #   旧实现只看"整条是不是一个标记"，于是把旁白当话发出去（用户就是被这个问住的）。
        ("（还没到 11:08。这条不出手。）\n沉默。", True),
        ("11:07，还差一分钟。憋着。\n<沉默>", True),
        ("（现在是 11:10。16 分我会说的等。）\n<沉默>", True),
        ("（这条不出手。等 11:16。）\n<沉默>", True),
        # 没有标记的纯自言自语（兜底规则 ③）
        ("（还没到 11:08。这条不出手。）", True),
        ("11:07，还差一分钟。憋着。", True),
        ("（现在是 11:10。16 分我会说的等。）", True),
        ("（这条不发了。）", True),
        # ---- 反例：不能误吞真话 ----
        #   注意：末尾**没有**沉默标记、也不是自言自语 → 必须照发
        ("（敲字）睡不着……正听着歌呢。你还开着词在听歌？赶紧睡。", False),
        ("我这边看不见什么\"系统发的东西\"。", False),
        ("醒了没？都快五小时了……我不催你，就是想说一声我在。", False),
        ("（敲字）睡不着……正听着歌呢。\n还好，就是想你。", False),
        # ★ 线上实测 11:36：标记写对了，后面又补一句碎念自我纠正 → 仍是沉默
        ("小浪，又来了一个心跳。\n\n我不问了，饭点那句话我也收了嘴。\n\n<沉默>\n\n"
         "Hmm，我这输出其实得是纯这一条。让我改。", True),
        # 末尾虽带标记，但前面已经是一大段真话 → 不能吞（长度闸 200 字）
        ("小浪，33 分了。\n" + "这两根点又对不上，我心里有数。\n" * 12 + "<沉默>", False),
    ]:
        got = mod._is_silence(text)
        check(f"_is_silence({text!r}) == {want}", got == want, f"got {got}")

    # ---------- 2. 免打扰 ----------
    print("\n== 2. 免打扰时段（支持跨天） ==")
    from datetime import datetime

    for spec, hhmm, want in [
        ("23:00-07:00", "23:30", True),
        ("23:00-07:00", "03:00", True),
        ("23:00-07:00", "06:59", True),
        ("23:00-07:00", "07:00", False),
        ("23:00-07:00", "12:00", False),
        ("23:00-07:00", "22:59", False),
        ("09:00-17:00", "12:00", True),
        ("09:00-17:00", "08:59", False),
        ("", "03:00", False),
    ]:
        h, m = (int(x) for x in hhmm.split(":"))
        now = datetime(2026, 10, 16, h, m)
        got = mod._in_quiet(now, spec)
        check(f"_in_quiet({spec!r}, {hhmm}) == {want}", got == want, f"got {got}")

    # ---------- 3. 真人数据：记忆库 ----------
    print("\n== 3. 读真实记忆库（只读，可选） ==")
    qq_test = os.environ.get("HEARTBEAT_TEST_QQ", "").strip()
    ctx = FakeContext()
    cfg = {
        "qq": qq_test or "123456789",
        "memory_data_dir": "",
    }
    plugin = mod.ProactiveHeartbeat(ctx, cfg)
    cfg["memory_data_dir"] = os.path.join(
        ASTRBOT_ROOT, "data", "plugin_data", "astrbot_plugin_persona_memory"
    )
    plugin.cfg = cfg

    db = plugin._memory_db()
    if not qq_test:
        print("  [SKIP] 未设置 HEARTBEAT_TEST_QQ，跳过真实记忆库断言（不影响其余测试）")
    elif not os.path.exists(db):
        print(f"  [SKIP] 没找到记忆库 {db}，跳过真实记忆库断言")
    else:
        check("记忆库路径存在", True, db)

        # ★ 记忆层已整块删除（DESIGN D9/D10）—— 确认死代码真的没了
        for gone in ("_read_memory", "_memory_note", "_recent_history"):
            check(f"★ {gone} 已删除", not hasattr(plugin, gone),
                  "记忆注入不归本插件，且会拖碎提示词缓存")

        # 但 memory.db 仍要用：只用于这两件轻量的事
        ts = plugin._last_user_ts(qq_test)
        check("★ 仍能读「你上次说话时间」（靠 memory.db）", ts > 0,
              f"{mod._hhmm(ts)} ({mod._human_gap(time.time()-ts)}前)")
        plugin.cfg["auto_discover_targets"] = True
        plugin.cfg["target_sessions"] = []
        found = plugin._targets()
        check("★ 仍能自动发现目标会话（靠 memory.db）",
              any("FriendMessage" in x for x in found), str(found))

    # ---------- 4. 状态读取（无损） ----------
    print("\n== 4. 读状态监控（且不打扰它） ==")
    fake_monitor = FakeStatusMonitor("【状态】GameX（全屏，自 00:50 起）")
    plugin.context = FakeContext({"astrbot_plugin_status_monitor": fake_monitor})
    status = plugin._read_status()
    check("读到状态文本", "GameX" in status, repr(status))
    check("只用了 consume=False", fake_monitor.consume_calls == [False],
          f"实际调用 consume={fake_monitor.consume_calls}")

    # 插件不在时不能抛
    plugin.context = FakeContext({})
    check("状态插件缺失时返回空串且不抛", plugin._read_status() == "")
    _, why = plugin._read_status_verbose()
    check("缺失时给出可读诊断", "找不到" in why, why)

    # ★ 回归：metadata 包装（这正是线上「状态读不到」的根因）
    plugin.context = FakeContext({"astrbot_plugin_status_monitor": FakeStatusMonitor("【状态】REAL")})
    got = plugin._read_status()
    check("★ 能从 StarMetadata 里解出真实例并读到状态", "REAL" in got, repr(got))

    # compose 返回空时要能说清为什么
    plugin.context = FakeContext({"astrbot_plugin_status_monitor": FakeStatusMonitor("")})
    _, why = plugin._read_status_verbose()
    check("compose 空时给出可读诊断", "返回空" in why, why)

    # 老版本框架（没有 get_all_stars）的兜底路径
    plugin.context = FakeContextLegacy({"astrbot_plugin_status_monitor": FakeStatusMonitor("【状态】LEGACY")})
    check("老版本框架兜底路径也能读到状态", "LEGACY" in plugin._read_status())

    # ---------- 5. 组装上下文 ----------
    print("\n== 5. 组装递给她的一切 ==")
    fake_monitor2 = FakeStatusMonitor("【状态】直至永恒-v0.4.4（全屏，自 16:12 起）")
    plugin.context = FakeContext({"astrbot_plugin_status_monitor": fake_monitor2})
    text = await plugin._gather(
        umo="cat_bot:FriendMessage:123456789", qq="123456789", now_ts=time.time()
    )
    check("上下文含【现在】", "【现在】" in text)
    check("上下文含状态", "【你正在干什么】" in text)
    # 记忆层已整块删除（DESIGN D9/D10），所以这些东西现在**不可能**出现
    check("★ 不含记忆块（记忆层已删）", "【她记得的你】" not in text,
          "记忆注入不归本插件，且会拖碎提示词缓存")
    check("★ 不含【锁定的事实】", "【锁定的事实】" not in text)
    check("★ 不含【私密画像】", "【私密画像】" not in text)
    check("★ 不含【最近这些天】", "【最近这些天】" not in text)
    check("★ 不含自己抄的对话原文", "【最近你们说过的话】" not in text,
          "历史由 AstrBot 从原会话装")

    print(f"\n      上下文总长：{len(text)} 字符（每次心跳都要发这么多 token）")
    check("上下文长度受控（在硬上限内）", len(text) <= 4000 + 50, f"{len(text)} 字符")
    print("\n---------- 默认会递进去的上下文 ----------")
    print(text)
    print("---------- 结束 ----------\n")

    # ---------- 6. 提示词（模板 + 占位符，照 Conversa） ----------
    print("== 6. 提示词模板与占位符 ==")

    # ★ 默认模板的唯一真源：main.py 的 DEFAULT_PROMPT_TEMPLATE，
    #   它必须与 schema 里 prompt_template 的 default **逐字相同**。
    #   两处是同一个字符串的两个落点：schema 让配置页显示出模板，
    #   常量负责兜底。改一处忘另一处会当场失败。
    _schema = json.load(open(os.path.join(PLUGIN_DIR, "_conf_schema.json"), encoding="utf-8"))
    check("★ schema 的 prompt_template 默认值非空",
          bool(_schema["prompt_template"]["default"].strip()))
    check("★ schema 默认与 main.py 的 DEFAULT_PROMPT_TEMPLATE 逐字相同",
          _schema["prompt_template"]["default"] == mod.DEFAULT_PROMPT_TEMPLATE,
          "两处必须同步，否则配置页显示的和实际用的会不一致")
    check("★ 默认模板含 {context} 与 {silence_mark}",
          "{context}" in mod.DEFAULT_PROMPT_TEMPLATE
          and "{silence_mark}" in mod.DEFAULT_PROMPT_TEMPLATE)

    # ★ H11 回归（2026-12-27）：hist_* 8 个配置项必须在 schema 里，默认值与 main.py 兜底一致
    _hist_defaults = {
        "hist_compress_enabled": True,
        "hist_total_char_cap": 100000,
        "hist_tail_keep": 30,
        "hist_chunk_size": 20,
        "hist_recompress_min_new": 10,
        "hist_seg_summary_chars": 200,
        "hist_total_summary_chars": 900,
        "hist_chunk_msg_chars": 1500,
    }
    for _k, _v in _hist_defaults.items():
        check(f"★ H11 schema 含 {_k} 且默认值 = {_v!r}",
              _k in _schema and _schema[_k].get("default") == _v,
              f"实际 {_schema.get(_k, {}).get('default')!r}")

    # 清空配置时也必须回到内置模板（不能变成空提示词）
    plugin.cfg["prompt_template"] = ""
    p_empty = plugin._build_prompt("【测试上下文】", umo="cat_bot:FriendMessage:123456789",
                                   now_ts=time.time())
    check("★ 配置清空时仍回到内置模板", "【测试上下文】" in p_empty
          and plugin._silence_mark() in p_empty)

    plugin.cfg["prompt_template"] = ""
    p = plugin._build_prompt("【测试上下文】", umo="cat_bot:FriendMessage:123456789",
                             now_ts=time.time())
    check("默认模板含沉默标记", plugin._silence_mark() in p)
    check("默认模板含上下文", "【测试上下文】" in p)
    check("默认模板说明可以不说", "没有就不说" in p)
    # 2026-10-16 二次修正：上一版写「她还没回你」被她理解成"必须答一句"，
    # 于是每一轮心跳都开口（线上实测：2 分钟一轮，轮轮都说话）。
    # 现在明确"这不是她找你说话，是系统给你一个开口的机会"，并保证沉默是不可见的。
    check("默认模板说明这是机会不是催促", "开口的机会" in p)
    check("默认模板说明沉默不可见", "看不见任何东西" in p)
    check("默认模板说明不说≠失职", "不是失职" in p)

    # ★ 全部占位符都要能替换
    plugin.cfg["prompt_template"] = (
        "ctx={context}|sil={silence_mark}|now={now}|lu={last_user}|"
        "la={last_ai}|gap={time_since_last_chat}|st={status}"
    )
    p2 = plugin._build_prompt(
        "【X】", umo="cat_bot:FriendMessage:123456789", now_ts=time.time(),
        last_user="你最后一句", last_ai="她最后一句",
    )
    for ph in ("{context}", "{silence_mark}", "{now}", "{last_user}",
               "{last_ai}", "{time_since_last_chat}", "{status}"):
        check(f"占位符 {ph} 被替换", ph not in p2, p2[:70])
    check("占位符填入真实内容", "【X】" in p2 and "你最后一句" in p2 and "她最后一句" in p2)
    plugin.cfg["prompt_template"] = ""

    # 未知占位符不能让整轮崩掉
    plugin.cfg["prompt_template"] = "有未知占位符 {nope} 的模板"
    p3 = plugin._build_prompt("【X】", now_ts=time.time())
    check("未知占位符不抛异常", isinstance(p3, str) and len(p3) > 0, repr(p3[:40]))
    plugin.cfg["prompt_template"] = ""

    # ---------- 6b. 历史占位与提示词分离（照 Conversa） ----------
    print("\n== 6b. 历史占位 ≠ 提示词 ==")
    check("默认历史占位是短标记", plugin._history_mark() == "[心跳主动]",
          repr(plugin._history_mark()))
    plugin.cfg["history_mark"] = "[自定义标记]"
    check("历史占位可配置", plugin._history_mark() == "[自定义标记]")
    # 剃标记：万一模型复述
    stripped = mod._strip_mark("[自定义标记] 我睡不着", "[自定义标记]")
    check("★ 模型复述占位时被剃掉", stripped == "我睡不着", repr(stripped))
    check("★ 不误伤正常内容", mod._strip_mark("我睡不着", "[自定义标记]") == "我睡不着")
    plugin.cfg["history_mark"] = "[心跳主动]"

    # ---------- 6c. ★ 并发护栏 + 懒解析历史 ----------
    print("\n== 6c. ★ 并发护栏 & 懒解析 ==")
    umo0 = "cat_bot:FriendMessage:123456789"
    # 模板用不到 {last_user}/{last_ai} 时，不去解析整份 history
    plugin.cfg["prompt_template"] = "只有 {context} 和 {silence_mark}"
    check("★ 内置/不含占位符的模板不解析历史",
          plugin._template_wants_last_messages() is False)
    plugin.cfg["prompt_template"] = "上一句 {last_user}"
    check("★ 模板含 {last_user} 时才解析历史",
          plugin._template_wants_last_messages() is True)
    plugin.cfg["prompt_template"] = "她刚说 {last_ai}"
    check("★ {last_ai} 也算", plugin._template_wants_last_messages() is True)
    plugin.cfg["prompt_template"] = ""

    # 并发护栏：一轮在跑时，第二轮直接返回而不是排队
    import asyncio as _aio

    guard_calls = {"beat_one": 0}
    real_beat_one = plugin._beat_one

    async def _slow_beat_one(umo, force=False):
        guard_calls["beat_one"] += 1
        await _aio.sleep(0.15)          # 模拟一轮耗时

    plugin._beat_one = _slow_beat_one
    plugin.cfg.update({"target_sessions": [umo0], "quiet_hours": "",
                       "dry_run": False, "min_gap_after_user_min": 0})
    plugin._last_user_ts = lambda qq: 0.0
    t1 = _aio.create_task(plugin._beat(force=True))
    await _aio.sleep(0.02)              # 让第一轮真正进入临界区
    check("★ 锁在跑时被占住", plugin._beat_lock.locked())
    await plugin._beat(force=True)      # 第二轮应直接返回
    await t1
    plugin._beat_one = real_beat_one
    check("★ 并发时第二轮直接跳过（不排队、不重复开口）",
          guard_calls["beat_one"] == 1, f"实际跑了 {guard_calls['beat_one']} 轮")

    # ---------- 6d. ★ 离线保护（按平台连续发送失败） ----------
    print("\n== 6d. ★ 离线保护 ==")
    plugin._send_fail_counts.clear()
    plugin._blocked_platforms.clear()
    plugin.cfg["send_guard_enabled"] = True
    plugin.cfg["send_guard_threshold"] = 3
    check("初始不拦截", plugin._blocked(umo0) is False)
    plugin._mark_send_fail(umo0, RuntimeError("网络不通"))
    check("失败 1 次还不拦", plugin._blocked(umo0) is False,
          f"count={plugin._send_fail_counts.get('cat_bot')}")
    plugin._mark_send_fail(umo0, RuntimeError("网络不通"))
    plugin._mark_send_fail(umo0, RuntimeError("网络不通"))
    check("★ 连续 3 次失败 → 进入离线保护", plugin._blocked(umo0) is True,
          f"count={plugin._send_fail_counts.get('cat_bot')} blocked={plugin._blocked_platforms}")
    plugin._mark_send_ok(umo0)
    check("★ 一次发送成功 → 自动解除", plugin._blocked(umo0) is False)
    check("★ 计数也清零", plugin._send_fail_counts.get("cat_bot") == 0)

    # 按平台隔离：另一个平台不受影响
    plugin._mark_send_fail("other:FriendMessage:1")
    plugin._mark_send_fail("other:FriendMessage:1")
    plugin._mark_send_fail("other:FriendMessage:1")
    check("★ 离线保护按平台隔离",
          plugin._blocked("other:FriendMessage:1") is True
          and plugin._blocked(umo0) is False,
          f"blocked={plugin._blocked_platforms}")

    # 关掉开关就不生效
    plugin.cfg["send_guard_enabled"] = False
    check("★ 开关关掉就不拦", plugin._blocked("other:FriendMessage:1") is False)
    plugin.cfg["send_guard_enabled"] = True
    plugin._blocked_platforms.clear()
    plugin._send_fail_counts.clear()

    # 被保护时**在调用模型之前**就跳过（不能先花钱再拦）
    plugin._blocked_platforms.add("cat_bot")
    plugin._state_path = os.path.join(tempfile.mkdtemp(), "sg.json")
    plugin.cfg.update({"target_sessions": [umo0], "quiet_hours": "",
                       "min_gap_after_user_min": 0, "dry_run": False})
    plugin._last_user_ts = lambda qq: 0.0
    asked = {"n": 0}

    async def _spy_ask(**kw):
        asked["n"] += 1
        return ("", False)

    real_ask = plugin._ask
    plugin._ask = _spy_ask
    await plugin._beat_one(umo0, force=False)
    plugin._ask = real_ask
    check("★ 离线保护在调用模型之前就拦下（不白花钱）", asked["n"] == 0,
          f"实际调用了 {asked['n']} 次模型")
    plugin._blocked_platforms.clear()

    # ---------- 6e. ★ 甲乙两套机制（彼此独立） ----------
    print("\n== 6e. ★ 甲=提醒（不拦） / 乙=降概率（真拦） ==")
    plugin._state_path = os.path.join(tempfile.mkdtemp(), "ns.json")
    plugin.cfg.update({
        "no_reply_note_enabled": True, "no_reply_soften_cap": 0,
        "no_reply_decay_enabled": True, "no_reply_decay": 0.8,
        "prompt_template": "",
    })
    check("没计数时甲不提醒", plugin._soften_note(umo0) == "")
    check("没计数时乙不降概率", plugin._no_reply_trigger_factor(umo0) == 1.0)

    # —— 甲：只加压力，不改触发 ——
    plugin._save_state({umo0: {"last_spoke_ts": 1.0, "no_reply_count": 1}})
    note1 = plugin._soften_note(umo0)
    check("★ 甲：提醒里如实说次数", "连着 1 次" in note1, note1[:40])
    check("★ 甲：让她倾向沉默而不是硬拦", "直接回" in note1 and "<沉默>" in note1)

    # —— 乙：真降概率，累计相乘 ——
    check("★ 乙：1 次没回 → 概率 0.8",
          abs(plugin._no_reply_trigger_factor(umo0) - 0.8) < 1e-9,
          f"{plugin._no_reply_trigger_factor(umo0)}")
    plugin._save_state({umo0: {"last_spoke_ts": 1.0, "no_reply_count": 2}})
    check("★ 乙：2 次没回 → 0.8×0.8 = 0.64（累计相乘）",
          abs(plugin._no_reply_trigger_factor(umo0) - 0.64) < 1e-9,
          f"{plugin._no_reply_trigger_factor(umo0)}")
    plugin._save_state({umo0: {"last_spoke_ts": 1.0, "no_reply_count": 3}})
    check("★ 乙：3 次没回 → 0.512",
          abs(plugin._no_reply_trigger_factor(umo0) - 0.512) < 1e-9,
          f"{plugin._no_reply_trigger_factor(umo0)}")

    # —— cap=0 必须表示「不封顶」（0 是假值，别被 or 顶掉）——
    plugin._save_state({umo0: {"last_spoke_ts": 1.0, "no_reply_count": 99}})
    check("★ cap=0 → 甲不封顶，如实报 99 次", "连着 99 次" in plugin._soften_note(umo0),
          plugin._soften_note(umo0)[:40])
    plugin.cfg["no_reply_soften_cap"] = 5
    check("★ cap=5 → 甲封顶生效", "连着 5 次" in plugin._soften_note(umo0),
          plugin._soften_note(umo0)[:40])
    plugin.cfg["no_reply_soften_cap"] = 0

    # —— 掷骰子：能确定性验证 ——
    plugin._save_state({umo0: {"last_spoke_ts": 1.0, "no_reply_count": 2}})  # 概率 0.64
    real_rng = plugin._rng
    plugin._rng = lambda: 0.9          # 0.9 >= 0.64 → 跳过
    check("★ 乙：掷出高于概率 → 整个跳过", plugin._should_skip_for_probability(umo0) is True)
    plugin._rng = lambda: 0.1          # 0.1 < 0.64 → 仍触发
    check("★ 乙：掷出低于概率 → 仍触发",
          plugin._should_skip_for_probability(umo0) is False)
    plugin._rng = lambda: 0.99
    check("★ 乙：手动触发不掷骰子（force 一定跑）",
          plugin._should_skip_for_probability(umo0, force=True) is False)
    plugin._rng = real_rng

    # —— 甲、乙各自独立开关 ——
    plugin.cfg["no_reply_note_enabled"] = False
    check("★ 只关甲：仍降概率",
          plugin._no_reply_note_factor(umo0) == 1.0
          and plugin._no_reply_trigger_factor(umo0) < 1.0)
    plugin.cfg["no_reply_note_enabled"] = True
    plugin.cfg["no_reply_decay_enabled"] = False
    check("★ 只关乙：仍提醒",
          "<沉默>" in plugin._soften_note(umo0)
          and plugin._no_reply_trigger_factor(umo0) == 1.0)
    plugin.cfg["no_reply_decay_enabled"] = True

    # 乙的开关关掉后，不掷骰子
    plugin.cfg["no_reply_decay_enabled"] = False
    plugin._rng = lambda: 0.999
    check("★ 乙关掉后不跳过", plugin._should_skip_for_probability(umo0) is False)
    plugin._rng = real_rng
    plugin.cfg["no_reply_decay_enabled"] = True

    # decay = 1.0 → 不降概率
    plugin.cfg["no_reply_decay"] = 1.0
    check("★ decay=1.0 → 概率恒为 1.0", plugin._no_reply_trigger_factor(umo0) == 1.0)
    plugin.cfg["no_reply_decay"] = 0.8

    # 软化提醒确实会进提示词
    plugin._save_state({umo0: {"last_spoke_ts": 1.0, "no_reply_count": 7}})
    p_soft = plugin._build_prompt("【X】", umo=umo0, now_ts=time.time())
    check("★ 甲的提醒会写进提示词", "连着 7 次" in p_soft, p_soft[-120:])
    plugin.cfg["no_reply_note_enabled"] = False
    check("★ 甲关掉后不加提醒",
          "连着" not in plugin._build_prompt("【X】", umo=umo0, now_ts=time.time()))
    plugin.cfg["no_reply_note_enabled"] = True

    # 乙跳过的一轮：只记 last_beat_ts，不记 fired_tags
    plugin._state_path = os.path.join(tempfile.mkdtemp(), "ns3.json")
    plugin._mark_fired(umo0, "beat@2026-10-16 03:00", 5000.0, spoke=False, mark_tag=False)
    e_skip = plugin._entry(umo0)
    check("★ 乙跳过的轮：不写 fired_tags",
          "beat@2026-10-16 03:00" not in (e_skip.get("fired_tags") or {}),
          str(e_skip.get("fired_tags")))
    check("★ 乙跳过的轮：仍写 last_beat_ts（间隔闸门照常）",
          e_skip.get("last_beat_ts") == 5000.0)

    # 你回话 → 计数清零（在 _beat_one 里）
    plugin._state_path = os.path.join(tempfile.mkdtemp(), "ns2.json")
    plugin._save_state({umo0: {"last_spoke_ts": 1.0, "no_reply_count": 4}})
    plugin._last_user_ts = lambda qq: 999.0        # 你后来说话了
    plugin.cfg.update({"target_sessions": [umo0], "dry_run": True,
                       "quiet_hours": "", "min_gap_after_user_min": 0})
    await plugin._beat_one(umo0, force=True)
    check("★ 你回话后计数清零",
          int(plugin._entry(umo0).get("no_reply_count") or 0) == 0,
          f"no_reply_count={plugin._entry(umo0).get('no_reply_count')}")

    # ---------- 7. 会话发现 ----------
    print("\n== 7. 目标会话发现 ==")
    plugin.cfg["target_sessions"] = []
    plugin.cfg["auto_discover_targets"] = True
    plugin.cfg["qq"] = ""          # 让「从 umo 推断 qq」走推断分支
    found = plugin._targets()
    if qq_test and os.path.exists(db):
        check("自动发现到私聊会话", any("FriendMessage" in x for x in found), str(found))
    else:
        print("  [SKIP] 真实记忆库不可用，跳过「自动发现到私聊会话」断言")
    check("自动发现排除 webchat", not any(x.startswith("webchat:") for x in found), str(found))
    plugin.cfg["target_sessions"] = ["cat_bot:FriendMessage:123456789"]
    check("显式配置优先", plugin._targets() == ["cat_bot:FriendMessage:123456789"])
    check("从 umo 推断 qq", plugin._qq_of("cat_bot:FriendMessage:123456789") == "123456789")

    # ---------- 8. 状态文件 ----------
    print("\n== 8. 心跳状态持久化 ==")

    plugin._state_path = os.path.join(tempfile.mkdtemp(), "heartbeat_state.json")
    plugin._save_state({"cat_bot:FriendMessage:123456789": {"last_beat_ts": 123.0}})
    check("状态可写可读",
          plugin._load_state() == {"cat_bot:FriendMessage:123456789": {"last_beat_ts": 123.0}})
    check("_entry 取到条目", plugin._entry("cat_bot:FriendMessage:123456789") == {"last_beat_ts": 123.0})
    check("_entry 对不存在的会话返回空 dict",
          plugin._entry("nope:GroupMessage:1") == {})

    # _mark_fired：记录 last_beat_ts / last_spoke_ts / fired_tags
    plugin._state_path = os.path.join(tempfile.mkdtemp(), "s2.json")
    umo0 = "cat_bot:FriendMessage:123456789"
    plugin._mark_fired(umo0, "beat@2026-10-16 02:00", 1000.0, spoke=False)
    e1 = plugin._entry(umo0)
    check("★ _mark_fired 记 last_beat_ts", e1.get("last_beat_ts") == 1000.0)
    check("★ 沉默不记 last_spoke_ts", not e1.get("last_spoke_ts"))
    check("★ _mark_fired 记 fired_tags", "beat@2026-10-16 02:00" in (e1.get("fired_tags") or {}))
    plugin._mark_fired(umo0, "beat@2026-10-16 02:20", 2200.0, spoke=True)
    e2 = plugin._entry(umo0)
    check("★ 开口记 last_spoke_ts", e2.get("last_spoke_ts") == 2200.0)

    # fired_tags 有上限，防止文件无限增长
    plugin.cfg["fired_tag_keep"] = 3
    for i in range(6):
        plugin._mark_fired(umo0, f"beat@2026-10-16 0{i}:00", 3000.0 + i, spoke=False)
    tags = (plugin._entry(umo0).get("fired_tags") or {})
    check("★ fired_tags 有条数上限", len(tags) <= 3, f"{len(tags)} 条")
    plugin.cfg["fired_tag_keep"] = 20

    # 防重放：同一 tag 不会重复跑
    print("\n== 8b. ★ 防重放 tag ==")
    plugin._state_path = os.path.join(tempfile.mkdtemp(), "s3.json")
    plugin.cfg.update({"target_sessions": [umo0], "min_gap_after_user_min": 0,
                       "quiet_hours": "", "dry_run": True})
    plugin._last_user_ts = lambda qq: 0.0          # 不受"刚说过话"影响
    real_gather = plugin._gather
    calls = {"n": 0}

    async def _count_gather(**kw):
        calls["n"] += 1
        return "x"

    plugin._gather = _count_gather
    await plugin._beat_one(umo0, force=False)
    await plugin._beat_one(umo0, force=False)      # 同一分钟内第二次 → 应被 tag 挡掉
    plugin._gather = real_gather
    check("★ 同一轮 tag 内不重复触发", calls["n"] == 1, f"实际跑了 {calls['n']} 次")

    # ---------- 9. 静默门槛不误伤 ----------
    print("\n== 9. 你刚说话时她不插嘴 ==")
    plugin._state_path = os.path.join(tempfile.mkdtemp(), "s.json")
    plugin.cfg.update({
        "min_gap_after_user_min": 25, "dry_run": True,
        "target_sessions": [umo0], "quiet_hours": "",
    })
    # 伪造：你 1 分钟前刚说话
    real_last = plugin._last_user_ts
    plugin._last_user_ts = lambda qq: time.time() - 60
    await plugin._beat_one(umo0, force=False)
    check("刚说完话 → 不触发", plugin._load_state() == {},
          "没有写状态 = 没走完整流程")
    plugin._last_user_ts = real_last

    # ---------- 10. /心跳 dry 必须真的把上下文交出来 ----------
    print("\n== 10. /心跳 dry 不被闸门挡住 ==")
    # 场景：你 0 秒前刚说过话（也就是你刚敲完这条命令的那一刻）
    # 这正是线上翻车的情形：dry 被 min_gap 闸门拦下，什么都看不到。
    plugin.context = FakeContext(
        {"astrbot_plugin_status_monitor": FakeStatusMonitor("【状态】测试游戏（全屏，自 23:10 起）")}
    )
    plugin.cfg.update({
        "min_gap_after_user_min": 25,      # 闸门开着
        "quiet_hours": "23:00-07:00",      # 免打扰也开着
        "target_sessions": ["cat_bot:FriendMessage:123456789"],
    })
    plugin._last_user_ts = lambda qq: time.time()   # 你 0 秒前刚说话

    class FakeEvent:
        message_str = "/心跳 dry"
        def plain_result(self, t):
            return t

    got = []
    async for chunk in plugin.cmd_heartbeat(FakeEvent()):
        got.append(chunk)
    joined = "\n".join(str(x) for x in got)
    check("dry 有输出（没被闸门吞掉）", bool(got), f"{len(got)} 段")
    check("dry 输出含【现在】", "【现在】" in joined)
    check("dry 输出含状态", "测试游戏" in joined)
    check("★ dry 输出默认不含记忆块（记忆默认关）", "【她记得的你】" not in joined)
    check("dry 输出含上次说话时间", "你上次说话" in joined)
    check("dry 不写心跳状态（不算一次真开口）", plugin._load_state() == {},
          str(plugin._load_state()))
    plugin._last_user_ts = real_last

    # ---------- 10b. /心跳 now 必须绕过闸门 ----------
    print("\n== 10b. /心跳 now 也必须绕过闸门 ==")
    # 同一个坑的第二半：dry 修了，now 没修 → 发命令时"你 0 秒前刚说过话"直接 return。
    plugin.cfg.update({"min_gap_after_user_min": 25, "quiet_hours": "23:00-07:00"})
    plugin._last_user_ts = lambda qq: time.time()   # 你 0 秒前刚说话
    called = {}

    async def _spy_beat(force=False):
        called["force"] = force

    real_beat = plugin._beat
    plugin._beat = _spy_beat

    class FakeEvent2:
        message_str = "/心跳 now"

        def __init__(self):
            self._extras = {}

        def set_extra(self, k, v):
            self._extras[k] = v

        def get_extra(self, k, default=None):
            return self._extras.get(k, default)

        def plain_result(self, t):
            return t

    fe2 = FakeEvent2()
    out = []
    async for chunk in plugin.cmd_heartbeat(fe2):
        out.append(chunk)
    plugin._beat = real_beat
    check("★ /心跳 now 传了 force=True", called.get("force") is True,
          f"force={called.get('force')}")
    check("/心跳 now 有回执", bool(out), str(out[:1]))
    # ★ 对外契约：`/心跳 now` 的事件也必须带上主动轮标记，
    #   否则别的插件（记忆插件等）认不出这一轮，会把它当普通对话抄进档案。
    #   注意时机：必须在 `_beat()` **之前**打上 —— `_beat()` 里就会触发别人的
    #   `on_llm_response` 钩子（踩过就白测了）。
    check("★ /心跳 now 的事件带主动轮标记",
          fe2.get_extra(mod.PROACTIVE_MARK) is True,
          f"{mod.PROACTIVE_MARK}={fe2.get_extra(mod.PROACTIVE_MARK)!r}")
    check("★ 标记键名就是对外承诺的那个",
          mod.PROACTIVE_MARK == "proactive_heartbeat", mod.PROACTIVE_MARK)

    # 自动轮仍然必须被闸门拦住（force 只给手动命令用）
    called.clear()
    plugin._beat = _spy_beat
    await plugin._beat(force=False)   # 直接验默认值
    plugin._beat = real_beat
    check("★ 自动轮默认 force=False（闸门仍然生效）", called.get("force") is False)
    plugin._last_user_ts = real_last

    # ---------- 11. ★ 接上「原对话」的契约 ----------
    print("\n== 11. ★ 必须接上原会话，并且把整份历史装进 req.contexts ==")
    # 这是本轮最重要的回归。**2026-10-16 修正**：
    #   build_main_agent 里 collected_request = req is None or (有 Reply 组件 and ...)
    #   我的 CronMessageEvent 是纯 Plain、而且我自己传了 req → collected_request=False →
    #   collect_initial_request 不会跑 → 里面那句
    #       req.contexts = json.loads(conversation.history)   (:1499 / :1693)
    #   **一次都不会执行**。
    #   所以「挂 conversation、让官方自己装历史」是错的（v4.28.2 实测：她看不到任何历史，
    #   会说「系统推给我就一句死问句，没有前文」）。
    #   现在改为：挂 conversation（记忆插件/工具要认会话）**并且**自己装 req.contexts。
    import json as _json

    class FakeConv:
        def __init__(self):
            self.cid = "real-cid-123"
            # ensure_ascii=False 必须带上：否则中文会被转义成 \uXXXX，
            # 子串匹配就会假失败（这个坑我踩过一次）。
            self.history = _json.dumps(
                [{"role": "user", "content": "之前的真实对话"}], ensure_ascii=False
            )

    class FakeConvMgr:
        """有状态的最小会话管理器：历史真的会累积，落盘真的写进去。"""

        def __init__(self):
            self.cid = "real-cid-123"
            self.messages = [{"role": "user", "content": "之前的真实对话"}]
            self.updated = []
            self.pairs = []      # add_message_pair 收到的 (cid, 占位, 回复)

        def _conv(self):
            return type("Conv", (), {
                "cid": self.cid,
                "history": _json.dumps(self.messages, ensure_ascii=False),
            })()

        async def get_curr_conversation_id(self, umo):
            return self.cid

        async def get_conversation(self, umo, cid):
            return self._conv() if cid == self.cid else None

        async def new_conversation(self, umo, platform_id=None, **kw):
            return self.cid

        async def update_conversation(self, umo, cid, history=None, **kw):
            self.updated.append((umo, cid, list(history or [])))
            self.messages = list(history or [])

        async def add_message_pair(self, cid, user_message, assistant_message, **kw):
            """官方"追加一对"API（照 Conversa）。两种入参格式都要认。"""

            def flat(m):
                if m is None:
                    return ""
                if isinstance(m, dict):
                    c = m.get("content", "")
                else:
                    c = getattr(m, "content", "")
                if isinstance(c, list):
                    return " ".join(
                        getattr(p, "text", "") or (p.get("text", "") if isinstance(p, dict) else "")
                        for p in c
                    )
                return str(c)

            self.pairs.append((cid, flat(user_message), flat(assistant_message)))
            self.messages.append({"role": "user", "content": flat(user_message)})
            self.messages.append({"role": "assistant", "content": flat(assistant_message)})

    class CtxWithConv(FakeContext):
        def __init__(self, insts=None):
            super().__init__(insts)
            self.conversation_manager = FakeConvMgr()

    p2 = mod.ProactiveHeartbeat(CtxWithConv(), {"qq": "123456789"})
    conv = await p2._current_conversation("cat_bot:FriendMessage:123456789")
    check("★ 取到真实会话对象", conv is not None and getattr(conv, "cid", None) == "real-cid-123",
          f"cid={getattr(conv,'cid',None)}")
    check("★ 会话历史是真实那段", "之前的真实对话" in (conv.history or ""))

    # _current_conversation 必须走 async API（旧代码同步调用 + 参数反了 + 自造 cid）
    mgr = p2.context.conversation_manager
    check("会话 id 取了真实值而不是自造", mgr is not None)

    # 落历史：必须用官方 add_message_pair，且历史里写**短占位**而不是整段提示词
    await p2._remember_turn("cat_bot:FriendMessage:123456789", text="她说的话")
    check("★ 用了官方 add_message_pair", bool(mgr.pairs), f"{len(mgr.pairs)} 次")
    check("★ 落历史用真实 cid", bool(mgr.pairs) and mgr.pairs[-1][0] == "real-cid-123",
          str(mgr.pairs[-1][0] if mgr.pairs else None))
    check("★ 历史里写的是短占位，不是整段提示词",
          bool(mgr.pairs) and mgr.pairs[-1][1] == p2._history_mark(),
          repr(mgr.pairs[-1][1] if mgr.pairs else None))
    check("★ 占位确实是短标记（长度 < 40）",
          bool(mgr.pairs) and len(mgr.pairs[-1][1]) < 40,
          f"{len(mgr.pairs[-1][1]) if mgr.pairs else 0} 字符")
    check("★ 回复原样进历史", bool(mgr.pairs) and mgr.pairs[-1][2] == "她说的话")
    check("★ 是追加不是覆盖", any(
        m.get("content") == "之前的真实对话" for m in mgr.messages),
        "原有内容必须还在")

    # 短占位可配置
    p2.cfg["history_mark"] = "[自定义]"
    await p2._remember_turn("cat_bot:FriendMessage:123456789", text="第二句")
    check("★ 占位可配置", mgr.pairs[-1][1] == "[自定义]", repr(mgr.pairs[-1][1]))
    p2.cfg["history_mark"] = "[心跳主动]"

    # 平台名解析
    check("umo 解析出平台名", p2._platform_of("cat_bot:FriendMessage:123") == "cat_bot")
    check("umo 异常时不抛", isinstance(p2._platform_of(""), str))

    # ★ 运行时证明：build_main_agent 收到的 req 上必须有 conversation、不能有 contexts。
    # 不用源码文本检查（会被注释/文档字符串里的说明文字骗到，我踩过两次）。
    seen = {}

    class FakeRunner:
        def __init__(self):
            self._resp = type("R", (), {"completion_text": "<沉默>"})()
        async def step_until_done(self, n):
            if False:
                yield None
        def get_final_llm_resp(self):
            return self._resp

    class FakeResult:
        def __init__(self, req):
            self.provider_request = req
            self.agent_runner = FakeRunner()
            self.reset_coro = None

    class CtxSeeded(CtxWithConv):
        """带**已有历史**的上下文：模拟线上那个用了很久的真实会话。

        为什么要单独造一个：`_ask_pipeline` 收 `history=None` 时会自己去
        `_history_contexts()` 取 —— 取的是**这个上下文自带的**会话管理器里的历史。
        光用空管理器就变成"历史本来是空的"，测不出"我们有没有把历史装上"。
        """

        def __init__(self):
            super().__init__()
            cm = self.conversation_manager
            cm.messages = [
                {"role": "user", "content": "之前的真实对话"},
                {"role": "assistant", "content": "她说的话"},
                {"role": "user", "content": "约好 10 点、11:30 各发一条"},
            ]

    _real_build = mod.build_main_agent

    async def _stub_build(*, event, plugin_context, config, provider=None, req=None,
                          apply_reset=True):
        seen["req"] = req
        seen["event"] = event
        return FakeResult(req)

    mod.build_main_agent = _stub_build
    # call_event_hook 也要换掉，否则会真的去派发钩子
    _real_hook = mod.call_event_hook

    async def _stub_hook(*a, **kw):
        return False

    mod.call_event_hook = _stub_hook
    try:
        p3 = mod.ProactiveHeartbeat(CtxSeeded(), {"qq": "123456789"})
        await p3._ask_pipeline("旁白", "cat_bot:FriendMessage:123456789", None)
    finally:
        mod.build_main_agent = _real_build
        mod.call_event_hook = _real_hook

    req = seen.get("req")
    check("★ build_main_agent 收到了 req", req is not None)
    check("★ req 上挂着真实会话对象",
          req is not None and getattr(req, "conversation", None) is not None
          and getattr(req.conversation, "cid", None) == "real-cid-123",
          f"cid={getattr(getattr(req,'conversation',None),'cid',None)}")
    check("★ req.contexts 装着真实会话历史（管道不会替我们装）",
          req is not None and [m.get("content") for m in req.contexts][:1] == ["之前的真实对话"],
          f"{req.contexts[:2] if req else None}")
    check("★ 历史里连她上一轮主动说的话也在（不是只有第一句）",
          req is not None and any(m.get("content") == "她说的话" for m in req.contexts),
          f"{[m.get('content') for m in (req.contexts or [])][:4]}")
    check("★ req.prompt 就是那句旁白", req is not None and req.prompt == "旁白")
    check("★ 事件带 proactive_heartbeat 标记",
          seen.get("event") is not None
          and bool(seen["event"].get_extra("proactive_heartbeat")))
    # ★ 对外契约（自动心跳轮）：cron 事件上必须带主动轮标记，
    #   别的插件靠 `event.get_extra("proactive_heartbeat")` 认出这一轮。
    check("★ 自动心跳轮的 cron 事件也带主动轮标记（给别的插件认）",
          seen.get("event") is not None
          and seen["event"].get_extra(mod.PROACTIVE_MARK) is True,
          f"{mod.PROACTIVE_MARK}={seen['event'].get_extra(mod.PROACTIVE_MARK) if seen.get('event') else None!r}")
    check("★ mod.is_proactive_event() 认得出来",
          seen.get("event") is not None and mod.is_proactive_event(seen["event"]) is True
          and mod.is_proactive_event(FakeEvent2()) is False)

    # ---------- 12. ★ 发送失败绝不能当成"说过了" ----------
    print("\n== 12. ★ send_message 返回 False = 没发出去，不许写历史 ==")
    # 2026-10-16 线上踩到：`CronMessageEvent.send()` 里
    #     if not await context_obj.send_message(...): return
    # **静默返回、不抛异常**，而 `Context.send_message()` 找不到平台时
    # 只 warning 一句就 `return False`（context.py:710-713）。
    # 于是 11:03 / 11:07 / 11:10 三条消息一条都没到 QQ，
    # 历史里却多了三轮"她说过"的假记录（日志还打 💬 她说）。
    # 现在必须核对真实返回值：False → 不写历史、返回空。

    class CtxNoPlatform(CtxSeeded):
        """send_message 恒返回 False（模拟找不到平台 / 平台不在线）。"""

        def __init__(self, ok: bool):
            super().__init__()
            self.send_ok = ok
            self.sent = []

        async def send_message(self, session, chain):
            self.sent.append((str(session), chain))
            return self.send_ok

    _real_build2 = mod.build_main_agent

    class FakeRunner2:
        def __init__(self):
            self._resp = type("R", (), {"completion_text": "这是一句真话"})

        async def step_until_done(self, n):
            if False:
                yield None

        def get_final_llm_resp(self):
            return self._resp

    class FakeResult2:
        def __init__(self, req):
            self.provider_request = req
            self.agent_runner = FakeRunner2()
            self.reset_coro = None

    async def _stub_build2(*, event, plugin_context, config, provider=None, req=None,
                           apply_reset=True):
        return FakeResult2(req)

    mod.build_main_agent = _stub_build2
    try:
        ctx_fail = CtxNoPlatform(ok=False)
        p4 = mod.ProactiveHeartbeat(ctx_fail, {"qq": "123456789"})
        pairs_before = list(ctx_fail.conversation_manager.pairs)
        got = await p4._ask_pipeline("旁白", "cat_bot:FriendMessage:123456789", None)
        check("★ 发不出去时返回空（不是那句真话）", got is None or got[0] == "", f"{got!r}")
        check("★ 发不出去时**不写会话历史**",
              ctx_fail.conversation_manager.pairs == pairs_before,
              f"新增 {len(ctx_fail.conversation_manager.pairs) - len(pairs_before)} 对")

        ctx_ok = CtxNoPlatform(ok=True)
        p5 = mod.ProactiveHeartbeat(ctx_ok, {"qq": "123456789"})
        pairs_before = list(ctx_ok.conversation_manager.pairs)
        got = await p5._ask_pipeline("旁白", "cat_bot:FriendMessage:123456789", None)
        check("★ 真发出去时返回那句话", got is not None and got[0] == "这是一句真话", f"{got!r}")
        check("★ 真发出去时才写会话历史",
              len(ctx_ok.conversation_manager.pairs) == len(pairs_before) + 1,
              f"{len(ctx_ok.conversation_manager.pairs)} vs {len(pairs_before)}")
        check("★ 会话对象用的是真实 umo（不是 cron 那个平台名）",
              bool(ctx_ok.sent) and ctx_ok.sent[-1][0].startswith("cat_bot:"),
              f"{ctx_ok.sent[-1][0] if ctx_ok.sent else None}")
    finally:
        mod.build_main_agent = _real_build2

    # ---------- 13. ★ H14 个人消息端阅读状态 ----------
    print("\n== 13. ★ H14 个人消息端阅读状态 ==")
    _rs_defaults = {
        "read_state_enabled": False,
        "read_state_url": "http://127.0.0.1:6200/api/ai/read-state",
        "read_state_token_file": "",
        "read_state_conversation": "",
        "read_state_timeout_sec": 3,
        "read_state_nudge_min": 0,
    }
    for _k, _v in _rs_defaults.items():
        _e = _schema.get(_k, {})
        check(f"★ H14 schema 含 {_k} 且默认值 = {_v!r}",
              _k in _schema and _e.get("default") == _v,
              f"实际 {_e.get('default')!r}")
        check(f"★ H14 {_k} description/hint 都写了",
              bool(str(_e.get("description", "")).strip())
              and bool(str(_e.get("hint", "")).strip()))
    check("★ H14 schema 默认地址与 main.py 常量一致",
          mod.READ_STATE_DEFAULT_URL == _rs_defaults["read_state_url"])
    check("★ H14 新功能默认关（read_state_enabled default=false）",
          _schema.get("read_state_enabled", {}).get("default") is False)

    # URL 组装
    check("H14 URL：conversation 留空 = 原地址",
          mod._build_read_state_url(mod.READ_STATE_DEFAULT_URL, "") == mod.READ_STATE_DEFAULT_URL)
    check("H14 URL：带 conversation 走 query",
          mod._build_read_state_url(mod.READ_STATE_DEFAULT_URL, "p_123456789")
          == mod.READ_STATE_DEFAULT_URL + "?conversation=p_123456789")

    _rs_token = "tok_secret_H14_ABC123"
    _rs_tokf = os.path.join(_RUN_DIR, "ai-read-token.txt")
    with open(_rs_tokf, "w", encoding="utf-8") as f:
        f.write("  " + _rs_token + "\n")

    class _FakeLogger:
        def __init__(self):
            self.warnings = []
            self.infos = []

        def warning(self, m):
            self.warnings.append(str(m))

        def info(self, m):
            self.infos.append(str(m))

        def debug(self, m):
            pass

        def error(self, m):
            self.infos.append("ERR:" + str(m))

    _fake_log = _FakeLogger()
    _real_logger = mod.logger
    mod.logger = _fake_log
    _calls = []
    _next = {"fn": None}

    def _fake_http(url, token, timeout=3.0):
        _calls.append((url, token, timeout))
        fn = _next["fn"]
        if fn is None:
            raise RuntimeError("no stub")
        return fn(url, token, timeout)

    _real_http = mod._http_get_read_state
    mod._http_get_read_state = _fake_http
    try:
        UMO_OWNER = "cat_bot:FriendMessage:123456789"
        _now_ms = lambda: int(time.time() * 1000)

        def _mk_rs(**kw):
            d = {
                "ok": True, "conversationId": "p_123456789", "lastBotSeq": 10,
                "lastBotMessageId": "m_x", "lastBotAt": _now_ms() - 60000,
                "lastSeq": 10, "lastReadSeq": 10, "lastReadAt": _now_ms(),
                "unreadCount": 0, "unreadSinceSec": 0, "clients": 1,
                "personalActive": True, "typing": False,
            }
            d.update(kw)
            return d

        def _const(d):
            def _f(url, token, timeout=3.0):
                return json.loads(json.dumps(d))
            return _f

        def _mk_plugin(**over):
            base = {
                "qq": "123456789",
                "include_status": False,
                "read_state_enabled": True,
                "read_state_url": mod.READ_STATE_DEFAULT_URL,
                "read_state_token_file": _rs_tokf,
                "read_state_conversation": "",
                "read_state_timeout_sec": 3,
                "read_state_nudge_min": 0,
                "memory_data_dir": os.path.join(_RUN_DIR, "nodb"),
            }
            base.update(over)
            return mod.ProactiveHeartbeat(FakeContext(), base)

        # 13.1 默认关：不碰网络、上下文/提示词与改造前一致
        _calls.clear()
        _next["fn"] = _const(_mk_rs(unreadCount=9, unreadSinceSec=9999))
        p_off = _mk_plugin(read_state_enabled=False, read_state_nudge_min=30)
        t_off = await p_off._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        pr_off = p_off._build_prompt(t_off, umo=UMO_OWNER, now_ts=time.time())
        check("★ H14 开关关：不请求接口", _calls == [], f"{len(_calls)} 次")
        check("★ H14 开关关：上下文不加阅读状态节", mod.READ_STATE_TITLE not in t_off)
        check("★ H14 开关关：提示词不加轻提示", "顺带一提" not in pr_off)

        # 13.2 非主人会话不拉
        _calls.clear()
        p_o = _mk_plugin(read_state_nudge_min=30)
        t_grp = await p_o._gather(umo="cat_bot:GroupMessage:123456789", qq="123456789",
                                  now_ts=time.time())
        t_oth = await p_o._gather(umo="cat_bot:FriendMessage:999999999", qq="123456789",
                                  now_ts=time.time())
        check("★ H14 群聊不拉、不加节", _calls == [] and mod.READ_STATE_TITLE not in t_grp)
        check("★ H14 别人的私聊不拉、不加节", _calls == [] and mod.READ_STATE_TITLE not in t_oth)
        check("★ H14 非主人会话：提示词也不带轻提示",
              "顺带一提" not in p_o._build_prompt(t_oth, umo="cat_bot:FriendMessage:999999999",
                                                 now_ts=time.time()))

        # 13.3 在线 + 未读
        _calls.clear()
        _next["fn"] = _const(_mk_rs(unreadCount=3, unreadSinceSec=1800,
                                    lastReadAt=_now_ms() - 3600 * 1000))
        p = _mk_plugin()
        now = time.time()
        t_unread = await p._gather(umo=UMO_OWNER, qq="123456789", now_ts=now)
        check("★ H14 在线+未读：上下文出现阅读状态节", mod.READ_STATE_TITLE in t_unread)
        check("★ H14 在线+未读：写明 3 条未读与等待 30 分钟",
              "3 条未读" in t_unread and "30 分钟" in t_unread, t_unread[-260:])
        check("★ H14 语义红线：写明未读不代表没看见",
              "不代表没看见" in t_unread and "别据此质问" in t_unread)
        check("★ H14 请求带 Bearer 口令头", _calls and _calls[-1][1] == _rs_token)
        check("★ H14 上下文里不出现口令", _rs_token not in t_unread)

        # 13.4 在线 + 已读 + typing
        _next["fn"] = _const(_mk_rs(unreadCount=0, typing=True))
        t_read = await p._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 在线+已读：写明已读到最后一条", "已读到最后一条" in t_read, t_read[-220:])
        check("★ H14 typing=true：写明正在个人端输入", "正在个人消息端输入" in t_read)

        # 13.5 离线 / lastReadAt=null → 读不到、不作数
        _next["fn"] = _const(_mk_rs(clients=0, personalActive=False, unreadCount=5,
                                    unreadSinceSec=9000))
        t_offline = await p._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 离线：写明离线且不作数",
              "离线" in t_offline and "不作数" in t_offline, t_offline[-200:])
        check("★ H14 离线：不报未读条数（不当作可靠信息）", "5 条未读" not in t_offline)

        _next["fn"] = _const(_mk_rs(lastReadAt=None, unreadCount=0))
        t_null = await p._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 lastReadAt=null：写明没有可靠已读记录且不作数",
              "没有可靠的已读记录" in t_null and "不作数" in t_null, t_null[-200:])

        _next["fn"] = _const(_mk_rs(clients=0, personalActive=False, lastReadAt=_now_ms()))
        t_off2 = await p._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 离线但曾有已读记录：仍按读不到处理", "离线" in t_off2)

        # 13.6 请求失败 + 限频 WARN + 口令不落日志 + 恢复 info
        _fake_log.warnings.clear()
        _fake_log.infos.clear()
        _calls.clear()
        p_fail = _mk_plugin()

        def _boom(url, token, timeout=3.0):
            raise RuntimeError("connect refused; Authorization: Bearer " + token)

        _next["fn"] = _boom
        t_fail = await p_fail._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 请求失败：上下文写没读到/不作数",
              "这次没读到" in t_fail and "不作数" in t_fail)
        check("★ H14 请求失败：打一条 WARN", len(_fake_log.warnings) == 1,
              str(_fake_log.warnings)[:160])
        check("★ H14 失败 WARN 不带口令",
              all(_rs_token not in w for w in _fake_log.warnings))
        await p_fail._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        await p_fail._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 持久失败限频：10 分钟内仍只 1 条 WARN",
              len(_fake_log.warnings) == 1, f"{len(_fake_log.warnings)} 条")
        p_fail._rs_last_warn_ts = time.time() - mod.READ_STATE_WARN_INTERVAL_SEC - 1
        await p_fail._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 超过限频窗口再报一条并带折叠次数",
              len(_fake_log.warnings) == 2 and "另有 2 次" in _fake_log.warnings[-1],
              str(_fake_log.warnings[-1:]))
        _next["fn"] = _const(_mk_rs(unreadCount=0))
        t_rec = await p_fail._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 恢复后记一条 info",
              any("恢复正常" in m for m in _fake_log.infos), str(_fake_log.infos))
        check("★ H14 恢复后上下文恢复为已读", "已读到最后一条" in t_rec)
        check("★ H14 全部日志里都不出现口令",
              all(_rs_token not in m for m in _fake_log.warnings + _fake_log.infos))

        # 13.7 token 文件缺失 / 地址为空：不请求、也不崩
        _fake_log.warnings.clear()
        _calls.clear()
        p_notok = _mk_plugin(read_state_token_file="")
        t_notok = await p_notok._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 口令文件未配：不请求且写不作数",
              _calls == [] and "这次没读到" in t_notok and "不作数" in t_notok)
        p_nourl = _mk_plugin(read_state_url="")
        t_nourl = await p_nourl._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 地址为空：不请求且写不作数", _calls == [] and "不作数" in t_nourl)

        # 13.8 超时夹取 + conversation 透传
        _calls.clear()
        _next["fn"] = _const(_mk_rs())
        p_to = _mk_plugin(read_state_timeout_sec=0)
        await p_to._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        p_to2 = _mk_plugin(read_state_timeout_sec=100)
        await p_to2._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        p_to3 = _mk_plugin(read_state_timeout_sec=7)
        await p_to3._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 超时夹在 0.5~30 秒",
              [c[2] for c in _calls] == [3.0, 30.0, 7.0], str([c[2] for c in _calls]))
        _calls.clear()
        p_def = _mk_plugin()
        await p_def._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        p_conv = _mk_plugin(read_state_conversation="p_123456789")
        await p_conv._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 conversation 留空用原地址",
              bool(_calls) and _calls[0][0] == mod.READ_STATE_DEFAULT_URL,
              str(_calls[0][0] if _calls else None))
        check("★ H14 conversation 拼进 query",
              len(_calls) > 1 and _calls[-1][0].endswith("?conversation=p_123456789"),
              str(_calls[-1][0] if _calls else None))

        # 13.9 轻提示（nudge）
        _next["fn"] = _const(_mk_rs(unreadCount=3, unreadSinceSec=1800,
                                    lastReadAt=_now_ms() - 3600 * 1000))
        p_n0 = _mk_plugin(read_state_nudge_min=0)
        t_n0 = await p_n0._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        pr_n0 = p_n0._build_prompt(t_n0, umo=UMO_OWNER, now_ts=time.time())
        check("★ H14 轻提示默认关（nudge_min=0）：不加", "顺带一提" not in pr_n0)

        p_n = _mk_plugin(read_state_nudge_min=30)
        t_n = await p_n._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        pr_n = p_n._build_prompt(t_n, umo=UMO_OWNER, now_ts=time.time())
        check("★ H14 轻提示命中：提示词末尾出现",
              "顺带一提" in pr_n and "3 条" in pr_n and "30 分钟" in pr_n, pr_n[-200:])
        check("★ H14 轻提示在末尾（上下文之后）", pr_n.rstrip().endswith("）"))
        check("★ H14 上下文本身不重复写轻提示", "顺带一提" not in t_n)
        check("★ H14 轻提示带语义红线", "不代表她没看见" in pr_n)
        check("★ H14 轻提示：换会话不套用缓存",
              "顺带一提" not in p_n._build_prompt(t_n, umo="cat_bot:FriendMessage:999",
                                                 now_ts=time.time()))
        p_n._last_read_state["ts"] -= 1000
        check("★ H14 轻提示：缓存过期就不加",
              "顺带一提" not in p_n._build_prompt(t_n, umo=UMO_OWNER, now_ts=time.time()))

        _next["fn"] = _const(_mk_rs(unreadCount=3, unreadSinceSec=600))
        p_n2 = _mk_plugin(read_state_nudge_min=30)
        t_n2 = await p_n2._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 轻提示：未等满阈值不加",
              "顺带一提" not in p_n2._build_prompt(t_n2, umo=UMO_OWNER, now_ts=time.time()))
        _next["fn"] = _const(_mk_rs(unreadCount=0))
        p_n3 = _mk_plugin(read_state_nudge_min=0)
        await p_n3._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 轻提示：无未读不加", mod._read_state_nudge_line(_mk_rs(), 30) == "")
        _next["fn"] = _const(_mk_rs(clients=0, personalActive=False, unreadCount=3,
                                    unreadSinceSec=9000))
        p_n4 = _mk_plugin(read_state_nudge_min=30)
        t_n4 = await p_n4._gather(umo=UMO_OWNER, qq="123456789", now_ts=time.time())
        check("★ H14 轻提示：离线不加",
              "顺带一提" not in p_n4._build_prompt(t_n4, umo=UMO_OWNER, now_ts=time.time()))
        check("★ H14 轻提示：lastReadAt=null 不加",
              mod._read_state_nudge_line(_mk_rs(lastReadAt=None, unreadCount=3,
                                                unreadSinceSec=9000), 30, time.time()) == "")

        # 13.10 真实本机 HTTP（只打 127.0.0.1 临时端口，不碰线上 6200）
        import threading
        from http.server import BaseHTTPRequestHandler, HTTPServer

        _seen_auth = []

        class _H(BaseHTTPRequestHandler):
            def do_GET(self):
                _seen_auth.append((self.path, self.headers.get("Authorization")))
                if self.path.startswith("/ok"):
                    body = json.dumps({
                        "ok": True, "clients": 1, "personalActive": True,
                        "lastReadAt": 1700000000000, "unreadCount": 2,
                        "unreadSinceSec": 120, "typing": False,
                    }).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif self.path.startswith("/notok"):
                    body = json.dumps({"ok": False}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(401)
                    self.end_headers()

            def log_message(self, *a):
                pass

        _srv = HTTPServer(("127.0.0.1", 0), _H)
        _port = _srv.server_address[1]
        _th = threading.Thread(target=_srv.serve_forever, daemon=True)
        _th.start()
        try:
            _d = _real_http(f"http://127.0.0.1:{_port}/ok", "tok-real", 2.0)
            check("★ H14 真实 HTTP：解析 JSON", _d.get("unreadCount") == 2, repr(_d))
            check("★ H14 真实 HTTP：带 Bearer 口令头",
                  bool(_seen_auth) and _seen_auth[-1][1] == "Bearer tok-real",
                  repr(_seen_auth))
            _e401 = None
            try:
                _real_http(f"http://127.0.0.1:{_port}/bad", "tok-real", 2.0)
            except Exception as e:
                _e401 = e
            check("★ H14 真实 HTTP：401 抛异常", _e401 is not None,
                  type(_e401).__name__ if _e401 else "未抛")
            check("★ H14 真实 HTTP：异常文本不含口令",
                  _e401 is not None and "tok-real" not in str(_e401),
                  str(_e401)[:80] if _e401 else "")
            _enotok = None
            try:
                _real_http(f"http://127.0.0.1:{_port}/notok", "tok-real", 2.0)
            except Exception as e:
                _enotok = e
            check("★ H14 真实 HTTP：ok!=true 抛错", isinstance(_enotok, ValueError),
                  type(_enotok).__name__ if _enotok else "未抛")
        finally:
            _srv.shutdown()
            _srv.server_close()
        _escheme = None
        try:
            _real_http("file:///etc/passwd", "x", 1.0)
        except Exception as e:
            _escheme = e
        check("★ H14 非 http/https 地址直接拒绝", isinstance(_escheme, ValueError),
              type(_escheme).__name__ if _escheme else "未抛")
    finally:
        mod._http_get_read_state = _real_http
        mod.logger = _real_logger

    # ---------- 14. ★ M125 心跳与用户消息并发撞车（方案 B 加固） ----------
    print("\n== 14. ★ M125 心跳与用户消息并发撞车加固 ==")

    class ConversationConflictError(RuntimeError):
        pass

    check("★ M125 认得 ConversationConflictError",
          mod._is_conversation_conflict(
              ConversationConflictError("Conversation changed while preparing the request")
          ) is True)
    check("★ M125 按文本也认得同款冲突",
          mod._is_conversation_conflict(
              RuntimeError("Conversation changed while preparing the request")
          ) is True)
    check("★ M125 普通异常不当冲突",
          mod._is_conversation_conflict(RuntimeError("boom")) is False)

    # schema 默认收紧
    check("★ M125 min_gap_after_user_min schema 默认 45",
          _schema.get("min_gap_after_user_min", {}).get("default") == 45,
          f"实际 {_schema.get('min_gap_after_user_min', {}).get('default')!r}")
    check("★ M125 startup_delay_sec schema 默认 180",
          _schema.get("startup_delay_sec", {}).get("default") == 180,
          f"实际 {_schema.get('startup_delay_sec', {}).get('default')!r}")

    p_m = mod.ProactiveHeartbeat(FakeContext(), {"qq": "123456789"})
    _ts_m = {"v": 1000.0}
    p_m._last_user_ts = lambda qq: _ts_m["v"]
    check("★ M125 _user_spoke_since：之后没说话 = False",
          p_m._user_spoke_since("123456789", 1000.0) is False)
    check("★ M125 _user_spoke_since：之后说话了 = True",
          p_m._user_spoke_since("123456789", 999.0) is True)
    _orig_lu_m = p_m._last_user_ts
    p_m._last_user_ts = lambda qq: (_ for _ in ()).throw(RuntimeError("db down"))
    check("★ M125 _user_spoke_since：读库异常按没说过",
          p_m._user_spoke_since("123456789", 1.0) is False)
    p_m._last_user_ts = _orig_lu_m

    # (a) 闸门通过后、组上下文期间你又说话 → 不调 _ask、不写状态
    p_m._state_path = os.path.join(tempfile.mkdtemp(), "m125.json")
    p_m.cfg.update({"target_sessions": [umo0], "quiet_hours": "",
                    "min_gap_after_user_min": 45, "dry_run": False,
                    "no_reply_decay_enabled": False})
    _seq_m = {"n": 0}

    def _seq_last(qq):
        _seq_m["n"] += 1
        # 前两次（闸门 ① + 准备前复查）还是很早；组完上下文那次返回“刚刚”
        return 0.0 if _seq_m["n"] <= 2 else time.time() + 5.0

    p_m._last_user_ts = _seq_last

    async def _fake_gather(**kw):
        return "ctx"

    asked_m = {"n": 0}

    async def _spy_ask_m(**kw):
        asked_m["n"] += 1
        return ("", False)

    p_m._gather = _fake_gather
    real_ask_m = p_m._ask
    p_m._ask = _spy_ask_m
    await p_m._beat_one(umo0, force=False)
    p_m._ask = real_ask_m
    check("★ M125 组上下文期间又说话 → 不调模型（_ask 0 次）",
          asked_m["n"] == 0, f"实际调用 {asked_m['n']} 次")
    check("★ M125 放弃时不写心跳状态", p_m._load_state() == {},
          str(p_m._load_state()))

    # (b) _ask 撞 ConversationConflictError → 返回 None，不走降级重问再发
    p_c = mod.ProactiveHeartbeat(FakeContext(), {"qq": "123456789"})
    called_legacy = {"n": 0}

    async def _raise_conflict(*a, **kw):
        raise ConversationConflictError("Conversation changed while preparing the request")

    async def _spy_legacy(*a, **kw):
        called_legacy["n"] += 1
        return "降级文本"

    p_c._ask_pipeline = _raise_conflict
    p_c._ask_legacy = _spy_legacy
    p_c._build_prompt = lambda *a, **kw: "旁白"
    got_c = await p_c._ask(context_text="ctx", umo=umo0, now_ts=time.time())
    check("★ M125 撞会话冲突 → _ask 返回 None（安静放弃）", got_c is None, repr(got_c))
    check("★ M125 冲突后不走降级重问再发", called_legacy["n"] == 0,
          f"legacy 调用 {called_legacy['n']} 次")

    # (c) build_main_agent 抛冲突 → _ask_pipeline 返回 None（不抛给 _ask）
    _real_build_m = mod.build_main_agent

    async def _conflict_build(*, event, plugin_context, config, provider=None,
                              req=None, apply_reset=True):
        raise ConversationConflictError("Conversation changed while preparing the request")

    mod.build_main_agent = _conflict_build
    try:
        p6 = mod.ProactiveHeartbeat(CtxSeeded(), {"qq": "123456789"})
        p6._last_user_ts = lambda qq: 0.0
        got6 = await p6._ask_pipeline("旁白", umo0, None,
                                      now_ts=time.time(), force=False)
    finally:
        mod.build_main_agent = _real_build_m
    check("★ M125 build 阶段撞冲突 → 返回 None（不发、不写）", got6 is None, repr(got6))

    # (d) 模型思考期间你又说话 → 发送前放弃（不调用 send）
    _real_build_m2 = mod.build_main_agent
    _real_hook_m = mod.call_event_hook
    spoke_m = {"during": False}

    class _RunnerThink:
        def __init__(self):
            self._resp = type("R", (), {"completion_text": "过时的主动话"})()

        async def step_until_done(self, n):
            spoke_m["during"] = True
            if False:
                yield None

        def get_final_llm_resp(self):
            return self._resp

    class _ResultThink:
        def __init__(self, req):
            self.provider_request = req
            self.agent_runner = _RunnerThink()
            self.reset_coro = None

    async def _build_think(*, event, plugin_context, config, provider=None,
                           req=None, apply_reset=True):
        return _ResultThink(req)

    async def _stub_hook_m(*a, **kw):
        return False

    mod.build_main_agent = _build_think
    mod.call_event_hook = _stub_hook_m
    try:
        ctx_think = CtxNoPlatform(ok=True)
        p7 = mod.ProactiveHeartbeat(ctx_think, {"qq": "123456789"})
        p7._user_spoke_since = lambda qq, since: bool(spoke_m["during"])
        got7 = await p7._ask_pipeline("旁白", umo0, None,
                                      now_ts=time.time(), force=False)
    finally:
        mod.build_main_agent = _real_build_m2
        mod.call_event_hook = _real_hook_m
    check("★ M125 模型思考期间你说话了 → 不发（send 0 次）、返回 None",
          got7 is None and len(ctx_think.sent) == 0,
          f"got={got7!r} sent={len(ctx_think.sent)}")
    check("★ M125 放弃时没写会话历史", ctx_think.conversation_manager.pairs == [],
          f"pairs={len(ctx_think.conversation_manager.pairs)}")
    print(f"\n{'='*60}")
    print(f"{len(PASS)}/{len(PASS)+len(FAIL)} 项通过")
    if FAIL:
        print("失败项：")
        for f in FAIL:
            print("  -", f)
    return 0 if not FAIL else 1

if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
