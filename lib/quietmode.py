"""静默模式:会话在名单里 → 绑定到该会话的 session 每轮输出不自动转发,agent 要回复时自己用
`bin/sayctl.py` 发(经 daemon 队列,可回到某条消息的线程里)。接收不受影响;审批卡、👀 回执、
系统通知、notify、StopFailure 告警照旧。

与成员白名单同一做法:按会话记、长期保存在独立文件里,每次判定读盘(开关由 agent 的 bridgectl
进程改写,判定发生在 Stop hook 与 listener 进程,改完本轮 Stop 就按新状态判定)。
文件缺失/损坏 = 没有会话静默 = 照常转发。

文件形状:`{"chat_ids": ["C…", "D…"]}`
"""
import json

from . import paths, util


def load_chat_ids():
    try:
        raw = json.loads(paths.quiet_path().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    ids = raw.get("chat_ids") if isinstance(raw, dict) else None
    if not isinstance(ids, list):
        return []
    return [c for c in ids if isinstance(c, str) and c]


def is_quiet(chat_id):
    return bool(chat_id) and chat_id in load_chat_ids()


def set_quiet(chat_id, on):
    if not chat_id:
        raise ValueError("chat_id 必填")
    ids = load_chat_ids()
    if on and chat_id not in ids:
        ids.append(chat_id)
    elif not on and chat_id in ids:
        ids.remove(chat_id)
    else:
        return
    paths.ensure_data_dir()
    util.atomic_write(paths.quiet_path(), json.dumps({"chat_ids": ids}, indent=2))
