#!/usr/bin/env python3
"""sayctl CLI(薄壳):agent 往「本 session 绑定的 Slack 会话」发一条消息(静默模式下的回复途径),
`--thread <message_id>` 回到那条消息所在的线程。核心逻辑在 `lib/say.py`(经 daemon 出站队列发送)。

正文经 stdin(SKILL.md 指示用带引号的 heredoc `<<'MSG'`,反引号与 `$` 原样)。
输出:JSON 到 stdout(`sent` 为主信号:true / false / "unknown" / "queued"),绝不裸 traceback。
退出码:0 = 已发出 / 已入队在途 / 空消息 / 未绑定;3 = 入队前拒绝(确定未发);4 = daemon 确定未发出;
5 = 结果不确定(可能已送达,别重发)。"""
import argparse
import json
import os
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from lib import procs  # noqa: E402
from lib.clock import SystemClock  # noqa: E402
from lib.say import DEFAULT_WAIT_S, run_say  # noqa: E402


def out(obj, code=0):
    data = (json.dumps(obj, ensure_ascii=False, indent=2) + "\n").encode("utf-8", "replace")
    try:
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
    except Exception:
        pass
    sys.exit(code)


def main():
    p = argparse.ArgumentParser(prog="sayctl", description="往本 session 绑定的 Slack 会话发消息(正文走 stdin)")
    p.add_argument("--thread", default=None, metavar="MESSAGE_ID",
                   help="回到这条消息所在的线程(投递 payload 里的 message_id,形如 C…:1700000000.000100)")
    p.add_argument("--wait", type=float, default=DEFAULT_WAIT_S,
                   help="入队后最多等几秒看发送结果(默认 %(default)s;0 = 入队即返回)")
    args = p.parse_args()
    try:
        text = sys.stdin.buffer.read().decode("utf-8", "replace")
    except Exception as e:
        out({"ok": False, "sent": False, "reason": "stdin-error", "detail": str(e)}, 3)
        return
    try:
        obj, code = run_say(text=text, thread_message_id=args.thread, environ=os.environ,
                            prober=procs.SystemProber(), start_pid=os.getppid(),
                            clock=SystemClock(), sleep=time.sleep, wait_s=args.wait)
    except Exception as e:  # noqa: BLE001 —— run_say 已 total;此为最后防线,不确定是否入队
        obj, code = ({"ok": False, "sent": "unknown", "reason": "internal-error",
                      "detail": "%s: %s" % (type(e).__name__, e)}, 5)
    out(obj, code)


if __name__ == "__main__":
    main()
