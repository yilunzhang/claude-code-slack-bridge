"""say:agent 主动往「本 session 绑定的 Slack 会话」发一条消息,可回到某条消息的线程里。

用途:静默模式下 agent 的回复途径(飞书桥那边 agent 直接用 lark-cli 发;这边 agent 不接触 token),
以及没开静默时的线程内回复/进度知会。

**走 daemon 的出站队列,不是直发**:入队的是 `session_turn` 同款 job —— 分块、按 turn_group 排序、
postMessage 核验与至多一次重发、`unconfirmed` 诚实终态、方法级冷却与频道节流全部复用;区别只在
`reply_to` 可指定线程(op_for 把它冻结成 `op_thread_ts`)、不带页脚、幂等键前缀 `say:`。
所以 I2「一切外发经 outbound_jobs」不变,也不新增直发例外。

身份门与 notify 相同:`CLAUDE_CODE_SESSION_ID` + 进程树解析出的 CC 实例 + active 绑定三元组精确命中;
出站门(gate / 凭据版本 / allowlist)由 daemon 在发送时把关。

入队后最多等 `wait_s` 秒看结果(主信号 `sent`):
  全部 sent → true(exit 0);任一 unconfirmed → "unknown"(exit 5,别重发,先看会话);
  其余终态(failed / cancelled)→ false(exit 4);到时仍在途 → "queued"(exit 0,daemon 会继续发,别重发)。
发送前拒绝(确定未入队)→ exit 3;空消息 / 未绑定 → exit 0 + ok:false(与 notify 同一约定)。"""
from . import config as configmod
from . import constants, db, jobs, paths, procs, util
from .notify import BROADCAST_RE

POLL_S = 0.3
DEFAULT_WAIT_S = 20


def key_say(group, chunk_index):
    return "say:%s:%s" % (group, chunk_index)


def _validate(text):
    """→ (msg, None) | (None, (obj, code))。strip 只去两端空白;内容原样发。"""
    msg = (text or "").strip()
    if not msg:
        return None, ({"ok": False, "sent": False, "reason": "empty-message"}, 0)
    if BROADCAST_RE.search(msg):
        return None, ({"ok": False, "sent": False, "reason": "invalid-mention",
                       "detail": "正文含 `<!`(Slack 广播/特殊 mention 前缀,如 <!channel>),已拒绝——请去掉后重发"}, 3)
    if "\x00" in msg:
        return None, ({"ok": False, "sent": False, "reason": "invalid-input", "detail": "正文含 NUL 字节"}, 3)
    try:
        msg.encode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        return None, ({"ok": False, "sent": False, "reason": "invalid-input",
                       "detail": "正文含不可编码字符(孤立 surrogate)"}, 3)
    if constants.MARKER_PREFIX in msg:
        return None, ({"ok": False, "sent": False, "reason": "invalid-input",
                       "detail": "正文含绑定 marker 前缀 %s,已拒绝" % constants.MARKER_PREFIX}, 3)
    return msg, None


def _resolve_binding(conn, session_id, cc_pid, cc_start):
    return conn.execute(
        "SELECT binding_id, chat_id FROM bindings "
        "WHERE session_id=? AND cc_pid=? AND cc_start=? AND status='active'",
        (session_id, cc_pid, cc_start)).fetchone()


def _resolve_thread(conn, chat_id, message_id):
    """--thread <message_id>(投递 payload 里的 `C…:ts`)→ 该消息所在线程的 thread_ts(不在线程里 =
    以它自己为线程根)。只认本绑定会话里桥收到过的消息。→ (thread_ts, None) | (None, err)。"""
    row = conn.execute("SELECT chat_id, reply_thread_ts FROM inbox WHERE message_id=?",
                       (message_id,)).fetchone()
    if row is None or row["chat_id"] != chat_id or not row["reply_thread_ts"]:
        return None, ({"ok": False, "sent": False, "reason": "unknown-message",
                       "detail": "--thread 的 message_id 不是本绑定会话里收到过的消息(取投递 payload 的 message_id)"}, 3)
    return row["reply_thread_ts"], None


def _summarize(rows, chat_id, thread_ts):
    states = [r["state"] for r in rows]
    base = {"chat_id": chat_id, "thread_ts": thread_ts, "chunks": len(rows)}
    if all(s == "sent" for s in states):
        return dict(base, ok=True, sent=True,
                    message_ids=[r["sent_message_id"] for r in rows]), 0
    if any(s not in constants.OUTBOUND_TERMINAL_STATES for s in states):
        return None
    sent_ids = [r["sent_message_id"] for r in rows if r["state"] == "sent"]
    errors = sorted({r["error"] for r in rows if r["state"] != "sent" and r["error"]})
    if "unconfirmed" in states:
        return dict(base, ok=False, sent="unknown", reason="send-unknown", message_ids=sent_ids,
                    errors=errors,
                    message="发送结果无法确认,可能已送达;别重发,先让用户看一眼会话"), 5
    return dict(base, ok=False, sent=False, reason="send-failed", partial=bool(sent_ids),
                message_ids=sent_ids, errors=errors,
                detail="daemon 未能发出(见 errors;binding 已结束时为 guard)"), 4


def run_say(*, text, thread_message_id, environ, prober, start_pid, clock, sleep,
            wait_s=DEFAULT_WAIT_S):
    """纯逻辑(全依赖注入)→ (obj, exit_code)。入队与等待分开:入队事务提交后才开始等。
    未分类异常:入队前 = 确定未发(internal-error,exit 3);入队后 = job 已在队列里,daemon 会照发
    (sent:"queued",exit 5 标异常,别重发)。"""
    state = {"enqueued": False}
    try:
        return _run_say(text, thread_message_id, environ, prober, start_pid, clock, sleep,
                        wait_s, state)
    except db.SchemaMismatch as e:
        return ({"ok": False, "sent": False, "reason": "schema-mismatch", "detail": str(e)}, 3)
    except Exception as e:  # noqa: BLE001 —— 绝不裸 traceback
        detail = "%s: %s" % (type(e).__name__, e)
        if state["enqueued"]:
            return ({"ok": False, "sent": "queued", "reason": "internal-error-after-enqueue",
                     "detail": detail + "(已入队,daemon 会继续发送;不要重发)"}, 5)
        return ({"ok": False, "sent": False, "reason": "internal-error", "detail": detail}, 3)


def _run_say(text, thread_message_id, environ, prober, start_pid, clock, sleep, wait_s, state):
    msg, err = _validate(text)
    if err is not None:
        return err
    session_id = environ.get("CLAUDE_CODE_SESSION_ID")
    if not session_id:
        return ({"ok": False, "sent": False, "reason": "session-unresolved",
                 "detail": "环境缺 CLAUDE_CODE_SESSION_ID,无法锁定本 session"}, 3)
    try:
        configmod.require_config()
    except configmod.ConfigError as e:
        return ({"ok": False, "sent": False, "reason": "config", "detail": util.redact_secrets(str(e))}, 3)
    inst = procs.find_cc_instance(prober, start_pid)
    if inst is None:
        return ({"ok": False, "sent": False, "reason": "instance-unresolved",
                 "detail": "无法从进程树解析 CC 实例"}, 3)
    if not paths.db_path().exists():
        return ({"ok": False, "sent": False, "reason": "not-bound",
                 "detail": "本 session 未绑定任何 Slack 会话(无 bridge.db)"}, 0)
    conn = db.connect(paths.db_path())
    try:
        db.check_schema(conn)
        b = _resolve_binding(conn, session_id, *inst)
        if b is None:
            return ({"ok": False, "sent": False, "reason": "not-bound",
                     "detail": "本 session 未绑定任何 Slack 会话"}, 0)
        chat_id = b["chat_id"]
        thread_ts = None
        if thread_message_id:
            thread_ts, err = _resolve_thread(conn, chat_id, thread_message_id)
            if err is not None:
                return err
        chunks = util.chunk_text_with_footer(msg, "", constants.CHUNK_LIMIT)
        group = util.new_id()
        now = clock.wall_ms()
        with db.tx(conn):
            cur = conn.execute("SELECT status FROM bindings WHERE binding_id=?",
                               (b["binding_id"],)).fetchone()
            if cur is None or cur["status"] != "active":
                return ({"ok": False, "sent": False, "reason": "not-bound",
                         "detail": "绑定刚刚结束"}, 0)
            for i, c in enumerate(chunks):
                jobs.create_job(
                    conn, kind="session_turn", chat_id=chat_id, binding_id=b["binding_id"],
                    reply_to=thread_ts, idempotency_key=key_say(group, i),
                    turn_group=group, chunk_index=i, body=c, now=now)
        state["enqueued"] = True

        deadline = clock.mono_ms() + int(max(0, wait_s) * 1000)
        while True:
            rows = conn.execute(
                "SELECT state, sent_message_id, error FROM outbound_jobs "
                "WHERE turn_group=? ORDER BY chunk_index", (group,)).fetchall()
            res = _summarize(rows, chat_id, thread_ts)
            if res is not None:
                return res
            if clock.mono_ms() >= deadline:
                break
            sleep(POLL_S)
        gate = db.get_state(conn, constants.GATE_KEY)
        return ({"ok": True, "sent": "queued", "chat_id": chat_id, "thread_ts": thread_ts,
                 "chunks": len(rows), "states": [r["state"] for r in rows], "outbound_gate": gate,
                 "detail": "已入队,daemon 会继续发送;不要重发。长时间不出现就跑 bridgectl status 看 daemon / outbound_gate"}, 0)
    finally:
        conn.close()
