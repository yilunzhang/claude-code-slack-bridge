"""静默模式(移植自 feishu-bridge v1.8.0)+ sayctl(静默时 agent 的回复途径)。

- quietmode:按会话记在 quiet.json,每次判定读盘;缺失/损坏 = 不静默。
- Stop hook:会话开着静默 → 不入队转发(语言提醒也不查)。
- listener:开着静默时每条投递带 quiet_hint。
- bind:静默会话的 banner 换成静默版;status 每个绑定带 quiet。
- say:经 daemon 出站队列(session_turn 同款 job,键前缀 say:),可回到某条消息的线程里;
  入队后等结果,sent 为主信号 true / false / "unknown" / "queued"。"""
import importlib.util
import io
import json
import pathlib
import types

import pytest

from tests.conftest import CC_PID, CC_START, CHAT
from tests.helpers import err, posted, timeout
from lib import constants as C
from lib import ctl, db as dbmod, hooklib, lifecycle, paths, quietmode, say, texts
from lib.listener_core import ListenerCore

ROOT = pathlib.Path(__file__).resolve().parents[1]
PM = "chat.postMessage"
HOOK_PID, SHELL_PID = 9001, 9000


def _load_bin(name):
    spec = importlib.util.spec_from_file_location(name + "_mod", ROOT / "bin" / (name + ".py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --------------------------------------------------------------------------- quietmode
class TestQuietmode:
    def test_missing_file_is_not_quiet(self, data_dir):
        assert not paths.quiet_path().exists()
        assert quietmode.load_chat_ids() == []
        assert quietmode.is_quiet(CHAT) is False

    @pytest.mark.parametrize("raw", ["{oops", "[]", '{"chat_ids": "C1"}', '{"chat_ids": [1, "", null]}'])
    def test_corrupt_file_is_not_quiet(self, data_dir, raw):
        paths.ensure_data_dir()
        paths.quiet_path().write_text(raw)
        assert quietmode.is_quiet(CHAT) is False

    def test_set_on_off_idempotent_and_file_shape(self, data_dir):
        quietmode.set_quiet(CHAT, True)
        quietmode.set_quiet(CHAT, True)
        quietmode.set_quiet("D0OWNERDM", True)
        assert json.loads(paths.quiet_path().read_text()) == {"chat_ids": [CHAT, "D0OWNERDM"]}
        assert oct(paths.quiet_path().stat().st_mode & 0o777) == "0o600"
        quietmode.set_quiet(CHAT, False)
        quietmode.set_quiet(CHAT, False)
        assert quietmode.load_chat_ids() == ["D0OWNERDM"]
        assert quietmode.is_quiet(CHAT) is False and quietmode.is_quiet(None) is False

    def test_empty_chat_id_rejected(self, data_dir):
        with pytest.raises(ValueError):
            quietmode.set_quiet("", True)


# --------------------------------------------------------------------------- Stop hook
@pytest.fixture
def hook_env(env):
    env.prober.set(HOOK_PID, SHELL_PID, "Tue Jul 15 10:00:00 2026", "python3")
    env.prober.set(SHELL_PID, CC_PID, "Tue Jul 15 09:59:00 2026", "zsh")
    return env


def _stop(env, msg, sha=False):
    return hooklib.run_stop_hook(
        {"session_id": "sess-1", "last_assistant_message": msg, "stop_hook_active": sha, "cwd": "/tmp/x"},
        conn=env.conn, prober=env.prober, clock=env.clock, start_pid=HOOK_PID)


def _turn_jobs(env):
    return env.conn.execute("SELECT * FROM outbound_jobs WHERE kind='session_turn'").fetchall()


class TestStopHook:
    def test_quiet_chat_not_forwarded(self, hook_env):
        hook_env.make_binding()
        quietmode.set_quiet(CHAT, True)
        r = _stop(hook_env, "本轮的回答")
        assert r == {"suppressed": True, "reason": "quiet"}
        assert _turn_jobs(hook_env) == []

    def test_other_chat_quiet_does_not_affect_this_one(self, hook_env):
        hook_env.make_binding()
        quietmode.set_quiet("C0OTHER", True)
        assert _stop(hook_env, "本轮的回答")["reason"] == "enqueued"
        assert len(_turn_jobs(hook_env)) == 1

    def test_quiet_off_forwards_again(self, hook_env):
        hook_env.make_binding()
        quietmode.set_quiet(CHAT, True)
        assert _stop(hook_env, "第一轮")["reason"] == "quiet"
        quietmode.set_quiet(CHAT, False)
        assert _stop(hook_env, "第二轮")["reason"] == "enqueued"

    def test_quiet_skips_language_reminder(self, hook_env):
        bid = hook_env.make_binding()
        _inbox(hook_env, CHAT + ":1.1", "1.1")
        hook_env.conn.execute(
            "INSERT INTO deliveries(binding_id,message_id,payload_json,state,enq_at) "
            "VALUES(?,?,?,'emitted',0)", (bid, CHAT + ":1.1", json.dumps({"text": "这个怎么弄?"})))
        english = "Here is the full answer in English with plenty of words to pass the threshold."
        assert _stop(hook_env, english)["reason"] == "language-mismatch"
        quietmode.set_quiet(CHAT, True)
        r = _stop(hook_env, english)
        assert r["reason"] == "quiet" and "block_reason" not in r
        assert hooklib.stop_hook_stdout(r) is None

    def test_bind_handshake_unaffected_by_quiet(self, hook_env):
        quietmode.set_quiet(CHAT, True)
        res = lifecycle.create_binding(hook_env.conn, chat_id=CHAT, chat_name="g", cwd="/tmp/x",
                                       cc_pid=CC_PID, cc_start=CC_START, clock=hook_env.clock)
        hook_env.conn.execute(
            "UPDATE bindings SET listener_pid=7777, listener_start='ls', listener_epoch=1, "
            "listener_beat_at=? WHERE binding_id=?", (hook_env.clock.wall_ms(), res["binding_id"]))
        assert _stop(hook_env, "确认 %s" % res["marker"])["reason"] == "bind-handshake"
        lc = hook_env.conn.execute("SELECT body FROM outbound_jobs WHERE kind='lifecycle_notice'").fetchone()
        assert lc["body"] == texts.LC_BOUND and "静默模式时除外" in lc["body"]


# --------------------------------------------------------------------------- listener
def _compose(chat_id):
    d = {"delivery_seq": 7, "message_id": chat_id + ":1.1",
         "payload_json": json.dumps({"chat_id": chat_id, "text": "hi"})}
    return ListenerCore._compose_line(None, d)


def test_listener_quiet_hint_only_when_quiet(data_dir):
    assert "quiet_hint" not in _compose(CHAT)
    quietmode.set_quiet(CHAT, True)
    line = _compose(CHAT)
    assert line["quiet_hint"] == texts.QUIET_HINT and "sayctl" in line["quiet_hint"]
    assert "quiet_hint" not in _compose("C0OTHER")


# --------------------------------------------------------------------------- bind / status
def test_bind_banner_quiet_variant(env):
    quietmode.set_quiet(CHAT, True)
    res = ctl.bind_prepare(env.conn, env.cfg, env.clock, env.prober, CHAT, "测试频道", "/tmp", CC_PID)
    assert res["banner"] == texts.BIND_BANNER_QUIET and res["quiet"] is True
    assert "quiet off" in res["banner"] and "sayctl" in res["banner"]


def test_bind_banner_normal(env):
    res = ctl.bind_prepare(env.conn, env.cfg, env.clock, env.prober, CHAT, "测试频道", "/tmp", CC_PID)
    assert res["banner"] == texts.BIND_BANNER and res["quiet"] is False


def test_status_reports_quiet_per_binding(env):
    env.make_binding()
    env.make_binding(chat_id="C0OTHER", session_id="sess-2", cc_pid=CC_PID + 1)
    quietmode.set_quiet(CHAT, True)
    rep = ctl.status_report(env.conn, env.cfg, env.clock)
    by_chat = {b["chat_id"]: b["quiet"] for b in rep["bindings"]}
    assert by_chat == {CHAT: True, "C0OTHER": False}


# --------------------------------------------------------------------------- bridgectl quiet
@pytest.fixture
def bridgectl(env, monkeypatch):
    mod = _load_bin("bridgectl")
    monkeypatch.setattr(mod, "open_db", lambda: env.conn)
    return mod


def _run_quiet(mod, action, capsys):
    with pytest.raises(SystemExit) as ei:
        mod.cmd_quiet(types.SimpleNamespace(action=action))
    return json.loads(capsys.readouterr().out), ei.value.code


def test_bridgectl_quiet_on_status_off(bridgectl, env, monkeypatch, capsys):
    env.make_binding()
    row = env.conn.execute("SELECT * FROM bindings").fetchone()
    monkeypatch.setattr(bridgectl.ctl, "resolve_instance_binding", lambda conn, prober, pid: row)
    obj, code = _run_quiet(bridgectl, "on", capsys)
    assert code == 0 and obj["quiet"] is True and obj["chat_id"] == CHAT and obj["note"] == texts.QUIET_ON_NOTE
    obj, code = _run_quiet(bridgectl, "status", capsys)
    assert obj["quiet"] is True and "note" not in obj
    obj, code = _run_quiet(bridgectl, "off", capsys)
    assert obj["quiet"] is False and obj["note"] == texts.QUIET_OFF_NOTE
    assert quietmode.load_chat_ids() == []


def test_bridgectl_quiet_without_binding(bridgectl, monkeypatch, capsys):
    monkeypatch.setattr(bridgectl.ctl, "resolve_instance_binding", lambda conn, prober, pid: None)
    obj, code = _run_quiet(bridgectl, "on", capsys)
    assert code == 4 and obj["ok"] is False
    assert quietmode.load_chat_ids() == []


# --------------------------------------------------------------------------- op_for
def test_op_for_session_turn_thread_from_reply_to(cfg):
    from lib import outbound
    view = {"kind": "session_turn", "chat_id": CHAT, "reply_to": "1700000000.000100", "op_method": None,
            "op_target": None, "op_thread_ts": None, "op_payload_kind": None, "card_message_id": None}
    assert outbound.op_for(view, cfg)[:3] == (PM, CHAT, "1700000000.000100")
    assert outbound.op_for(dict(view, reply_to=None), cfg)[:3] == (PM, CHAT, None)


# --------------------------------------------------------------------------- say
@pytest.fixture
def say_env(env):
    env.bid = env.make_binding()
    return env


def _say(env, text, *, thread=None, wait_s=5, session="sess-1", daemon=True, gap=C.POST_MIN_INTERVAL_MS):
    """sleep 回调 = 模拟 daemon 跑一轮出站 tick(daemon=False 则什么都不做,只走时间)。"""
    def sleep(_s):
        if daemon:
            env.outbound.tick()
        env.clock.tick(gap)
    environ = {} if session is None else {"CLAUDE_CODE_SESSION_ID": session}
    return say.run_say(text=text, thread_message_id=thread, environ=environ, prober=env.prober,
                       start_pid=CC_PID, clock=env.clock, sleep=sleep, wait_s=wait_s)


def _say_jobs(env):
    return env.conn.execute(
        "SELECT * FROM outbound_jobs WHERE idempotency_key LIKE 'say:%' ORDER BY chunk_index").fetchall()


def _inbox(env, message_id, reply_thread_ts, chat_id=CHAT):
    env.conn.execute(
        "INSERT INTO inbox(event_id,message_id,chat_id,sender_user_id,reply_thread_ts,snapshot_json,state) "
        "VALUES(?,?,?,?,?,?,'enqueued')",
        ("Ev" + message_id, message_id, chat_id, "U0OWNER", reply_thread_ts, "{}"))


class TestSay:
    def test_top_level_sent(self, say_env):
        say_env.client.on(PM, lambda m, p: posted(channel=p["channel"], ts="1700000001.000100"))
        obj, code = _say(say_env, "  收到,马上看  ")
        assert code == 0 and obj["sent"] is True and obj["thread_ts"] is None
        assert obj["message_ids"] == [CHAT + ":1700000001.000100"]
        (params,) = say_env.client.calls_for(PM)
        assert params["channel"] == CHAT and "thread_ts" not in params
        assert params["markdown_text"] == "收到,马上看"          # 去两端空白,不带页脚
        assert params["metadata"]["event_payload"]["job_id"] == _say_jobs(say_env)[0]["job_id"]
        j = _say_jobs(say_env)[0]
        assert j["kind"] == "session_turn" and j["binding_id"] == say_env.bid and j["reply_to"] is None

    def test_thread_reply_uses_message_thread(self, say_env):
        _inbox(say_env, CHAT + ":1700000005.000200", "1700000001.000100")   # 线程里的一条回复
        say_env.client.on(PM, lambda m, p: posted(channel=p["channel"]))
        obj, code = _say(say_env, "线程里回复", thread=CHAT + ":1700000005.000200")
        assert code == 0 and obj["sent"] is True and obj["thread_ts"] == "1700000001.000100"
        (params,) = say_env.client.calls_for(PM)
        assert params["thread_ts"] == "1700000001.000100"
        assert _say_jobs(say_env)[0]["op_thread_ts"] == "1700000001.000100"

    def test_thread_message_must_be_in_bound_chat(self, say_env):
        _inbox(say_env, "C0OTHER:1.1", "1.1", chat_id="C0OTHER")
        for mid in ("C0OTHER:1.1", CHAT + ":9.9"):
            obj, code = _say(say_env, "x", thread=mid)
            assert code == 3 and obj["reason"] == "unknown-message"
        assert _say_jobs(say_env) == []

    def test_long_text_chunked_in_order(self, say_env, monkeypatch):
        monkeypatch.setattr(C, "CHUNK_LIMIT", 10)
        say_env.client.on(PM, lambda m, p: posted(channel=p["channel"]))
        obj, code = _say(say_env, "a" * 25)
        assert code == 0 and obj["sent"] is True and obj["chunks"] == 3
        assert [p["markdown_text"] for p in say_env.client.calls_for(PM)] == ["a" * 10, "a" * 10, "a" * 5]

    def test_queued_when_daemon_not_running(self, say_env):
        obj, code = _say(say_env, "hello", daemon=False, wait_s=1)
        assert code == 0 and obj["sent"] == "queued" and obj["states"] == ["pending"]
        assert say_env.client.calls == []
        say_env.client.on(PM, lambda m, p: posted(channel=p["channel"]))
        say_env.outbound.tick()                                   # daemon 回来后照发
        assert _say_jobs(say_env)[0]["state"] == "sent"

    def test_wait_zero_returns_after_enqueue(self, say_env):
        obj, code = _say(say_env, "hello", wait_s=0)
        assert obj["sent"] == "queued" and len(_say_jobs(say_env)) == 1

    def test_permanent_failure_is_sent_false(self, say_env):
        say_env.client.on(PM, lambda m, p: err("not_in_channel"))
        obj, code = _say(say_env, "hello")
        assert code == 4 and obj["sent"] is False and obj["partial"] is False

    def test_unconfirmed_is_unknown(self, say_env):
        say_env.client.on(PM, lambda m, p: timeout())
        say_env.client.on("conversations.history", lambda m, p: err("missing_scope"))
        obj, code = _say(say_env, "hello", wait_s=600, gap=30_000)
        assert code == 5 and obj["sent"] == "unknown"
        assert len(say_env.client.calls_for(PM)) == 1              # 不盲重发

    def test_binding_ended_before_send_is_cancelled(self, say_env):
        def sleep_unbind(_s):
            say_env.conn.execute("UPDATE bindings SET status='closed', close_reason='user_unbind'")
            say_env.outbound.tick()
            say_env.clock.tick(1000)
        obj, code = say.run_say(text="hello", thread_message_id=None,
                                environ={"CLAUDE_CODE_SESSION_ID": "sess-1"}, prober=say_env.prober,
                                start_pid=CC_PID, clock=say_env.clock, sleep=sleep_unbind, wait_s=5)
        assert code == 4 and obj["sent"] is False
        assert say_env.client.calls == []

    @pytest.mark.parametrize("text,reason,code", [
        ("", "empty-message", 0),
        ("   \n ", "empty-message", 0),
        ("hi <!channel>", "invalid-mention", 3),
        ("a\x00b", "invalid-input", 3),
        ("bad \ud800 surrogate", "invalid-input", 3),
        ("echo %sabc]" % C.MARKER_PREFIX, "invalid-input", 3),
    ])
    def test_input_rejected_before_enqueue(self, say_env, text, reason, code):
        obj, c = _say(say_env, text)
        assert (obj["reason"], c, obj["sent"]) == (reason, code, False)
        assert _say_jobs(say_env) == []

    def test_session_and_binding_gates(self, say_env):
        obj, code = _say(say_env, "x", session=None)
        assert (obj["reason"], code) == ("session-unresolved", 3)
        obj, code = _say(say_env, "x", session="sess-other")
        assert (obj["reason"], code) == ("not-bound", 0)
        say_env.conn.execute("UPDATE bindings SET status='closed', close_reason='user_unbind'")
        obj, code = _say(say_env, "x")
        assert (obj["reason"], code) == ("not-bound", 0)
        assert _say_jobs(say_env) == []

    def test_instance_mismatch_not_bound(self, say_env):
        say_env.conn.execute("UPDATE bindings SET cc_start='Wed Jan  1 00:00:00 2025'")
        obj, code = _say(say_env, "x")
        assert (obj["reason"], code) == ("not-bound", 0)

    def test_sayctl_reads_stdin_and_passes_args(self, monkeypatch, capsys):
        mod = _load_bin("sayctl")
        seen = {}

        def fake_run_say(**kw):
            seen.update(kw)
            return {"ok": True, "sent": True}, 0
        monkeypatch.setattr(mod, "run_say", fake_run_say)
        monkeypatch.setattr("sys.argv", ["sayctl", "--thread", CHAT + ":1.1", "--wait", "3"])
        monkeypatch.setattr("sys.stdin", types.SimpleNamespace(buffer=io.BytesIO("含 `反引号` 与 $HOME".encode())))
        with pytest.raises(SystemExit) as ei:
            mod.main()
        assert ei.value.code == 0 and json.loads(capsys.readouterr().out)["sent"] is True
        assert seen["text"] == "含 `反引号` 与 $HOME" and seen["thread_message_id"] == CHAT + ":1.1"
        assert seen["wait_s"] == 3


# --------------------------------------------------------------------------- 文档契约
def test_docs_cover_quiet_and_sayctl():
    skill = (ROOT / "skills" / "bridge" / "SKILL.md").read_text()
    for s in ("## 静默模式", "bridgectl.py\" quiet on", "sayctl.py", "--thread", "quiet_hint", "sender_is_owner=true"):
        assert s in skill, s
    readme = (ROOT / "README.md").read_text()
    assert "quiet.json" in readme and "sayctl" in readme
