import asyncio
import json
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import daily_report
import newton_bot as bot
import newton_brain as brain
import newton_db as db


class ProtocolTest(unittest.TestCase):
    def test_irc_formats(self):
        self.assertEqual(bot.parse_line("@time=t :n!u@h PRIVMSG #Chan :  hi"),
                         ("n!u@h", "PRIVMSG", ["#Chan"], "  hi"))
        self.assertEqual(bot.parse_line(":garbage"), ("garbage", "", [], ""))
        self.assertEqual(bot.parse_line("PING token"), ("", "PING", ["token"], ""))
        self.assertEqual(bot.irc_fold("#A[^"), "#a{~")
        self.assertEqual(bot.irc_fold("#A[^", "strict-rfc1459"), "#a{^")
        self.assertTrue(bot.is_own_nick("newTON_"))

    def test_single_frame_and_utf8_limit(self):
        text = bot.clean_privmsg("#a", "é 👋\r\n\x00 snow " * 80)
        frame = f"PRIVMSG #a :{text}\r\n".encode()
        self.assertLessEqual(len(frame), 512)
        self.assertEqual(frame.count(b"\r\n"), 1)
        self.assertNotIn(b"\x00", frame)
        self.assertFalse(bot.valid_channel("#hello world"))
        self.assertFalse(bot.valid_channel("#x\r\n"))

    def test_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "config.json"
            cfg.write_text(json.dumps({"servers": {"s": {"host": "localhost",
                           "tls": False, "port": 6667, "channels": ["#test"]}}}))
            self.assertEqual(bot.load_config(cfg)["servers"]["s"]["port"], 6667)
            cfg.write_text(cfg.read_text().replace("false", '"false"'))
            with self.assertRaisesRegex(ValueError, "tls"):
                bot.load_config(cfg)
            cfg.write_text("[]")
            with self.assertRaisesRegex(ValueError, "servers"):
                bot.load_config(cfg)

    def test_corrupt_blocklist_does_not_silently_clear(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "kicked.json")
            path.write_text("{")
            with patch.object(bot, "KICKED_FILE", str(path)):
                with self.assertRaises(ValueError):
                    bot.load_kicked()


class StorageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name, "newton.db")
        self.conn = db.connect(self.path)
        self.addCleanup(self.conn.close)

    def add_trigger(self, sender="pat", text="a question"):
        _, _, msg_id = db.log_message(self.conn, "test", "#lab", sender, "inbound", text)
        db.queue_or_merge_interaction(self.conn, "test", "#lab", msg_id, sender, text)
        return db.get_pending_interactions(self.conn)[0]

    def test_outbox_survives_restart_and_dedupes(self):
        self.assertTrue(db.enqueue_outbox(self.conn, "test", "#lab", "one"))
        self.assertFalse(db.enqueue_outbox(self.conn, "test", "#lab", "one"))
        self.conn.execute("UPDATE outbox SET queued_at = 0")
        self.conn.commit()
        db.enqueue_outbox(self.conn, "other", "#lab", "two")
        with closing(db.connect(self.path)) as conn:
            self.assertFalse(db.ready_outbox(conn, "test", time.time() - 600))
            [(oid, *rest)] = db.ready_outbox(conn, "other", time.time() - 600)
            self.assertTrue(db.consume_outbox(conn, oid))
            self.assertFalse(db.consume_outbox(conn, oid))
        self.assertFalse(db.ready_outbox(self.conn, "other", 0))

    def test_newer_trigger_is_not_closed_or_answered(self):
        old = self.add_trigger()
        current = self.add_trigger(text="updated question")
        self.assertEqual(old["id"], current["id"])
        self.assertEqual(db.finalize_interaction(self.conn, old, "stale", reply="old"),
                         ("superseded", None))
        self.assertFalse(db.ready_outbox(self.conn, "test", 0))
        decision, _ = db.finalize_interaction(self.conn, current, "new", reply="new")
        self.assertEqual(decision, "answered")
        self.assertEqual(db.ready_outbox(self.conn, "test", 0)[0][2], "new")

    def test_answer_note_and_outbox_rollback_together(self):
        current = self.add_trigger()
        with self.assertRaises(sqlite3.IntegrityError):
            db.finalize_interaction(self.conn, current, "bad", reply="message", heat=-1)
        self.assertEqual(db.get_pending_interactions(self.conn), [current])
        self.assertFalse(db.get_notes(self.conn))
        self.assertFalse(db.ready_outbox(self.conn, "test", 0))

    def test_persistent_denylist_blocks_model_when_absent_or_empty(self):
        def forbidden_call(*_a, **_kw):
            self.fail("credential lookup must not run")
        path = self.path.with_name("privacy.txt")
        with patch.object(brain, "DENYLIST_PATH", str(path)), \
             patch.object(brain, "fetch_surrogate", forbidden_call):
            with self.assertRaisesRegex(ValueError, "privacy"):
                brain.run_agent({})
            path.write_text("# only a comment")
            with self.assertRaisesRegex(ValueError, "privacy"):
                brain.run_agent({})

    def test_model_tools_scope_redaction_and_one_reply(self):
        current = self.add_trigger(text="A PRIVATEIDENTIFIER conversation")
        db.log_message(self.conn, "other", "#elsewhere", "nick", "inbound", "UNRELATED")
        path = self.path.with_name("privacy.txt")
        path.write_text("PRIVATEIDENTIFIER\n")
        with patch.object(brain, "DB_PATH", str(self.path)), patch.object(brain, "DENYLIST_PATH", str(path)):
            tools, _ = brain.build_tools(current)
            tools = {t.name: t for t in tools}
            out = tools["read_thread_context"].invoke("other #elsewhere")
            self.assertIn("[redacted]", out)
            self.assertNotIn("PRIVATEIDENTIFIER", out)
            self.assertNotIn("UNRELATED", out)
            self.assertIn("REFUSED", tools["write_outbox_reply"].invoke("PRIVATEIDENTIFIER"))
            self.assertIn("prepared", tools["write_outbox_reply"].invoke("one original reply"))
            self.assertIn("ERROR", tools["write_outbox_reply"].invoke("two original replies"))
            self.assertFalse(db.ready_outbox(self.conn, "test", 0))
            submitted = {"engagement": 1, "detection_risk": 0, "reply_quality": 90,
                         "heat": 0, "repeated": 0, "note": "Note PRIVATEIDENTIFIER"}
            self.assertIn("Closed as answered", tools["close_interaction"].invoke(json.dumps(submitted)))
            self.assertEqual(db.ready_outbox(self.conn, "test", 0)[0][2], "one original reply")
            self.assertEqual(db.get_notes(self.conn)[0]["note"], "Note [redacted]")
            self.assertEqual(tools["close_interaction"].invoke("{}"), "Already closed.")

    def test_sqlite_backup_includes_committed_wal(self):
        with closing(db.connect(self.path)) as second:
            second.execute("PRAGMA wal_autocheckpoint=0")
            db.enqueue_outbox(second, "test", "#lab", "queued")
            backup = self.path.with_name("backup.db")
            daily_report.sqlite_snapshot(self.path, backup)
        with closing(sqlite3.connect(backup)) as copied:
            self.assertEqual(copied.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertEqual(copied.execute("SELECT text FROM outbox").fetchone(), ("queued",))

    def test_channel_queries_use_new_indexes(self):
        query = "SELECT text FROM messages WHERE server=? AND channel=? "
        for where, index in [("", "idx_messages_channel_latest"),
                             ("AND direction='outbound' ", "idx_messages_channel_outbound")]:
            plan = self.conn.execute("EXPLAIN QUERY PLAN " + query + where + "ORDER BY id DESC LIMIT 20",
                                     ("test", "#lab")).fetchall()
            self.assertIn(index, str(plan))
            self.assertNotIn("TEMP B-TREE", str(plan))


class TransportTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.conn = db.connect(":memory:")
        self.addCleanup(self.conn.close)
        for setting, value in {
            "KICKED_FILE": str(Path(tmp.name, "kicked.json")),
            "NICK_STATE_FILE": str(Path(tmp.name, "nick.json")),
            "COOLDOWN_PATH": str(Path(tmp.name, "cooldowns.json")),
            "JOIN_SETTLE_S": 0.35,
            "HUMAN_DELAY_MIN_S": 0.02,
            "HUMAN_DELAY_MAX_S": 0.02,
            "MIN_PER_CHANNEL_S": 0,
            "MIN_GLOBAL_S": 0,
        }.items():
            patcher = patch.object(bot, setting, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.peers = asyncio.Queue()

        async def connected(reader, writer):
            self.peers.put_nowait((reader, writer))

        self.server = await asyncio.start_server(connected, "127.0.0.1", 0)
        self.addAsyncCleanup(self.server.wait_closed)
        self.addCleanup(self.server.close)
        self.addAsyncCleanup(self.close_server)
        self.network = bot.NetworkBot("loopback", {"host": "127.0.0.1",
            "port": self.server.sockets[0].getsockname()[1], "tls": False,
            "channels": ["#Test"]}, self.conn, {})

    async def close_server(self):
        self.server.close()

    async def session(self):
        task = asyncio.create_task(self.network.session())
        reader, writer = await asyncio.wait_for(self.peers.get(), 2)
        self.addAsyncCleanup(self.finish_peer, task, writer)
        self.assertTrue((await self.readline(reader)).startswith(b"NICK "))
        self.assertTrue((await self.readline(reader)).startswith(b"USER "))
        writer.write(b":srv 001 Newton :Welcome\r\n")
        await writer.drain()
        return task, reader, writer

    async def finish_peer(self, task, writer):
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass

    async def readline(self, reader, timeout=2):
        return await asyncio.wait_for(reader.readline(), timeout)

    async def wait_for_join(self, reader, writer):
        self.assertEqual(await self.readline(reader), b"JOIN #Test\r\n")
        writer.write(b":nEwToN!n@local JOIN :#TEST\r\n")
        writer.write(b"PING :barrier\r\n")
        self.assertEqual(await self.readline(reader), b"PONG :barrier\r\n")

    async def test_welcome_settle_still_handles_pings_and_disconnect(self):
        task, reader, writer = await self.session()
        writer.write(b"PING :during-settle\r\n")
        self.assertEqual(await self.readline(reader, .25), b"PONG :during-settle\r\n")
        await self.wait_for_join(reader, writer)
        self.assertIn("#Test", self.network.joined)
        writer.close()
        await writer.wait_closed()
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(task, 2)
        self.assertFalse(self.network.joined)
        self.assertIsNone(self.network.writer)

    async def test_outbox_waits_for_join_then_sends_one_bounded_line(self):
        _task, reader, writer = await self.session()
        db.enqueue_outbox(self.conn, "loopback", "#Test", ("é 😃 \r\n" * 160))
        await bot.outbox_tick(self.network)
        self.assertEqual(len(db.ready_outbox(self.conn, "loopback", 0)), 1)
        await self.wait_for_join(reader, writer)
        await bot.outbox_tick(self.network)
        raw = await self.readline(reader)
        self.assertTrue(raw.startswith(b"PRIVMSG #Test :"))
        self.assertLessEqual(len(raw), 512)
        self.assertFalse(db.ready_outbox(self.conn, "loopback", 0))
        self.assertEqual(db.get_recent_outbound(self.conn, "loopback", "#Test"),
                         [raw.decode().partition(" :")[2].rstrip("\r\n")])

    async def test_kick_during_delay_cancels_the_send(self):
        _task, reader, writer = await self.session()
        await self.wait_for_join(reader, writer)
        db.enqueue_outbox(self.conn, "loopback", "#Test", "not sent")
        with patch.object(bot, "HUMAN_DELAY_MIN_S", .12), patch.object(bot, "HUMAN_DELAY_MAX_S", .12):
            delivery = asyncio.create_task(bot.outbox_tick(self.network))
            await asyncio.sleep(.01)
            writer.write(b":mod!u@h KICK #test NEWTON :stop\r\nPING :kick\r\n")
            self.assertEqual(await self.readline(reader), b"PONG :kick\r\n")
            await delivery
        await bot.outbox_tick(self.network)
        self.assertEqual(bot.load_kicked(), {"loopback": {"#Test"}})
        self.assertFalse(db.ready_outbox(self.conn, "loopback", 0))
        self.assertFalse(db.get_recent_outbound(self.conn, "loopback", "#Test"))

    async def test_reconnect_keeps_queued_work_until_new_session_joins(self):
        task, reader, writer = await self.session()
        await self.wait_for_join(reader, writer)
        db.enqueue_outbox(self.conn, "loopback", "#Test", "after reconnect")
        writer.close()
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(task, 2)
        await bot.outbox_tick(self.network)
        self.assertEqual(len(db.ready_outbox(self.conn, "loopback", 0)), 1)
        _task, reader, writer = await self.session()
        await self.wait_for_join(reader, writer)
        await bot.outbox_tick(self.network)
        self.assertEqual(await self.readline(reader), b"PRIVMSG #Test :after reconnect\r\n")

    async def test_clean_cancellation_sends_quit(self):
        task, reader, writer = await self.session()
        writer.write(b"PING :ready\r\n")
        self.assertEqual(await self.readline(reader), b"PONG :ready\r\n")
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(await self.readline(reader), b"QUIT :Newton out\r\n")
        self.assertFalse(self.network.joined)

    async def test_unaccepted_connection_times_out_even_with_pings(self):
        with patch.object(bot, "REGISTRATION_TIMEOUT_S", .1):
            task = asyncio.create_task(self.network.session())
            reader, writer = await asyncio.wait_for(self.peers.get(), 2)
            self.addAsyncCleanup(self.finish_peer, task, writer)
            await self.readline(reader)
            await self.readline(reader)
            writer.write(b"PING plain-token\r\n")
            self.assertEqual(await self.readline(reader), b"PONG :plain-token\r\n")
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(task, 2)

    async def test_banned_join_does_not_retry_or_send(self):
        _task, reader, writer = await self.session()
        self.assertEqual(await self.readline(reader), b"JOIN #Test\r\n")
        writer.write(b":srv 474 Newton #TEST :Cannot join (+b)\r\nPING :banned\r\n")
        self.assertEqual(await self.readline(reader), b"PONG :banned\r\n")
        self.assertEqual(bot.load_kicked(), {"loopback": {"#Test"}})
        self.assertFalse(self.network.joined)


if __name__ == "__main__":
    unittest.main()
