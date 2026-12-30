"""End-to-end synthetic SQLCipher tests for Sightglass v2 tranches V2-M0, V2-M1, and V2-M2."""

from __future__ import annotations

import hashlib
import importlib
import io
import json
import os
import plistlib
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import wave
from pathlib import Path
from typing import Any

import zstandard

from sightglass.v2.cli import run_cli
from sightglass.v2.config import V2Home, atomic_write_private
from sightglass.v2.errors import V2Error
from sightglass.v2.ids import chat_id_for, encode_msg_id
from sightglass.v2.snapshot import SnapshotPublisher, get_apfs_clone_id
from sightglass.v2.steward import StewardService
from tests.v2_fixtures import (
    SYNTHETIC_IMAGE_KEY,
    _pdf_bytes,
    _png_bytes,
    _v2_image_bytes,
)


def _sqlcipher() -> Any:
    try:
        return importlib.import_module("sqlcipher3.dbapi2")
    except ImportError as exc:
        raise unittest.SkipTest("sqlcipher3 is not installed") from exc


def _table_for(username: str) -> str:
    return "Msg_" + hashlib.md5(username.encode("utf-8")).hexdigest()


def _create_msg_table(conn: Any, username: str) -> str:
    tbl = _table_for(username)
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS [{tbl}](
            local_id INTEGER,
            server_id INTEGER,
            local_type INTEGER,
            sort_seq INTEGER,
            real_sender_id INTEGER,
            create_time INTEGER,
            status INTEGER,
            message_content BLOB,
            WCDB_CT_message_content INTEGER,
            packed_info_data BLOB
        )
        """
    )
    return tbl


def _encode_varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _packed_stem_blob(stem: str) -> bytes:
    raw = stem.encode("ascii")
    return b"\x0a" + _encode_varint(len(raw)) + raw


class SightglassV2TranchesTests(unittest.TestCase):
    def setUp(self) -> None:
        _sqlcipher()
        self.temp = tempfile.TemporaryDirectory(prefix="sg-")
        self.root = Path(self.temp.name)
        self.account_dir = self.root / "xwechat_files" / "synthetic_acct"
        self.source_root = self.account_dir / "db_storage"
        for rel in ("contact", "session", "message"):
            (self.source_root / rel).mkdir(parents=True)
        self.home = V2Home(self.root / "home")
        self.home.ensure_private_dirs()
        self.client_home = self.root / "cli_home"
        self.client_home.mkdir(mode=0o700)
        self.sandbox_dir = self.root / "sandbox"
        self.sandbox_dir.mkdir(mode=0o700)
        self.plist_path = self.root / "WeChatInfo.plist"
        with self.plist_path.open("wb") as fh:
            plistlib.dump(
                {
                    "CFBundleIdentifier": "com.tencent.xinWeChat",
                    "CFBundleShortVersionString": "4.9.99",
                    "CFBundleVersion": "999999",
                },
                fh,
            )

        self.keys = {
            "contact/contact.db": "11" * 32,
            "session/session.db": "22" * 32,
            "message/message_0.db": "33" * 32,
            "message/message_1.db": "44" * 32,
            "message/message_resource.db": "55" * 32,
            "message/media_0.db": "66" * 32,
        }
        self.peer_a = "wxid_peer_alpha"
        self.peer_b = "wxid_peer_beta"
        self.group_id = "10001@chatroom"
        self.member_x = "wxid_member_x"
        self.base_ts = 1_735_000_000
        self.image_stem = "aabbccddeeff00112233445566778899"
        self.pdf_bytes = _pdf_bytes(("Sightglass v2 synthetic PDF page one",))
        self.pdf_md5 = hashlib.md5(self.pdf_bytes).hexdigest()
        self.gb_text = "中文GB18030附件内容校验".encode("gb18030")
        self.gb_md5 = hashlib.md5(self.gb_text).hexdigest()
        self.voice_silk: bytes | None = None
        self.voice_expected_text = "Hello, this is a local transcription check."
        self._wal_holder: Any = None
        self._build_fixture()
        self._write_keys_and_config()

    def tearDown(self) -> None:
        if self._wal_holder is not None:
            try:
                self._wal_holder.close()
            except Exception:
                pass
            self._wal_holder = None
        self.temp.cleanup()

    def _open_rw(self, relative: str) -> Any:
        sqlite = _sqlcipher()
        path = self.source_root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite.connect(path)
        conn.execute(f'''PRAGMA key = "x'{self.keys[relative]}'"''')
        return conn

    def _write_keys_and_config(self) -> None:
        payload = {
            "databases": {k: {"enc_key": v} for k, v in self.keys.items()},
            "image_aes_key": SYNTHETIC_IMAGE_KEY.hex(),
            "image_xor_key": 0x88,
        }
        atomic_write_private(self.home.keys_path, json.dumps(payload).encode("utf-8"), 0o600)
        cfg = {
            "source_root": str(self.source_root),
            "timezone": "Asia/Shanghai",
            "profiles": {
                "restricted": {
                    "mode": "allowlist",
                    "allow_chats": [self.peer_a],
                    "allow_raw_urls": False,
                    "max_limit": 10,
                }
            },
        }
        atomic_write_private(self.home.config_path, json.dumps(cfg).encode("utf-8"), 0o600)

    def _build_fixture(self) -> None:
        # Contact DB with homonyms ("张伟" x2).
        c = self._open_rw("contact/contact.db")
        try:
            c.execute("CREATE TABLE contact(username TEXT, nick_name TEXT, remark TEXT)")
            c.executemany(
                "INSERT INTO contact VALUES (?, ?, ?)",
                [
                    (self.peer_a, "张伟", ""),
                    (self.peer_b, "张伟", ""),
                    (self.member_x, "示例乙", "友人乙"),
                    (self.group_id, "读书群", ""),
                ],
            )
            c.commit()
        finally:
            c.close()

        # Session DB with real chats + UI container lacking Msg_* table.
        s = self._open_rw("session/session.db")
        try:
            s.execute(
                "CREATE TABLE SessionTable("
                "username TEXT, unread_count INTEGER, last_timestamp INTEGER)"
            )
            s.executemany(
                "INSERT INTO SessionTable VALUES (?, ?, ?)",
                [
                    (self.peer_a, 1, self.base_ts + 40),
                    (self.peer_b, 0, self.base_ts + 5),
                    (self.group_id, 2, self.base_ts + 50),
                    ("brandsessionholder", 5, self.base_ts + 99),
                ],
            )
            s.commit()
        finally:
            s.close()

        # Message shard 0 (with WAL mode enabled so -wal frames exist!).
        m0 = self._open_rw("message/message_0.db")
        try:
            m0.execute("PRAGMA journal_mode = WAL")
            m0.execute("PRAGMA wal_autocheckpoint = 0")
            m0.execute("CREATE TABLE Name2Id(user_name TEXT)")
            m0.execute("INSERT INTO Name2Id(rowid, user_name) VALUES (1, ?)", (self.peer_a,))
            m0.execute("INSERT INTO Name2Id(rowid, user_name) VALUES (2, ?)", (self.member_x,))

            ta = _create_msg_table(m0, self.peer_a)
            m0.executemany(
                f"INSERT INTO [{ta}] VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    # Peer row with status=3 MUST attribute to peer_a (v6.r2 rule)!
                    (
                        1,
                        101,
                        1,
                        1,
                        1,
                        self.base_ts + 1,
                        3,
                        " peer-with-status-3 https://u:pw@example.org:8080/p?tok=1#f",
                        0,
                        None,
                    ),
                    # Outgoing row without peer mapping -> self.
                    (2, 102, 1, 2, 0, self.base_ts + 2, 3, "我自己发的消息", 0, None),
                    # Unmapped nonzero real_sender_id -> unresolved (must NOT become self!).
                    (3, 103, 1, 3, 99, self.base_ts + 3, 3, "神秘来源消息", 0, None),
                    # Same-second tie-break pair (sort_seq 10 here, 5 in shard 1).
                    (4, 104, 1, 10, 1, self.base_ts + 10, 0, "同秒较晚", 0, None),
                    # Quote reply referencing server_id=101.
                    (
                        5,
                        105,
                        49,
                        1,
                        1,
                        self.base_ts + 20,
                        0,
                        "<msg><appmsg><type>57</type><title>回复你的链接</title>"
                        "<refermsg><svrid>101</svrid><displayname>张伟</displayname>"
                        "<content>https://u:pw@example.org/p?tok=1</content></refermsg></appmsg></msg>",
                        0,
                        None,
                    ),
                    # V2 .dat encrypted image message.
                    (
                        6,
                        106,
                        3,
                        1,
                        1,
                        self.base_ts + 25,
                        0,
                        '<msg><img hdlength="0" length="0" '
                        'md5="11111111111111111111111111111111"/></msg>',
                        0,
                        None,
                    ),
                    # PDF file message.
                    (
                        7,
                        107,
                        49,
                        1,
                        1,
                        self.base_ts + 30,
                        0,
                        f"<msg><appmsg><type>6</type><title>notes.pdf</title>"
                        f"<md5>{self.pdf_md5}</md5>"
                        f"<appattach><totallen>{len(self.pdf_bytes)}</totallen><fileext>pdf</fileext></appattach>"
                        "</appmsg></msg>",
                        0,
                        None,
                    ),
                    # GB18030 text file message.
                    (
                        8,
                        108,
                        49,
                        1,
                        1,
                        self.base_ts + 35,
                        0,
                        f"<msg><appmsg><type>6</type><title>memo.txt</title>"
                        f"<md5>{self.gb_md5}</md5>"
                        f"<appattach><totallen>{len(self.gb_text)}</totallen><fileext>txt</fileext></appattach>"
                        "</appmsg></msg>",
                        0,
                        None,
                    ),
                    # Voice message (real SILK inserted later if say+pysilk available).
                    (
                        9,
                        109,
                        34,
                        1,
                        1,
                        self.base_ts + 40,
                        0,
                        '<msg><voicemsg voicelength="1800"/></msg>',
                        0,
                        None,
                    ),
                ],
            )
            tb = _create_msg_table(m0, self.peer_b)
            m0.execute(
                f"INSERT INTO [{tb}] VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (1, 201, 1, 1, 0, self.base_ts + 5, 0, "另一个张伟的消息", 0, None),
            )
            tg = _create_msg_table(m0, self.group_id)
            rec_xml = (
                '<recordinfo><datalist count="2">'
                '<dataitem datatype="1"><sourcename>友人乙</sourcename>'
                "<sourcetime>12:00</sourcetime>"
                "<datadesc>转发里看 https://a:b@ex.com:88/doc?s=1#x</datadesc></dataitem>"
                '<dataitem datatype="1"><sourcename>友人甲</sourcename>'
                "<sourcetime>12:01</sourcetime>"
                "<datadesc>收到</datadesc></dataitem>"
                "</datalist></recordinfo>"
            )
            z_msg = zstandard.ZstdCompressor().compress(
                f"{self.member_x}:\n群里的压缩消息".encode()
            )
            m0.executemany(
                f"INSERT INTO [{tg}] VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (1, 301, 1, 1, 2, self.base_ts + 12, 3, z_msg, 4, None),
                    (
                        2,
                        302,
                        49,
                        2,
                        2,
                        self.base_ts + 50,
                        0,
                        f"{self.member_x}:\n<msg><appmsg><type>19</type><title>群聊合并记录</title>"
                        f"<recorditem><![CDATA[{rec_xml}]]></recorditem></appmsg></msg>",
                        0,
                        None,
                    ),
                ],
            )
            m0.commit()
            # Keep an uncheckpointed WAL transaction live so -wal cloning is exercised.
            m0.execute(
                f"INSERT INTO [{ta}] VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (10, 110, 1, 1, 1, self.base_ts + 41, 0, "WAL里的新消息", 0, None),
            )
            m0.commit()
            self._wal_holder = m0
        except BaseException:
            m0.close()
            raise

        # Message shard 1: earlier sort_seq at same create_time + exact duplicate text row.
        m1 = self._open_rw("message/message_1.db")
        try:
            m1.execute("CREATE TABLE Name2Id(user_name TEXT)")
            m1.execute("INSERT INTO Name2Id(rowid, user_name) VALUES (1, ?)", (self.peer_a,))
            ta = _create_msg_table(m1, self.peer_a)
            m1.executemany(
                f"INSERT INTO [{ta}] VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (1, 1040, 1, 5, 1, self.base_ts + 10, 0, "同秒较早", 0, None),
                    (
                        2,
                        101,
                        1,
                        1,
                        1,
                        self.base_ts + 1,
                        3,
                        " peer-with-status-3 https://u:pw@example.org:8080/p?tok=1#f",
                        0,
                        None,
                    ),
                ],
            )
            m1.commit()
        finally:
            m1.close()

        # Auxiliary image mapping DB.
        month = time.strftime("%Y-%m", time.gmtime(self.base_ts))
        # Account for Asia/Shanghai (+8)
        from datetime import UTC, datetime
        from zoneinfo import ZoneInfo

        month = (
            datetime.fromtimestamp(self.base_ts + 25, UTC)
            .astimezone(ZoneInfo("Asia/Shanghai"))
            .strftime("%Y-%m")
        )
        mr = self._open_rw("message/message_resource.db")
        try:
            mr.execute("CREATE TABLE ChatName2Id(user_name TEXT)")
            mr.execute("INSERT INTO ChatName2Id(rowid, user_name) VALUES (1, ?)", (self.peer_a,))
            mr.execute(
                "CREATE TABLE MessageResourceInfo("
                "chat_id INTEGER, message_local_id INTEGER, packed_info BLOB)"
            )
            mr.execute(
                "INSERT INTO MessageResourceInfo VALUES (1, 6, ?)",
                (_packed_stem_blob(self.image_stem),),
            )
            mr.commit()
        finally:
            mr.close()

        # Cold V2 .dat image, PDF, and GB18030 text file on disk.
        chat_md5 = hashlib.md5(self.peer_a.encode("utf-8")).hexdigest()
        img_dir = self.account_dir / "msg" / "attach" / chat_md5 / month / "Img"
        img_dir.mkdir(parents=True, exist_ok=True)
        (img_dir / f"{self.image_stem}_h.dat").write_bytes(_v2_image_bytes(_png_bytes()))

        file_dir = self.account_dir / "msg" / "file" / month
        file_dir.mkdir(parents=True, exist_ok=True)
        (file_dir / "notes.pdf").write_bytes(self.pdf_bytes)
        (file_dir / "memo.txt").write_bytes(self.gb_text)

        # Optional synthetic voice payload via macOS `say` + `pysilk`.
        try:
            import pysilk

            if shutil.which("say") is not None:
                wav_path = self.root / "voice.wav"
                subprocess.run(
                    [
                        "say",
                        "-o",
                        str(wav_path),
                        "--data-format=LEI16@16000",
                        self.voice_expected_text,
                    ],
                    check=True,
                    capture_output=True,
                )
                with wave.open(str(wav_path), "rb") as wf:
                    pcm = wf.readframes(wf.getnframes())
                silk_buf = io.BytesIO()
                pysilk.encode(io.BytesIO(pcm), silk_buf, 16000, 24000, tencent=True)
                self.voice_silk = silk_buf.getvalue()
        except Exception:
            self.voice_silk = None

        media = self._open_rw("message/media_0.db")
        try:
            media.execute("CREATE TABLE Name2Id(user_name TEXT)")
            media.execute("INSERT INTO Name2Id(rowid, user_name) VALUES (1, ?)", (self.peer_a,))
            media.execute(
                "CREATE TABLE VoiceInfo("
                "chat_name_id INTEGER, local_id INTEGER, svr_id INTEGER, "
                "create_time INTEGER, voice_data BLOB)"
            )
            media.execute(
                "INSERT INTO VoiceInfo VALUES (1, 9, 109, ?, ?)",
                (self.base_ts + 40, self.voice_silk or b"\x02#!SILK_V3fake"),
            )
            media.commit()
        finally:
            media.close()

    def _run_json(
        self, home: Path, argv: list[str]
    ) -> tuple[int, list[dict[str, Any]], list[dict[str, Any]]]:
        out, err = io.StringIO(), io.StringIO()
        rc = run_cli(["--home", str(home), *argv], stdout=out, stderr=err)
        rows = [json.loads(line) for line in out.getvalue().splitlines() if line.strip()]
        errs = [json.loads(line) for line in err.getvalue().splitlines() if line.strip()]
        return rc, rows, errs

    def test_m0_plaintext_rejected(self) -> None:
        plain_root = self.root / "plain_src"
        (plain_root / "contact").mkdir(parents=True)
        conn = sqlite3.connect(plain_root / "contact" / "contact.db")
        conn.execute("CREATE TABLE contact(username TEXT)")
        conn.commit()
        conn.close()
        pub = SnapshotPublisher(self.home, plain_root, wechat_plist=self.plist_path)
        with self.assertRaises(V2Error) as caught:
            pub.refresh()
        self.assertEqual(caught.exception.code, "plaintext_source_rejected")

    def test_m0_m1_m2_full_tranche_lifecycle(self) -> None:
        # 1. Publish APFS CoW snapshot and verify ATTR_CMNEXT_CLONEID equality!
        pub = SnapshotPublisher(self.home, self.source_root, wechat_plist=self.plist_path)
        first = pub.refresh()
        self.assertTrue(first["cloned"])
        src_m0 = self.source_root / "message" / "message_0.db"
        snap_m0 = self.home.snapshot_dir / "message" / "message_0.db"
        self.assertEqual(get_apfs_clone_id(src_m0), get_apfs_clone_id(snap_m0))
        self.assertTrue((self.home.snapshot_dir / "message" / "message_0.db-wal").is_file())
        self.assertFalse((self.home.snapshot_dir / "message" / "message_0.db-shm").exists())

        # Unchanged refresh skips cloning.
        second = pub.refresh()
        self.assertFalse(second["cloned"])

        # Add an unkeyed message shard AND an optional unkeyed message_fts.db.
        # Version 4.9.99 stays diagnostic; message_fts.db shows in status() without
        # spamming stderr warnings on ordinary queries; message_2.db warns loudly.
        sqlite = _sqlcipher()
        for rel in ("message/message_2.db", "message/message_fts.db"):
            path = self.source_root / rel
            db = sqlite.connect(path)
            db.execute(f'''PRAGMA key = "x'{"77" * 32}'"''')
            db.execute("CREATE TABLE stub(x INT)")
            db.commit()
            db.close()

        # Start Steward (Mode A keyless broker).
        svc = StewardService(
            self.home,
            source_root=self.source_root,
            wechat_plist=self.plist_path,
            voice_locale="en-US",
        )
        svc.start()
        try:
            sock_link = self.client_home / "query.sock"
            if sock_link.exists() or sock_link.is_symlink():
                sock_link.unlink()
            os.symlink(self.home.socket_path, sock_link)

            # Keyless CLI has ZERO keys.json or db_snapshot in client_home!
            rc, rows, warns = self._run_json(self.client_home, ["status", "--diagnostic"])
            self.assertEqual(rc, 0)
            st = rows[0]
            self.assertTrue(st["broker_online"])
            self.assertEqual(st["wechat_bundle"]["version"], "4.9.99")
            self.assertIn("message/message_0.db", st["verified_shards"])
            self.assertIn("message/message_1.db", st["verified_shards"])
            unreadable_names = {item["shard"] for item in st["unreadable_shards"]}
            self.assertEqual(unreadable_names, {"message/message_2.db", "message/message_fts.db"})
            warned_names = {item["shard"] for item in warns[0]["shards"]}
            self.assertEqual(warned_names, {"message/message_2.db"})
            self.assertEqual(warns[0]["warning"], "unreadable_shards")

            # Sessions excludes SessionTable UI container lacking Msg_*.
            rc, sess, _ = self._run_json(self.client_home, ["sessions"])
            self.assertEqual(rc, 0)
            raw_ids = [r["raw_id"] for r in sess]
            self.assertNotIn("brandsessionholder", raw_ids)
            self.assertIn(self.peer_a, raw_ids)
            self.assertIn(self.group_id, raw_ids)

            # Homonym contacts retained separately; read by ambiguous name fails closed.
            rc, contacts, _ = self._run_json(self.client_home, ["contacts", "--query", "张伟"])
            self.assertEqual(rc, 0)
            self.assertEqual(len(contacts), 2)
            self.assertEqual({c["raw_id"] for c in contacts}, {self.peer_a, self.peer_b})

            rc, _, errs = self._run_json(self.client_home, ["read", "张伟"])
            self.assertNotEqual(rc, 0)
            self.assertEqual(errs[-1]["error"], "chat_ambiguous")

            # Read peer_a: v6.r2 attribution, WAL row, dedupe, tie-break, URL redaction.
            cid_a = chat_id_for(self.peer_a)
            rc, msgs, _ = self._run_json(self.client_home, ["read", cid_a])
            self.assertEqual(rc, 0)
            by_text = {m["text"].strip(): m for m in msgs if m["text"]}
            self.assertIn("WAL里的新消息", by_text)
            peer_row = next(m for m in msgs if "peer-with-status-3" in m["text"])
            self.assertEqual(peer_row["sender_id"], self.peer_a)
            self.assertEqual(peer_row["sender"], "张伟")
            self.assertEqual(peer_row["text"].strip(), "peer-with-status-3 https://example.org/p")
            # Duplicate server_id=101 text row across shard 0 and shard 1 collapsed to 1 row.
            self.assertEqual(sum(1 for m in msgs if "peer-with-status-3" in m["text"]), 1)
            self.assertEqual(by_text["我自己发的消息"]["sender_id"], "self")
            self.assertEqual(by_text["神秘来源消息"]["sender_id"], "unresolved")
            # Same-second ordering: sort_seq=5 (shard 1) before sort_seq=10 (shard 0).
            idx_early = next(i for i, m in enumerate(msgs) if m["text"] == "同秒较早")
            idx_late = next(i for i, m in enumerate(msgs) if m["text"] == "同秒较晚")
            self.assertLess(idx_early, idx_late)
            # Reply metadata preserved & redacted.
            reply_msg = by_text["回复你的链接"]
            self.assertEqual(
                reply_msg["reply_to"]["msg_id"], encode_msg_id(self.peer_a, "s", (101,))
            )
            self.assertEqual(reply_msg["reply_to"]["text"], "https://example.org/p")

            # --around sgmsg_id with --context 1.
            rc, around_rows, _ = self._run_json(
                self.client_home,
                ["read", cid_a, "--around", reply_msg["msg_id"], "--context", "1"],
            )
            self.assertEqual(rc, 0)
            self.assertEqual(len(around_rows), 3)
            self.assertEqual(around_rows[1]["msg_id"], reply_msg["msg_id"])

            # One window edge has a hidden same-second neighbor in the other shard.
            # Only the other edge can use its timestamp as a precise follow-up.
            focus = by_text["神秘来源消息"]
            before = by_text["我自己发的消息"]
            for command in (
                ["read", cid_a, "--around", focus["msg_id"], "--context", "1"],
                ["read", cid_a, "--around", focus["time"], "--context", "1"],
                ["search", focus["text"], "--days", "0", "--mode", "lexical"],
            ):
                rc, results, _ = self._run_json(self.client_home, [*command, "--compact"])
                self.assertEqual(rc, 0)
                left, middle, right = results[0]["messages"]
                self.assertNotIn("msg_id", left)
                self.assertEqual(left["time"], before["time"])
                self.assertEqual(middle["msg_id"], focus["msg_id"])
                self.assertEqual(right["msg_id"], msgs[idx_early]["msg_id"])
                self.assertFalse(any(k.startswith("_") for k in left))
            rc, restored, _ = self._run_json(
                self.client_home, ["read", cid_a, "--around", before["time"], "--compact"]
            )
            self.assertEqual(rc, 0)
            self.assertEqual(restored[0]["messages"][1]["msg_id"], before["msg_id"])

            # --speaker self filter.
            rc, self_rows, _ = self._run_json(
                self.client_home, ["read", cid_a, "--speaker", "self"]
            )
            self.assertEqual(rc, 0)
            self.assertEqual([r["text"] for r in self_rows], ["我自己发的消息"])

            # Group chat: zstd decompression, Name2Id member attribution, forwarded <recordinfo>.
            rc, grp_msgs, _ = self._run_json(self.client_home, ["read", self.group_id])
            self.assertEqual(rc, 0)
            self.assertEqual(grp_msgs[0]["sender_id"], self.member_x)
            self.assertEqual(grp_msgs[0]["sender"], "友人乙")
            self.assertEqual(grp_msgs[0]["text"], "群里的压缩消息")
            self.assertEqual(grp_msgs[1]["kind"], "forwarded_chat")
            self.assertEqual(
                grp_msgs[1]["forwarded_items"][0]["text"], "转发里看 https://ex.com/doc"
            )

            # V2-M3: keyless index + search (--scope all covers direct + group) + read_around.
            rc, idx_out, _ = self._run_json(self.client_home, ["index", "--days", "0"])
            self.assertEqual(rc, 0)
            self.assertGreaterEqual(idx_out[0]["total_windows"], 2)
            rc, srch_out, _ = self._run_json(
                self.client_home,
                ["search", "WAL里的新消息", "--days", "0"],
            )
            self.assertEqual(rc, 0)
            self.assertGreaterEqual(len(srch_out), 1)
            self.assertEqual(srch_out[0]["kind"], "direct")
            self.assertEqual(srch_out[0]["retrieval_mode"], "lexical_only")
            ra = srch_out[0]["read_around"]
            rc, chained, _ = self._run_json(
                self.client_home,
                ["read", ra["chat_id"], "--around", ra["around"], "--context", "2"],
            )
            self.assertEqual(rc, 0)
            self.assertTrue(any(m["text"] == "WAL里的新消息" for m in chained))

            # Restricted caller profile blocks --raw-urls and unauthorized chat.
            rc, _, errs = self._run_json(
                self.client_home, ["--profile", "restricted", "read", cid_a, "--raw-urls"]
            )
            self.assertNotEqual(rc, 0)
            self.assertEqual(errs[-1]["error"], "access_denied")
            rc, _, errs = self._run_json(
                self.client_home, ["--profile", "restricted", "read", self.group_id]
            )
            self.assertNotEqual(rc, 0)
            self.assertIn(errs[-1]["error"], {"chat_not_found", "key_refresh_required"})

            # V2-M2: V2 .dat image -> CAS -> warm hit -> sandbox --stage-dir (0400).
            img_msg = next(m for m in msgs if m["kind"] == "image")
            rc, res_meta, _ = self._run_json(
                self.client_home, ["resource", img_msg["msg_id"], "--view", "meta"]
            )
            self.assertEqual(rc, 0)
            self.assertFalse(res_meta[0]["cached"])
            rc, res_path, _ = self._run_json(
                self.client_home,
                [
                    "resource",
                    img_msg["msg_id"],
                    "--view",
                    "path",
                    "--stage-dir",
                    str(self.sandbox_dir),
                ],
            )
            self.assertEqual(rc, 0)
            staged_img = Path(res_path[0]["path"])
            self.assertEqual(staged_img.parent, self.sandbox_dir.resolve())
            self.assertEqual(staged_img.stat().st_mode & 0o777, 0o400)
            self.assertEqual(staged_img.read_bytes(), _png_bytes())
            # Warm hit reuses CAS.
            rc, res_warm, _ = self._run_json(
                self.client_home, ["resource", img_msg["msg_id"], "--view", "path"]
            )
            self.assertEqual(rc, 0)
            self.assertTrue(res_warm[0]["cached"])

            # V2-M2: PDF text + preview + stage-dir.
            pdf_msg = next(
                m
                for m in msgs
                if m["kind"] == "file" and m["resources"][0]["filename"] == "notes.pdf"
            )
            rc, pdf_text, _ = self._run_json(
                self.client_home, ["resource", pdf_msg["msg_id"], "--view", "text"]
            )
            self.assertEqual(rc, 0)
            self.assertIn("Sightglass v2 synthetic PDF page one", pdf_text[0]["text"])
            rc, pdf_prev, _ = self._run_json(
                self.client_home,
                [
                    "resource",
                    pdf_msg["msg_id"],
                    "--view",
                    "preview",
                    "--stage-dir",
                    str(self.sandbox_dir),
                ],
            )
            if rc == 0:
                self.assertEqual(pdf_prev[0]["mime"], "image/png")
                self.assertTrue(Path(pdf_prev[0]["path"]).is_file())

            # V2-M2: GB18030 text file decoding.
            txt_msg = next(
                m
                for m in msgs
                if m["kind"] == "file" and m["resources"][0]["filename"] == "memo.txt"
            )
            rc, txt_out, _ = self._run_json(
                self.client_home, ["resource", txt_msg["msg_id"], "--view", "text"]
            )
            self.assertEqual(rc, 0)
            self.assertEqual(txt_out[0]["text"], "中文GB18030附件内容校验")
            self.assertEqual(txt_out[0]["encoding"], "gb18030")

            # Ensure sandbox_dir contains zero keys or manifest files.
            staged_names = {p.name for p in self.sandbox_dir.iterdir()}
            self.assertFalse(
                any("keys" in n or "snapshot" in n or n.endswith(".db") for n in staged_names)
            )

            # Reject staging inside ~/.sightglass.
            rc, _, errs = self._run_json(
                self.client_home,
                [
                    "resource",
                    img_msg["msg_id"],
                    "--view",
                    "path",
                    "--stage-dir",
                    str(self.home.root),
                ],
            )
            self.assertNotEqual(rc, 0)
            self.assertEqual(errs[-1]["error"], "stage_dir_invalid")

            # V2-M2: End-to-end `say` -> SILK -> media_0.db -> SpeechAnalyzer voice transcript.
            if self.voice_silk is not None:
                helper = (
                    Path(os.environ["SIGHTGLASS_VOICE_REAL_HELPER"])
                    if os.environ.get("SIGHTGLASS_VOICE_REAL_HELPER")
                    else Path.home()
                    / "Library"
                    / "Application Support"
                    / "Sightglass"
                    / "voice"
                    / "sightglass-transcribe"
                )
                if not (helper.is_file() and os.access(helper, os.X_OK)):
                    built = self.root / "sightglass-transcribe"
                    res = subprocess.run(
                        ["bash", "scripts/compile-voice-helper.sh", str(built)],
                        capture_output=True,
                        check=False,
                    )
                    if res.returncode == 0:
                        helper = built
                if helper.is_file() and os.access(helper, os.X_OK):
                    svc.resources.voice_helper_path = helper
                    voice_msg = next(m for m in msgs if m["kind"] == "voice")
                    rc, v_out, v_err = self._run_json(
                        self.client_home,
                        [
                            "resource",
                            voice_msg["msg_id"],
                            "--view",
                            "text",
                            "--stage-dir",
                            str(self.sandbox_dir),
                        ],
                    )
                    if (
                        rc != 0
                        and v_err
                        and v_err[-1].get("details", {}).get("reason")
                        in {
                            "model_not_installed",
                            "unsupported_locale",
                            "not_installed",
                        }
                    ):
                        pass
                    else:
                        self.assertEqual(rc, 0, msg=str(v_err))
                        self.assertTrue(v_out[0]["derived"])
                        self.assertIn("transcription check", v_out[0]["text"].lower())
                        self.assertTrue(Path(v_out[0]["path"]).is_file())
        finally:
            svc.stop()

        # After Steward stops: keyless CLI fails closed with steward_unavailable (exit 2).
        rc, rows, errs = self._run_json(self.client_home, ["read", chat_id_for(self.peer_a)])
        self.assertEqual(rc, 2)
        self.assertEqual(rows, [])
        self.assertEqual(errs[-1]["error"], "steward_unavailable")

        # Owner CLI succeeds via Mode B direct snapshot fallback (0700 temp decrypted & cleaned up).
        rc, b_rows, _ = self._run_json(self.home.root, ["read", chat_id_for(self.peer_a)])
        self.assertEqual(rc, 0)
        self.assertTrue(any(m["text"] == "WAL里的新消息" for m in b_rows))

    def test_m0_mode_b_cleans_up_temp_dir_on_sigterm(self) -> None:
        pub = SnapshotPublisher(self.home, self.source_root, wechat_plist=self.plist_path)
        pub.refresh()
        script = f"""
import signal, time
from pathlib import Path
from sightglass.v2.config import KeyStore, V2Home
from sightglass.v2.engine import V2Engine

home = V2Home(Path({str(self.home.root)!r}))
keys = KeyStore.load(home.keys_path, home=home)
eng = V2Engine(home, keys, cache_connections=False)
eng.verify_shards()
print(str(eng._temp_dir), flush=True)
time.sleep(30)
"""
        proc = subprocess.Popen(
            [sys.executable, "-c", script],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert proc.stdout is not None
            temp_path_str = proc.stdout.readline().strip()
            self.assertTrue(temp_path_str)
            temp_path = Path(temp_path_str)
            self.assertTrue(temp_path.is_dir())
            self.assertFalse((self.home.snapshot_dir / "message" / "message_0.db-shm").exists())
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=5)
            self.assertFalse(temp_path.exists())
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

    def test_mode_b_lazy_export_and_raw_decrypt_fallback_with_wal(self) -> None:
        from unittest import mock

        from sightglass.v2.config import CallerProfile, KeyStore
        from sightglass.v2.engine import V2Engine

        pub = SnapshotPublisher(self.home, self.source_root, wechat_plist=self.plist_path)
        pub.refresh()
        keys = KeyStore.load(self.home.keys_path, home=self.home)

        # 1. Lazy export: reading peer_a only exports contact/session/message_0/message_1.
        eng_lazy = V2Engine(self.home, keys, cache_connections=False)
        try:
            rows, _ = eng_lazy.read(chat_id_for(self.peer_a), CallerProfile.owner_default())
            self.assertTrue(any(m["text"] == "WAL里的新消息" for m in rows))
            self.assertIn("contact/contact.db", eng_lazy._decrypted_paths)
            self.assertIn("session/session.db", eng_lazy._decrypted_paths)
            self.assertIn("message/message_0.db", eng_lazy._decrypted_paths)
            self.assertIn("message/message_1.db", eng_lazy._decrypted_paths)
            self.assertNotIn("message/media_0.db", eng_lazy._decrypted_paths)
            self.assertNotIn("message/message_resource.db", eng_lazy._decrypted_paths)
        finally:
            eng_lazy.close()

        # 2. Fallback: when sqlcipher_export raises OperationalError, raw SQLCipher 4 decrypt
        #    folds WAL frames cleanly and serves both contact.db and WAL message rows.
        sqlite = _sqlcipher()
        eng_fb = V2Engine(self.home, keys, cache_connections=False)
        orig_open = eng_fb._open_sqlcipher_ro

        def failing_export(db_path: Path, key_hex: str, salt_hex: str, *, query_only: bool = True):
            conn = orig_open(db_path, key_hex, salt_hex, query_only=query_only)
            if not query_only:

                class _FailingConn:
                    def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
                        if "sqlcipher_export" in sql:
                            raise sqlite.OperationalError("database disk image is malformed")
                        return conn.execute(sql, *args, **kwargs)

                    def close(self) -> None:
                        conn.close()

                return _FailingConn()
            return conn

        try:
            with mock.patch.object(eng_fb, "_open_sqlcipher_ro", side_effect=failing_export):
                rows, _ = eng_fb.read(chat_id_for(self.peer_a), CallerProfile.owner_default())
            self.assertTrue(any(m["text"] == "WAL里的新消息" for m in rows))
            self.assertTrue(any("peer-with-status-3" in m["text"] for m in rows))
        finally:
            eng_fb.close()

    def test_ms_sortseq_index_path_and_create_time_inversion_ordering(self) -> None:
        from sightglass.v2.config import CallerProfile, KeyStore
        from sightglass.v2.engine import V2Engine

        peer_ms = "wxid_peer_ms"
        ms_base = 1_735_000_000
        # Insert peer_ms into contact, session, and message_0 with indexed millisecond sort_seq
        # including a 5-second inversion between sort_seq and create_time.
        c = self._open_rw("contact/contact.db")
        try:
            c.execute("INSERT INTO contact VALUES (?, ?, ?)", (peer_ms, "毫秒索引友人", ""))
            c.commit()
        finally:
            c.close()

        s = self._open_rw("session/session.db")
        try:
            s.execute("INSERT INTO SessionTable VALUES (?, ?, ?)", (peer_ms, 0, ms_base + 20))
            s.commit()
        finally:
            s.close()

        m0 = self._open_rw("message/message_0.db")
        try:
            m0.execute("INSERT INTO Name2Id(rowid, user_name) VALUES (3, ?)", (peer_ms,))
            tbl_ms = _create_msg_table(m0, peer_ms)
            m0.execute(f"CREATE INDEX [{tbl_ms}_SORTSEQ] ON [{tbl_ms}](sort_seq)")
            m0.executemany(
                f"INSERT INTO [{tbl_ms}] VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (1, 501, 1, (ms_base + 1) * 1000, 3, ms_base + 1, 0, "第一条", 0, None),
                    # Higher sort_seq, earlier create_time (5s skew)
                    (2, 502, 1, (ms_base + 15) * 1000, 3, ms_base + 10, 0, "时间较早", 0, None),
                    # Lower sort_seq, later create_time (5s skew)
                    (3, 503, 1, (ms_base + 10) * 1000, 3, ms_base + 15, 0, "时间较晚", 0, None),
                    (4, 504, 1, (ms_base + 20) * 1000, 3, ms_base + 20, 0, "最新消息", 0, None),
                ],
            )
            m0.commit()
        finally:
            m0.close()

        pub = SnapshotPublisher(self.home, self.source_root, wechat_plist=self.plist_path)
        pub.refresh()
        keys = KeyStore.load(self.home.keys_path, home=self.home)
        eng = V2Engine(self.home, keys, cache_connections=True)
        try:
            self.assertTrue(
                eng._table_has_ms_sortseq_index("message/message_0.db", _table_for(peer_ms))
            )
            self.assertFalse(
                eng._table_has_ms_sortseq_index("message/message_0.db", _table_for(self.peer_a))
            )
            tbl_ms = _table_for(peer_ms)
            with eng.open_shard("message/message_0.db") as conn:
                eqp_rows = conn.execute(
                    f"EXPLAIN QUERY PLAN SELECT rowid AS source_rowid, local_id, server_id, "
                    f"local_type, [{tbl_ms}].sort_seq, create_time, status, message_content, "
                    f"WCDB_CT_message_content, packed_info_data, real_sender_id FROM [{tbl_ms}] "
                    f"ORDER BY [{tbl_ms}].sort_seq DESC, [{tbl_ms}].rowid DESC LIMIT 20"
                ).fetchall()
            plan_text = " ".join(str(r[3]) for r in eqp_rows)
            self.assertIn("USING INDEX", plan_text)
            self.assertNotIn("TEMP B-TREE", plan_text)
            rows, _ = eng.read(chat_id_for(peer_ms), CallerProfile.owner_default(), limit=10)
            self.assertEqual(
                [r["text"] for r in rows], ["第一条", "时间较早", "时间较晚", "最新消息"]
            )

            anchor = rows[1]["msg_id"]
            around_rows, _ = eng.read(
                chat_id_for(peer_ms), CallerProfile.owner_default(), around=anchor, context=1
            )
            self.assertEqual([r["text"] for r in around_rows], ["第一条", "时间较早", "时间较晚"])

            sess_rows, _ = eng.sessions(CallerProfile.owner_default(), limit=5)
            ms_sess = next(r for r in sess_rows if r["raw_id"] == peer_ms)
            self.assertEqual(ms_sess["summary"], "最新消息")
        finally:
            eng.close()

    def test_group_cards_strangers_substring_resolve_and_session_filters(self) -> None:
        from sightglass.v2.config import CallerProfile, KeyStore
        from sightglass.v2.engine import V2Engine

        def _pb_bytes(num: int, data: bytes) -> bytes:
            return bytes([(num << 3) | 2, len(data)]) + data

        room_id = "20002@chatroom"
        stranger_id = "wxid_stranger_card"
        friend_nick_id = "wxid_friend_card"
        now_ts = int(time.time()) - 120
        room_blob = _pb_bytes(
            1,
            _pb_bytes(1, stranger_id.encode()) + _pb_bytes(2, "组长-小林".encode()),
        ) + _pb_bytes(
            1,
            _pb_bytes(1, friend_nick_id.encode()) + _pb_bytes(2, "群名片会被备注覆盖".encode()),
        )
        c = self._open_rw("contact/contact.db")
        try:
            c.execute("CREATE TABLE stranger(username TEXT, nick_name TEXT)")
            c.execute("CREATE TABLE chat_room(username TEXT, ext_buffer BLOB)")
            c.execute("INSERT INTO contact VALUES (?, ?, ?)", (room_id, "项目协作群", ""))
            c.execute(
                "INSERT INTO contact VALUES (?, ?, ?)", (friend_nick_id, "原昵称", "备注优先")
            )
            c.execute("INSERT INTO stranger VALUES (?, ?)", (stranger_id, "路人昵称"))
            c.execute("INSERT INTO chat_room VALUES (?, ?)", (room_id, room_blob))
            c.commit()
        finally:
            c.close()

        s = self._open_rw("session/session.db")
        try:
            s.execute("INSERT INTO SessionTable VALUES (?, ?, ?)", (room_id, 3, now_ts))
            s.commit()
        finally:
            s.close()

        m0 = self._open_rw("message/message_0.db")
        try:
            m0.execute("INSERT INTO Name2Id(rowid, user_name) VALUES (10, ?)", (stranger_id,))
            m0.execute("INSERT INTO Name2Id(rowid, user_name) VALUES (11, ?)", (friend_nick_id,))
            tbl = _create_msg_table(m0, room_id)
            m0.executemany(
                f"INSERT INTO [{tbl}] VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (1, 901, 1, 1, 10, now_ts - 10, 0, f"{stranger_id}:\n我改了群名片", 0, None),
                    (2, 902, 1, 2, 11, now_ts, 0, f"{friend_nick_id}:\n收到", 0, None),
                ],
            )
            m0.commit()
        finally:
            m0.close()

        pub = SnapshotPublisher(self.home, self.source_root, wechat_plist=self.plist_path)
        pub.refresh()
        keys = KeyStore.load(self.home.keys_path, home=self.home)
        eng = V2Engine(self.home, keys, cache_connections=True)
        try:
            # contacts must NOT be polluted by stranger table.
            contacts, _ = eng.contacts(CallerProfile.owner_default())
            self.assertNotIn(stranger_id, {row["raw_id"] for row in contacts})

            # Unique substring match resolves cleanly; ambiguous substring fails closed.
            rows, _ = eng.read("协作", CallerProfile.owner_default())
            self.assertEqual([r["sender"] for r in rows], ["组长-小林", "备注优先"])
            with self.assertRaises(V2Error) as amb:
                eng.read("张", CallerProfile.owner_default())
            self.assertEqual(amb.exception.code, "chat_ambiguous")

            # Group summary carries sender prefix; --unread and --hours filter properly.
            sess, _ = eng.sessions(CallerProfile.owner_default(), unread_only=True, hours=1.0)
            self.assertEqual([r["raw_id"] for r in sess], [room_id])
            self.assertEqual(sess[0]["summary"], "备注优先: 收到")

            # Diagnostics surface last_embed_error and last_index_error.
            st, _ = eng.status(
                diagnostic=True,
                broker_online=True,
                last_embed_error="semantic_unavailable",
                last_index_error="key_refresh_required",
            )
            self.assertEqual(st["last_embed_error"], "semantic_unavailable")
            self.assertEqual(st["last_index_error"], "key_refresh_required")
        finally:
            eng.close()

        # Opportunistic refresh and background lexical sync on Steward.
        svc = StewardService(self.home, source_root=self.source_root, wechat_plist=self.plist_path)
        svc.start()
        try:
            svc._last_refresh_check_mono = 0.0
            svc._maybe_opportunistic_refresh()
            self.assertIsNone(svc.last_refresh_error)
            svc._background_index_once_safe()
            self.assertIsNone(svc.last_index_error)
        finally:
            svc.stop()


if __name__ == "__main__":
    unittest.main()
