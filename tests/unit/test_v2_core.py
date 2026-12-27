"""Portable unit tests for Sightglass v2 core contracts, parser, ACL, and keyless broker."""

from __future__ import annotations

import io
import json
import os
import socket
import tempfile
import threading
import unittest
from contextlib import suppress
from pathlib import Path
from unittest import mock

import zstandard

from sightglass.v2.cli import run_cli
from sightglass.v2.config import CallerProfile, KeyStore, V2Home
from sightglass.v2.errors import V2Error
from sightglass.v2.ids import (
    chat_id_for,
    decode_msg_id,
    encode_msg_id,
    format_timestamp,
    parse_timestamp,
    unnamed_group_label,
)
from sightglass.v2.parser import parse_v2_message
from sightglass.v2.steward import StewardService
from sightglass.v2.url_redaction import redact_text_urls, redact_url


class UrlRedactionTests(unittest.TestCase):
    def test_redacts_credentials_port_query_and_fragment(self) -> None:
        raw = "https://user:secret@Example.ORG:8443/docs/spec?token=abc&v=2#section"
        info = redact_url(raw)
        self.assertEqual(info["scheme"], "https")
        self.assertEqual(info["host"], "example.org")
        self.assertEqual(info["path"], "/docs/spec")
        self.assertEqual(info["display_url"], "example.org/docs/spec")
        self.assertEqual(info["redacted_url"], "https://example.org/docs/spec")

    def test_redacts_inline_urls_while_preserving_punctuation(self) -> None:
        text = "看这里 https://user:pw@example.com:9000/a/b?k=1#frag，还有 http://foo.bar/x。"
        self.assertEqual(
            redact_text_urls(text),
            "看这里 https://example.com/a/b，还有 http://foo.bar/x。",
        )


class IdAndTimestampTests(unittest.TestCase):
    def test_chat_id_and_unnamed_group_label(self) -> None:
        cid = chat_id_for("12345@chatroom")
        self.assertTrue(cid.startswith("sgchat_"))
        self.assertEqual(cid, chat_id_for("12345@chatroom"))
        self.assertNotEqual(cid, chat_id_for("67890@chatroom"))
        self.assertTrue(unnamed_group_label(cid).endswith(cid[-6:]))

    def test_msg_id_round_trip_and_invalid_rejection(self) -> None:
        for kind, parts in (
            ("s", (987654321,)),
            ("l", ("message/message_0.db", 12, 1_725_000_000)),
            ("f", ("message/biz_message_1.db", 5, 1_725_000_000, 3)),
        ):
            token = encode_msg_id("wxid_alice", kind, parts)
            self.assertTrue(token.startswith("sgmsg_"))
            self.assertEqual(decode_msg_id(token), ("wxid_alice", kind, parts))
        for bad in ("", "nmsg_abc", "sgmsg_", "sgmsg_!!!", encode_msg_id("wxid_a", "s", (0,))):
            if bad == encode_msg_id("wxid_a", "s", (0,)):
                with self.assertRaises(V2Error):
                    decode_msg_id(bad)
            else:
                with self.assertRaises(V2Error):
                    decode_msg_id(bad)

    def test_timestamps_with_explicit_timezone(self) -> None:
        epoch = parse_timestamp("2026-12-26T12:00:00", "Asia/Shanghai")
        self.assertEqual(epoch, parse_timestamp("2026-12-26T04:00:00Z", "Asia/Shanghai"))
        self.assertEqual(epoch, parse_timestamp(str(epoch), "Asia/Shanghai"))
        self.assertEqual(format_timestamp(epoch, "Asia/Shanghai"), "2026-12-26T12:00:00+08:00")
        with self.assertRaises(V2Error):
            parse_timestamp("not-a-timestamp", "Asia/Shanghai")


class CallerProfileTests(unittest.TestCase):
    def test_named_profile_defaults_to_least_privilege(self) -> None:
        cfg = {"profiles": {"sandbox": {"allow_chats": ["wxid_friend"]}}}
        profile = CallerProfile.from_config(cfg, "sandbox")
        self.assertEqual(profile.mode, "allowlist")
        self.assertFalse(profile.allow_raw_urls)
        self.assertTrue(profile.permits_chat("wxid_friend", chat_id_for("wxid_friend")))
        self.assertFalse(profile.permits_chat("wxid_other", chat_id_for("wxid_other")))
        self.assertEqual(profile.clamp_limit(999), 200)
        with self.assertRaises(V2Error) as caught:
            profile.require_raw_urls(True)
        self.assertEqual(caught.exception.code, "access_denied")

    def test_denylist_blocks_chat_even_if_in_allowlist(self) -> None:
        cfg = {
            "profiles": {
                "peer": {
                    "mode": "allowlist",
                    "allow_chats": ["wxid_a"],
                    "deny_chats": [chat_id_for("wxid_a")],
                    "allow_raw_urls": True,
                }
            }
        }
        profile = CallerProfile.from_config(cfg, "peer")
        self.assertFalse(profile.permits_chat("wxid_a", chat_id_for("wxid_a")))
        self.assertTrue(profile.require_raw_urls(True))


class ParserTests(unittest.TestCase):
    def test_zstd_text_and_group_prefix_strip(self) -> None:
        payload = zstandard.ZstdCompressor().compress(
            b"wxid_bob:\nsee https://u:p@example.com:81/path?x=1#y"
        )
        parsed = parse_v2_message(
            chat_username="100@chatroom",
            is_group=True,
            sender_id="wxid_bob",
            local_type=1,
            raw_content=payload,
            content_type=4,
            raw_urls=False,
        )
        self.assertEqual(parsed.kind, "text")
        self.assertEqual(parsed.text, "see https://example.com/path")

    def test_reply_link_miniprogram_file_and_resources_preserved(self) -> None:
        reply_xml = (
            "<msg><appmsg><type>57</type><title>回复内容</title>"
            "<refermsg><svrid>42</svrid><displayname>友人甲</displayname>"
            "<content>看 https://a:b@ex.org/p?secret=1#h</content></refermsg></appmsg></msg>"
        )
        reply = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=(57 << 32) | 49,
            raw_content=reply_xml,
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(reply.kind, "reply")
        assert reply.reply_to is not None
        self.assertEqual(reply.reply_to["msg_id"], encode_msg_id("wxid_alice", "s", (42,)))
        self.assertEqual(reply.reply_to["text"], "看 https://ex.org/p")

        link_xml = (
            "<msg><appmsg><type>5</type><title>文档</title><des>摘要</des>"
            "<url>https://tok:pw@docs.example.com:444/guide?a=1#b</url></appmsg></msg>"
        )
        redacted_link = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=link_xml,
            content_type=0,
            raw_urls=False,
        )
        assert redacted_link.link is not None
        self.assertNotIn("url", redacted_link.link)
        self.assertEqual(redacted_link.link["display_url"], "docs.example.com/guide")

        raw_link = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=link_xml,
            content_type=0,
            raw_urls=True,
        )
        assert raw_link.link is not None
        self.assertIn("tok:pw@docs.example.com:444/guide?a=1#b", raw_link.link["url"])

        mini = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content="<msg><appmsg><type>33</type><title>小程序</title><url>https://mp.example.com/p?z=1</url></appmsg></msg>",
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(mini.kind, "mini_program")

        file_msg = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>6</type><title>report.pdf</title>"
                "<md5>0123456789abcdef0123456789abcdef</md5>"
                "<appattach><totallen>1234</totallen><fileext>pdf</fileext></appattach>"
                "</appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(file_msg.kind, "file")
        self.assertEqual(file_msg.resources[0].filename, "report.pdf")
        self.assertEqual(file_msg.resources[0].declared_size, 1234)

    def test_forwarded_recordinfo_nested_escaped_cap_and_oversized(self) -> None:
        items_xml = "".join(
            f'<dataitem datatype="1"><sourcename>成员{i}</sourcename>'
            f"<sourcetime>12:0{i % 10}</sourcetime>"
            f"<datadesc>内容{i} https://u:p@ex.org/{i}?k=v</datadesc></dataitem>"
            for i in range(10)
        )
        record = f'<recordinfo><datalist count="10">{items_xml}</datalist></recordinfo>'
        escaped = record.replace("<", "&lt;").replace(">", "&gt;")
        parsed = parse_v2_message(
            chat_username="100@chatroom",
            is_group=True,
            sender_id="wxid_bob",
            local_type=49,
            raw_content=f"<msg><appmsg><type>19</type><title>转发记录</title><recorditem>{escaped}</recorditem></appmsg></msg>",
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(parsed.kind, "forwarded_chat")
        self.assertEqual(len(parsed.forwarded_items), 8)
        assert parsed.forwarded_meta is not None
        self.assertTrue(parsed.forwarded_meta["truncated"])
        self.assertEqual(parsed.forwarded_meta["parse_state"], "parsed")
        self.assertEqual(parsed.forwarded_items[0]["text"], "内容0 https://ex.org/0")

        huge = "x" * (260 * 1024)
        oversized = parse_v2_message(
            chat_username="100@chatroom",
            is_group=True,
            sender_id="wxid_bob",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>19</type><title>太大</title>"
                f"<recorditem><![CDATA[<recordinfo><datalist count='1'>"
                f"<dataitem><datadesc>{huge}</datadesc></dataitem>"
                "</datalist></recordinfo>]]></recorditem>"
                "</appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(oversized.forwarded_items, [])
        assert oversized.forwarded_meta is not None
        self.assertEqual(oversized.forwarded_meta["parse_state"], "unreadable")


class KeylessBrokerTests(unittest.TestCase):
    def test_keyless_cli_returns_steward_unavailable_when_offline(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-u-") as tmp:
            home = Path(tmp) / "sandbox-home"
            home.mkdir(mode=0o700)
            stdout, stderr = io.StringIO(), io.StringIO()
            rc = run_cli(["--home", str(home), "status"], stdout=stdout, stderr=stderr)
            self.assertEqual(rc, 2)
            self.assertEqual(stdout.getvalue(), "")
            err = json.loads(stderr.getvalue())
            self.assertEqual(err["error"], "steward_unavailable")

    def test_keyless_broker_streams_rows_and_warnings_without_keys(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-b-") as tmp:
            steward_home = V2Home(Path(tmp) / "st")
            steward_home.ensure_private_dirs()
            svc = StewardService(
                steward_home,
                keys_override=KeyStore(db_keys={}),
                config_override={"timezone": "Asia/Shanghai"},
            )
            fake_rows = [{"chat_id": "sgchat_demo", "name": "友人甲", "kind": "direct"}]
            fake_warn = [{"warning": "unreadable_shards", "message": "1 shard missing"}]
            with (
                mock.patch.object(svc.engine, "sessions", return_value=(fake_rows, fake_warn)),
            ):
                svc.start()
                try:
                    client_home = Path(tmp) / "cli"
                    client_home.mkdir(mode=0o700)
                    os.symlink(steward_home.socket_path, client_home / "query.sock")
                    stdout, stderr = io.StringIO(), io.StringIO()
                    rc = run_cli(
                        ["--home", str(client_home), "sessions"], stdout=stdout, stderr=stderr
                    )
                    self.assertEqual(rc, 0)
                    self.assertEqual(json.loads(stdout.getvalue().strip()), fake_rows[0])
                    self.assertEqual(
                        json.loads(stderr.getvalue().strip())["warning"], "unreadable_shards"
                    )
                finally:
                    svc.stop()

    def test_broker_rejects_mismatched_peer_uid(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-p-") as tmp:
            home = V2Home(Path(tmp) / "st")
            home.ensure_private_dirs()
            svc = StewardService(home, keys_override=KeyStore(db_keys={}), config_override={})
            svc.start()
            try:
                with (
                    mock.patch(
                        "sightglass.v2.steward._peer_uid", return_value=os.geteuid() + 1
                    ) as peer_uid,
                    mock.patch.object(svc, "_dispatch", wraps=svc._dispatch) as dispatch,
                    socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock,
                ):
                    sock.settimeout(3.0)
                    sock.connect(str(home.socket_path))
                    # Closing before reading the request can reset the socket on Linux.
                    with suppress(BrokenPipeError, ConnectionResetError):
                        sock.sendall(b'{"op":"status","args":{}}\n')
                        self.assertEqual(sock.recv(4096), b"")
                    peer_uid.assert_called_once()
                    dispatch.assert_not_called()
            finally:
                svc.stop()

    def test_deferred_initial_refresh_binds_socket_immediately(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-def-") as tmp:
            steward_home = V2Home(Path(tmp) / "st")
            steward_home.ensure_private_dirs()
            svc = StewardService(
                steward_home,
                keys_override=KeyStore(db_keys={}),
                config_override={"timezone": "Asia/Shanghai"},
            )
            svc.publisher = mock.Mock()
            release = threading.Event()
            entered = threading.Event()

            def slow_refresh() -> dict[str, object]:
                entered.set()
                release.wait(timeout=5.0)
                return {"cloned": False}

            fake_rows = [{"chat_id": "sgchat_demo", "name": "友人甲", "kind": "direct"}]
            with (
                mock.patch.object(svc, "refresh_snapshot", side_effect=slow_refresh),
                mock.patch.object(svc.engine, "sessions", return_value=(fake_rows, [])),
            ):
                svc.start(defer_initial_refresh=True)
                try:
                    self.assertTrue(steward_home.socket_path.exists())
                    self.assertTrue(entered.wait(timeout=2.0))
                    self.assertFalse(release.is_set())
                    client_home = Path(tmp) / "cli"
                    client_home.mkdir(mode=0o700)
                    os.symlink(steward_home.socket_path, client_home / "query.sock")
                    stdout, stderr = io.StringIO(), io.StringIO()
                    rc = run_cli(
                        ["--home", str(client_home), "sessions"],
                        stdout=stdout,
                        stderr=stderr,
                    )
                    self.assertEqual(rc, 0, stderr.getvalue())
                    self.assertEqual(json.loads(stdout.getvalue().strip()), fake_rows[0])
                finally:
                    release.set()
                    svc.stop()

    def test_sightglass_socket_env_works_with_empty_home(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-envsock-") as tmp:
            steward_home = V2Home(Path(tmp) / "st")
            steward_home.ensure_private_dirs()
            svc = StewardService(
                steward_home,
                keys_override=KeyStore(db_keys={}),
                config_override={"timezone": "Asia/Shanghai"},
            )
            fake_rows = [{"chat_id": "sgchat_env", "name": "示例乙", "kind": "direct"}]
            with mock.patch.object(svc.engine, "sessions", return_value=(fake_rows, [])):
                svc.start()
                try:
                    empty_home = Path(tmp) / "empty-home"
                    empty_home.mkdir(mode=0o700)
                    stdout, stderr = io.StringIO(), io.StringIO()
                    with mock.patch.dict(
                        os.environ,
                        {"SIGHTGLASS_SOCKET": str(steward_home.socket_path)},
                        clear=False,
                    ):
                        rc = run_cli(
                            ["--home", str(empty_home), "sessions"],
                            stdout=stdout,
                            stderr=stderr,
                        )
                    self.assertEqual(rc, 0, stderr.getvalue())
                    self.assertEqual(json.loads(stdout.getvalue().strip()), fake_rows[0])
                finally:
                    svc.stop()

    def test_overridden_home_env_falls_back_to_passwd_uid_socket(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-pwdir-") as tmp:
            real_acct_home = Path(tmp) / "real-acct"
            steward_home = V2Home(real_acct_home / ".sightglass")
            steward_home.ensure_private_dirs()
            agent_sandbox_home = Path(tmp) / "agent-home"
            agent_sandbox_home.mkdir(mode=0o700)
            svc = StewardService(
                steward_home,
                keys_override=KeyStore(db_keys={}),
                config_override={"timezone": "Asia/Shanghai"},
            )
            fake_rows = [{"chat_id": "sgchat_pw", "name": "友人甲", "kind": "direct"}]
            clean_env = {
                k: v
                for k, v in os.environ.items()
                if k not in {"SIGHTGLASS_HOME", "SIGHTGLASS_SOCKET"}
            }
            clean_env["HOME"] = str(agent_sandbox_home)
            with (
                mock.patch.object(svc.engine, "sessions", return_value=(fake_rows, [])),
                mock.patch.dict(os.environ, clean_env, clear=True),
                mock.patch(
                    "sightglass.v2.cli.passwd_socket_path",
                    return_value=steward_home.socket_path,
                ),
            ):
                svc.start()
                try:
                    out_ok, err_ok = io.StringIO(), io.StringIO()
                    rc_ok = run_cli(["sessions"], stdout=out_ok, stderr=err_ok)
                    self.assertEqual(rc_ok, 0, err_ok.getvalue())
                    self.assertEqual(json.loads(out_ok.getvalue().strip()), fake_rows[0])

                    out_exp, err_exp = io.StringIO(), io.StringIO()
                    rc_exp = run_cli(
                        ["--home", str(agent_sandbox_home), "sessions"],
                        stdout=out_exp,
                        stderr=err_exp,
                    )
                    self.assertEqual(rc_exp, 2)
                    self.assertEqual(json.loads(err_exp.getvalue())["error"], "steward_unavailable")
                finally:
                    svc.stop()

    def test_sandbox_af_unix_eperm_reports_socket_connect_blocked(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-eperm-") as tmp:
            empty_home = Path(tmp) / "empty-home"
            empty_home.mkdir(mode=0o700)
            stdout, stderr = io.StringIO(), io.StringIO()
            with mock.patch(
                "sightglass.v2.cli.socket.socket.connect",
                side_effect=PermissionError(1, "Operation not permitted"),
            ):
                rc = run_cli(
                    ["--home", str(empty_home), "status"],
                    stdout=stdout,
                    stderr=stderr,
                )
            self.assertEqual(rc, 2)
            self.assertEqual(stdout.getvalue(), "")
            payload = json.loads(stderr.getvalue())
            self.assertEqual(payload["error"], "steward_unavailable")
            self.assertEqual(payload["details"], {"reason": "socket_connect_blocked"})


if __name__ == "__main__":
    unittest.main()
