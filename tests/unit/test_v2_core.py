"""Portable unit tests for Sightglass v2 core contracts, parser, ACL, and keyless broker."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import socket
import struct
import tempfile
import threading
import time
import unittest
import zipfile
from contextlib import suppress
from pathlib import Path
from unittest import mock

import zstandard

from sightglass.contracts.errors import SightglassError
from sightglass.resources.processors import (
    DOCX_MIME,
    PPTX_MIME,
    XLSX_MIME,
    extract_ooxml_text,
    sniff_mime,
)
from sightglass.v2.cli import run_cli
from sightglass.v2.config import CallerProfile, KeyStore, V2Home
from sightglass.v2.engine import _parse_room_data_blob
from sightglass.v2.errors import V2Error
from sightglass.v2.ids import (
    chat_id_for,
    decode_msg_id,
    encode_msg_id,
    format_timestamp,
    parse_timestamp,
    unnamed_group_label,
)
from sightglass.v2.parser import ResourceSpec, parse_v2_message
from sightglass.v2.resources import V2ResourceManager, _read_regular_nofollow
from sightglass.v2.steward import StewardService
from sightglass.v2.url_redaction import redact_text_urls, redact_url
from tests.v2_fixtures import _png_bytes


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
    def test_native_reference_contents_keep_only_display_text(self) -> None:
        for payload, expected in [
            (
                '&lt;msg&gt;&lt;videomsg aeskey="fixture" cdnvideourl="fixture"/&gt;&lt;/msg&gt;',
                "[video]",
            ),
            ('<![CDATA[<?xml version="1.0"?><msg><img aeskey="fixture"/></msg>]]>', "[image]"),
            ('<msg><voicemsg voiceurl="fixture"/></msg>', "[voice]"),
            ('<![CDATA[<msg><emoji cdnurl="fixture"/></msg>]]>', "[sticker]"),
            (
                "<![CDATA[<msg><appmsg><title>文件</title><url>fixture</url></appmsg></msg>]]>",
                "文件",
            ),
            ('<![CDATA[<msg><videomsg aeskey="fixture" ]]>', "[video]"),
            ('<![CDATA[fixture:\n<msg><img aeskey="fixture"/></msg>]]>', "[image]"),
            (
                '&amp;lt;msg&amp;gt;&amp;lt;img aeskey="fixture"/&amp;gt;&amp;lt;/msg&amp;gt;',
                "[image]",
            ),
            ('<![CDATA[<msg><other opaque="fixture"/></msg>]]>', "[引用消息]"),
            (
                "&lt;voipmsg type=&quot;VoIPBubbleMsg&quot;&gt;&lt;VoIPBubbleMsg&gt;"
                "&lt;msg&gt;通话时长 01:02&lt;/msg&gt;&lt;/VoIPBubbleMsg&gt;&lt;/voipmsg&gt;",
                "[call]",
            ),
            ("<![CDATA[<code>普通引用</code>]]>", "<code>普通引用</code>"),
            ("<![CDATA[HTML 示例里有 <img> 标签]]>", "HTML 示例里有 <img> 标签"),
        ]:
            for raw in (False, True):
                with self.subTest(payload=payload, raw=raw):
                    parsed = parse_v2_message(
                        chat_username="fixture",
                        is_group=False,
                        sender_id="example",
                        local_type=49,
                        raw_content=(
                            "<msg><appmsg><type>57</type><title>回复</title>"
                            "<refermsg><svrid>38</svrid><displayname>示例</displayname>"
                            f"<content>{payload}</content></refermsg></appmsg></msg>"
                        ),
                        content_type=0,
                        raw_urls=raw,
                    )
                    self.assertEqual(parsed.text, "回复")
                    self.assertEqual(
                        parsed.reply_to,
                        {
                            "msg_id": encode_msg_id("fixture", "s", (38,)),
                            "sender": "示例",
                            "text": expected,
                        },
                    )

    def test_call_records_show_the_outcome_without_native_xml(self) -> None:
        bubble = (
            '<voipmsg type="VoIPBubbleMsg"><VoIPBubbleMsg><msg><![CDATA[{}]]></msg>'
            "<room_type>1</room_type><roomid>12345</roomid><roomkey>67890</roomkey>"
            "</VoIPBubbleMsg></voipmsg>"
        )
        for raw_content, expected in [
            (bubble.format("通话时长 01:02"), "通话时长 01:02"),
            (bubble.format("对方已取消"), "对方已取消"),
            (bubble.format("已拒绝"), "已拒绝"),
            # Invite records can carry sibling roots and no display text.
            (
                "<voipinvitemsg><roomid>12345</roomid><status>0</status></voipinvitemsg>"
                "<voiplocalinfo><duration>9</duration></voiplocalinfo>",
                "",
            ),
            ("<voipmsg><broken", ""),
        ]:
            with self.subTest(expected=expected, raw=raw_content[:24]):
                parsed = parse_v2_message(
                    chat_username="wxid_fixture",
                    is_group=False,
                    sender_id="wxid_fixture",
                    local_type=50,
                    raw_content=raw_content,
                    content_type=0,
                    raw_urls=False,
                )
                self.assertEqual((parsed.kind, parsed.text), ("call", expected))
                self.assertNotIn("roomkey", parsed.text)

    def test_system_xml_exposes_the_notice_only(self) -> None:
        for payload, expected in [
            (
                '<?xml version="1.0"?><sysmsg type="revokemsg"><revokemsg>'
                "<session>fixture</session><content>示例撤回了一条消息</content>"
                "</revokemsg></sysmsg>",
                "示例撤回了一条消息",
            ),
            (
                '<sysmsg type="revokemsg"><revokemsg><replacemsg><![CDATA[你撤回了一条消息]]>'
                "</replacemsg></revokemsg></sysmsg>",
                "你撤回了一条消息",
            ),
            (
                '<sysmsg type="revokemsg"><revokemsg><msgid>99</msgid></revokemsg></sysmsg>',
                "[撤回消息]",
            ),
            (
                "fixture:\n<sysmsg><sysmsgtemplate><content_template>"
                '<template>$who$加入了群聊</template><link_list><link name="who">'
                "<memberlist><member><nickname>示例</nickname></member></memberlist></link>"
                "</link_list></content_template></sysmsgtemplate></sysmsg>",
                "示例加入了群聊",
            ),
            (
                "<sysmsg><plain>查看 https://example.org/p?x=1</plain></sysmsg>",
                "查看 https://example.org/p",
            ),
            ('<sysmsg type="other"><opaque>fixture</opaque></sysmsg>', "[系统消息]"),
            ('<sysmsg type="revokemsg"><revokemsg><content>fixture', "[撤回消息]"),
            ("正常的系统消息", "正常的系统消息"),
        ]:
            for local_type in (10000, 10002):
                with self.subTest(payload=payload, local_type=local_type):
                    parsed = parse_v2_message(
                        chat_username="fixture@chatroom",
                        is_group=True,
                        sender_id="system",
                        local_type=local_type,
                        raw_content=payload,
                        content_type=0,
                        raw_urls=False,
                    )
                    self.assertEqual(parsed.text, expected)
                    self.assertEqual(parsed.kind, "system" if local_type == 10000 else "recalled")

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

    def test_daily_wechat_message_types_and_full_64_forward_cap(self) -> None:
        loc = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=48,
            raw_content='<msg><location poiname="静安咖啡馆" label="上海市示例路1号"/></msg>',
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual((loc.kind, loc.text), ("location", "静安咖啡馆 · 上海市示例路1号"))

        card = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=42,
            raw_content='<msg nickname="示例丙" alias="demo_c" />',
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual((card.kind, card.text), ("contact_card", "示例丙 (demo_c)"))

        finder = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>51</type><title></title>"
                "<finderFeed><nickname>频道主</nickname><desc>晚霞延时摄影</desc></finderFeed>"
                "</appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(finder.kind, "link")
        self.assertEqual(finder.text, "频道主: 晚霞延时摄影")

        music = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>3</type><title>夜航船</title>"
                "<url>https://music.example.org/t?k=1</url></appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual((music.kind, music.text), ("link", "夜航船"))

        transfer = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>2000</type><title>微信转账</title>"
                "<wcpayinfo><feedesc>￥88.00</feedesc><pay_memo>午饭AA</pay_memo></wcpayinfo>"
                "</appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(
            (transfer.kind, transfer.text), ("transfer", "￥88.00 · 午饭AA · 微信转账")
        )

        packet = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>2001</type>"
                "<wcpayinfo><sendertitle>恭喜发财</sendertitle></wcpayinfo></appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual((packet.kind, packet.text), ("red_packet", "恭喜发财"))

        pat = parse_v2_message(
            chat_username="100@chatroom",
            is_group=True,
            sender_id="system",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>62</type>"
                "<patmsg><records><record><templatestr>甲拍了拍乙</templatestr></record></records>"
                "</patmsg></appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual((pat.kind, pat.text), ("system", "甲拍了拍乙"))

        note = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>24</type><title>清单笔记</title>"
                "<recorditem><![CDATA[<recordinfo><datalist count='1'>"
                "<dataitem><datadesc>第一项</datadesc></dataitem>"
                "</datalist></recordinfo>]]></recorditem></appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual(note.kind, "note")
        self.assertEqual(note.forwarded_items[0]["text"], "第一项")

        big_file = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>74</type><title>slides.pptx</title>"
                "<appattach><totallen>2048</totallen><fileext>pptx</fileext></appattach>"
                "</appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual((big_file.kind, big_file.resources[0].filename), ("file", "slides.pptx"))

        generic = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>999</type><title>公告标题</title>"
                "<des>详情 https://u:p@ex.org/a?s=1</des></appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        self.assertEqual((generic.kind, generic.text), ("app", "公告标题 — 详情 https://ex.org/a"))

        # Full parser mode raises forward cap up to 64 items.
        items_70 = "".join(
            f'<dataitem datatype="1"><datadesc>条目{i}</datadesc></dataitem>' for i in range(70)
        )
        fwd_full = parse_v2_message(
            chat_username="100@chatroom",
            is_group=True,
            sender_id="wxid_bob",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>19</type><title>长转发</title>"
                f"<recorditem><![CDATA[<recordinfo><datalist count='70'>{items_70}"
                "</datalist></recordinfo>]]></recorditem></appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
            max_forwarded_items=64,
        )
        self.assertEqual(len(fwd_full.forwarded_items), 64)
        assert fwd_full.forwarded_meta is not None
        self.assertTrue(fwd_full.forwarded_meta["truncated"])

        # Quoted location displays cleanly.
        quoted_loc = parse_v2_message(
            chat_username="wxid_alice",
            is_group=False,
            sender_id="wxid_alice",
            local_type=49,
            raw_content=(
                "<msg><appmsg><type>57</type><title>到了</title>"
                "<refermsg><svrid>55</svrid><displayname>甲</displayname>"
                '<content>&lt;msg&gt;&lt;location poiname="地铁站" label="A口"/&gt;&lt;/msg&gt;'
                "</content></refermsg></appmsg></msg>"
            ),
            content_type=0,
            raw_urls=False,
        )
        assert quoted_loc.reply_to is not None
        self.assertEqual(quoted_loc.reply_to["text"], "地铁站 · A口")

    def test_room_data_protobuf_parser_is_bounded_and_safe(self) -> None:
        def _field_bytes(num: int, data: bytes) -> bytes:
            return bytes([(num << 3) | 2, len(data)]) + data

        member = _field_bytes(1, b"wxid_member_1") + _field_bytes(2, "院系-示例甲".encode())
        blob = _field_bytes(1, member) + struct.pack("<BB", (2 << 3) | 0, 1)
        self.assertEqual(_parse_room_data_blob(blob), {"wxid_member_1": "院系-示例甲"})
        self.assertEqual(_parse_room_data_blob(b"\xff\xff\xff"), {})


class OfficeExtractionAndPruneTests(unittest.TestCase):
    @staticmethod
    def _zip_bytes(files: dict[str, bytes]) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for name, body in files.items():
                zf.writestr(name, body)
        return buf.getvalue()

    def test_ooxml_sniff_extract_and_entity_rejection(self) -> None:
        docx = self._zip_bytes(
            {
                "word/document.xml": (
                    b'<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
                    b"<w:body><w:p><w:r><w:t>Hello</w:t></w:r><w:tab/><w:r><w:t>World</w:t></w:r></w:p>"
                    b"<w:tbl><w:tr><w:tc><w:p><w:r><w:t>A1</w:t></w:r></w:p></w:tc>"
                    b"<w:tc><w:p><w:r><w:t>B1</w:t></w:r></w:p></w:tc></w:tr></w:tbl>"
                    b"</w:body></w:document>"
                )
            }
        )
        self.assertEqual(sniff_mime(docx), DOCX_MIME)
        self.assertEqual(extract_ooxml_text(docx, DOCX_MIME), "Hello\tWorld\nA1\tB1")

        xlsx = self._zip_bytes(
            {
                "xl/workbook.xml": (
                    b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
                    b'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
                    b'<sheets><sheet name="Summary" r:id="rId1"/></sheets></workbook>'
                ),
                "xl/_rels/workbook.xml.rels": (
                    b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                    b'<Relationship Id="rId1" Target="worksheets/sheet1.xml"/></Relationships>'
                ),
                "xl/sharedStrings.xml": (
                    '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                    "<si><t>项目</t></si></sst>"
                ).encode(),
                "xl/worksheets/sheet1.xml": (
                    '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                    '<sheetData><row r="1">'
                    '<c r="A1" t="s"><v>0</v></c>'
                    '<c r="C1" t="inlineStr"><is><t>完成</t></is></c>'
                    "</row></sheetData></worksheet>"
                ).encode(),
            }
        )
        self.assertEqual(sniff_mime(xlsx), XLSX_MIME)
        self.assertEqual(extract_ooxml_text(xlsx, XLSX_MIME), "[Sheet: Summary]\n项目\t\t完成")

        pptx = self._zip_bytes(
            {
                "ppt/presentation.xml": b"<p:presentation/>",
                "ppt/slides/slide2.xml": (
                    '<p:sld xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main" '
                    'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">'
                    "<a:p><a:r><a:t>第二页</a:t></a:r></a:p></p:sld>"
                ).encode(),
                "ppt/slides/slide1.xml": (
                    '<p:sld xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main" '
                    'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">'
                    "<a:p><a:r><a:t>首页</a:t></a:r></a:p></p:sld>"
                ).encode(),
            }
        )
        self.assertEqual(sniff_mime(pptx), PPTX_MIME)
        self.assertEqual(
            extract_ooxml_text(pptx, PPTX_MIME), "[Slide 1]\n首页\n\n[Slide 2]\n第二页"
        )

        bomb = self._zip_bytes(
            {
                "word/document.xml": b'<!DOCTYPE foo [<!ENTITY x "y">]><w:document/>',
            }
        )
        with self.assertRaises(SightglassError):
            extract_ooxml_text(bomb, DOCX_MIME)

    def test_prune_cas_evicts_old_and_oversized_while_preserving_transcripts(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            home = V2Home(Path(root) / "home")
            home.ensure_private_dirs()
            mgr = V2ResourceManager(home, mock.Mock(source_root=None))
            sha_old, path_old, _ = mgr._store_cas(b"a" * 100)
            sha_mid, path_mid, _ = mgr._store_cas(b"b" * 100)
            sha_new, path_new, _ = mgr._store_cas(b"c" * 100)
            now = time.time()
            os.utime(path_old, (now - 40 * 86400, now - 40 * 86400))
            os.utime(path_mid, (now - 10 * 86400, now - 10 * 86400))
            os.utime(path_new, (now - 1 * 86400, now - 1 * 86400))
            mgr._write_binding("sgmsg_old", 0, {"sha256": sha_old})
            mgr._write_binding("sgmsg_mid", 0, {"sha256": sha_mid})
            mgr._write_binding("sgmsg_new", 0, {"sha256": sha_new})
            mgr._save_msg_transcript("sgmsg_old", 0, {"text": "保留语音转写"})

            dry = mgr.prune_cas(max_bytes=150, max_age_days=30, dry_run=True)
            self.assertEqual((dry["removed_objects"], dry["removed_bindings"]), (2, 2))
            self.assertEqual(dry["transcripts_preserved"], 1)
            self.assertTrue(path_old.is_file())

            real = mgr.prune_cas(max_bytes=150, max_age_days=30, dry_run=False)
            self.assertEqual((real["removed_objects"], real["removed_bindings"]), (2, 2))
            self.assertEqual((real["remaining_objects"], real["remaining_bytes"]), (1, 100))
            self.assertFalse(path_old.exists())
            self.assertFalse(path_mid.exists())
            self.assertTrue(path_new.is_file())
            self.assertEqual(mgr.cached_voice_text("sgmsg_old", 0), "保留语音转写")

    def test_hydrate_voice_rows_caches_transcribes_and_isolates_failures(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            home = V2Home(Path(root) / "home")
            home.ensure_private_dirs()
            mgr = V2ResourceManager(home, mock.Mock(source_root=None))
            id_cached = encode_msg_id("wxid_a", "s", (1,))
            id_new = encode_msg_id("wxid_a", "s", (2,))
            id_fail = encode_msg_id("wxid_a", "s", (3,))
            mgr._save_msg_transcript(id_cached, 0, {"text": "已缓存转写"})
            rows = [
                {"msg_id": id_cached, "kind": "voice", "text": ""},
                {"msg_id": id_new, "kind": "voice", "text": ""},
                {"msg_id": id_fail, "kind": "voice", "text": ""},
            ]

            def fake_resource(msg_id: str, *_args: object, **_kwargs: object):
                if msg_id == id_fail:
                    raise V2Error("resource_unavailable", "missing audio")
                return {"text": "现转文字"}, []

            with mock.patch.object(mgr, "resource", side_effect=fake_resource):
                warns = mgr.hydrate_voice_rows(rows, CallerProfile.owner_default(), transcribe=True)
            self.assertEqual(rows[0]["text"], "已缓存转写")
            self.assertTrue(rows[0]["derived"])
            self.assertEqual(rows[1]["text"], "现转文字")
            self.assertTrue(rows[1]["derived"])
            self.assertEqual(rows[2]["text"], "")
            self.assertEqual(len(warns), 1)
            self.assertEqual(warns[0]["warning"], "voice_transcribe_failed")


class ImageStageTests(unittest.TestCase):
    def test_preview_and_cached_original_use_the_delivered_image_type(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            home = V2Home(Path(root) / "home")
            home.ensure_private_dirs()
            engine = mock.Mock(source_root=None)
            manager = V2ResourceManager(home, engine)
            for i, (data, suffix) in enumerate(
                [
                    (b"\xff\xd8\xffsynthetic", ".jpg"),
                    (_png_bytes(), ".png"),
                    (b"GIF89asynthetic", ".gif"),
                    (b"RIFF0000WEBPsynthetic", ".webp"),
                ],
                1,
            ):
                rec = mock.Mock(
                    msg_id=encode_msg_id("fixture", "s", (i,)),
                    chat_username="fixture",
                    is_group=False,
                    sender_id="example",
                    local_type=3,
                    content_type=0,
                    raw_content="<msg><img/></msg>",
                )
                engine.locate_message_raw.return_value = (rec, [])
                # Simulate older CAS bindings with a generic .img filename.
                name = "示" * 96 + ".img" if suffix == ".webp" else "fixture.img"
                with (
                    mock.patch.object(
                        manager, "_resolve_image_bytes", return_value=(data, name, False)
                    ) as decode,
                    mock.patch("sightglass.v2.resources.shutil.which", return_value=None),
                ):
                    for n, view in enumerate(("preview", "path", "preview")):
                        with self.subTest(view=view, suffix=suffix, cached=n > 0):
                            result, _ = manager.resource(
                                rec.msg_id,
                                CallerProfile.owner_default(),
                                view=view,
                                stage_dir=root,
                            )
                            path = Path(result["path"])
                            self.assertEqual(path.suffix, suffix)
                            self.assertEqual(result["mime"], sniff_mime(path.read_bytes()))
                            self.assertEqual(path.read_bytes(), data)
                            self.assertEqual(path.stat().st_mode & 0o777, 0o400)
                            self.assertEqual(result["cached"], n > 0)
                    decode.assert_called_once()

    def test_inline_preview_returns_bytes_without_local_paths(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            home = V2Home(Path(root) / "home")
            home.ensure_private_dirs()
            engine = mock.Mock(source_root=None)
            manager = V2ResourceManager(home, engine)
            rec = mock.Mock(
                msg_id=encode_msg_id("fixture", "s", (7,)),
                chat_username="fixture",
                is_group=False,
                sender_id="example",
                local_type=3,
                content_type=0,
                raw_content="<msg><img/></msg>",
            )
            engine.locate_message_raw.return_value = (rec, [])
            data = _png_bytes()
            with (
                mock.patch.object(
                    manager, "_resolve_image_bytes", return_value=(data, "fixture.img", False)
                ),
                mock.patch("sightglass.v2.resources.shutil.which", return_value=None),
            ):
                owner = CallerProfile.owner_default()
                result, _ = manager.resource(rec.msg_id, owner, view="preview", inline=True)
                self.assertNotIn("path", result)
                self.assertNotIn(root, json.dumps(result))
                self.assertEqual(result["mime"], "image/png")
                self.assertEqual(result["byte_size"], len(data))
                self.assertEqual(base64.b64decode(result["data_base64"]), data)

                for view, stage in (("path", None), ("meta", None), ("preview", root)):
                    with self.subTest(view=view, stage=stage):
                        with self.assertRaises(V2Error) as ctx:
                            manager.resource(
                                rec.msg_id, owner, view=view, stage_dir=stage, inline=True
                            )
                        self.assertEqual(ctx.exception.code, "invalid_argument")

                with mock.patch("sightglass.v2.resources._INLINE_PREVIEW_MAX_BYTES", 16):
                    with self.assertRaises(V2Error) as ctx:
                        manager.resource(rec.msg_id, owner, view="preview", inline=True)
                    self.assertEqual(ctx.exception.code, "resource_blocked")


class FileCandidateTests(unittest.TestCase):
    def test_numbered_duplicates_with_or_without_space_are_verified(self) -> None:
        good = b"%PDF-1.4 synthetic current revision"
        with tempfile.TemporaryDirectory() as root:
            account = Path(root) / "account"
            month_dir = account / "msg" / "file" / "2024-12"
            month_dir.mkdir(parents=True)
            (month_dir / "report.pdf").write_bytes(b"%PDF-1.4 synthetic older revision")
            home = V2Home(Path(root) / "home")
            home.ensure_private_dirs()
            engine = mock.Mock(source_root=account / "db_storage", timezone="Asia/Shanghai")
            manager = V2ResourceManager(home, engine)
            rec = mock.Mock(create_time=1_735_000_000)
            spec = ResourceSpec(
                index=0,
                kind="file",
                filename="report.pdf",
                declared_size=len(good),
                declared_hash=hashlib.md5(good).hexdigest(),
            )
            for duplicate in ("report(2).pdf", "report (3).pdf"):
                with self.subTest(duplicate=duplicate):
                    target = month_dir / duplicate
                    target.write_bytes(good)
                    self.assertEqual(manager._resolve_file_bytes(rec, spec), (good, "report.pdf"))
                    target.unlink()
            # WeChat 4.x hard-links repeated downloads of the same file.
            (month_dir / "report(4).pdf").write_bytes(good)
            os.link(month_dir / "report(4).pdf", month_dir / "report(5).pdf")
            self.assertEqual(manager._resolve_file_bytes(rec, spec), (good, "report.pdf"))
            for name in ("report(4).pdf", "report(5).pdf"):
                (month_dir / name).unlink()
            (month_dir / "report(2)x.pdf").write_bytes(good)
            with self.assertRaises(V2Error) as ctx:
                manager._resolve_file_bytes(rec, spec)
            self.assertEqual(ctx.exception.code, "resource_blocked")

    def test_private_reads_still_reject_hard_links(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            original = Path(root) / "object"
            original.write_bytes(b"synthetic")
            os.link(original, Path(root) / "alias")
            with self.assertRaises(V2Error) as ctx:
                _read_regular_nofollow(original)
            self.assertEqual(ctx.exception.code, "resource_blocked")
            self.assertEqual(_read_regular_nofollow(original, allow_hardlinks=True), b"synthetic")


class ImageVariantTests(unittest.TestCase):
    def test_cached_thumbnail_is_replaced_once_the_full_image_exists(self) -> None:
        thumb = _png_bytes()
        full = _png_bytes() + b"\x00synthetic full image"
        with tempfile.TemporaryDirectory() as root:
            home = V2Home(Path(root) / "home")
            home.ensure_private_dirs()
            engine = mock.Mock(source_root=None)
            manager = V2ResourceManager(home, engine)
            rec = mock.Mock(
                msg_id=encode_msg_id("fixture", "s", (9,)),
                chat_username="fixture",
                is_group=False,
                sender_id="example",
                local_type=3,
                content_type=0,
                raw_content="<msg><img/></msg>",
            )
            engine.locate_message_raw.return_value = (rec, [])
            owner = CallerProfile.owner_default()
            results = [
                (thumb, "image_9.png", True),
                V2Error("resource_unavailable", "synthetic outage"),
                (full, "image_9.png", False),
            ]
            with (
                mock.patch.object(manager, "_resolve_image_bytes", side_effect=results) as resolve,
                mock.patch("sightglass.v2.resources.shutil.which", return_value=None),
            ):

                def preview() -> dict:
                    row, _ = manager.resource(rec.msg_id, owner, view="preview", inline=True)
                    return row

                first = preview()
                self.assertEqual(first["variant"], "thumbnail")
                self.assertEqual(base64.b64decode(first["data_base64"]), thumb)
                # A failed recheck keeps serving the cached thumbnail.
                second = preview()
                self.assertEqual(
                    (second["variant"], second["sha256"]), ("thumbnail", first["sha256"])
                )
                third = preview()
                self.assertEqual(third["variant"], "full")
                self.assertEqual(base64.b64decode(third["data_base64"]), full)
                meta, _ = manager.resource(rec.msg_id, owner, view="meta")
                self.assertEqual(meta["variant"], "full")
                # A full image is final, so later reads come straight from the cache.
                fourth = preview()
                self.assertTrue(fourth["cached"])
                self.assertEqual(resolve.call_count, 3)

    def test_full_copy_wins_over_an_earlier_thumbnail_candidate(self) -> None:
        thumb = _png_bytes()
        full = _png_bytes() + b"\x00synthetic full image"
        with tempfile.TemporaryDirectory() as root:
            account = Path(root) / "account"
            indexed = account / "msg" / "attach" / "indexed" / "2024-12" / "Img"
            indexed.mkdir(parents=True)
            (indexed / "stem_t.dat").write_bytes(thumb)
            chat = "100@chatroom"
            digest = "ab" * 16
            hashed = account / "msg" / "attach" / hashlib.md5(chat.encode()).hexdigest()
            hashed = hashed / "2024-12" / "Img"
            hashed.mkdir(parents=True)
            (hashed / f"{digest}.dat").write_bytes(full)
            home = V2Home(Path(root) / "home")
            home.ensure_private_dirs()
            engine = mock.Mock(source_root=account / "db_storage", timezone="Asia/Shanghai")
            engine.auxiliary_shards.return_value = ("message/message_resource.db",)
            manager = V2ResourceManager(home, engine)
            rec = mock.Mock(create_time=1_735_000_000, chat_username=chat, local_id=0, rowid=5)
            spec = ResourceSpec(index=0, kind="image", declared_hash=digest)
            entry = mock.Mock(directory=("msg", "attach", "indexed", "2024-12", "Img"), stem="stem")
            index = mock.Mock(return_value=mock.Mock(entry_for=mock.Mock(return_value=entry)))
            with mock.patch("sightglass.v2.resources.NativeImageIndex", index):
                data, _, thumbnail = manager._resolve_image_bytes(rec, spec)
                self.assertEqual((data, thumbnail), (full, False))
                (hashed / f"{digest}.dat").unlink()
                data, _, thumbnail = manager._resolve_image_bytes(rec, spec)
                self.assertEqual((data, thumbnail), (thumb, True))


class KeylessBrokerTests(unittest.TestCase):
    def test_steward_preserves_occupied_socket_paths(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-bind-") as tmp:
            home = V2Home(Path(tmp) / "st")
            sentinel = Path(tmp) / "sentinel"
            sentinel.write_text("keep")
            link = Path(tmp) / "link"
            link.symlink_to(sentinel)
            active = Path(tmp) / "active.sock"
            with socket.socket(socket.AF_UNIX) as listener:
                listener.bind(str(active))
                listener.listen()
                for path in (sentinel, link, active):
                    with (
                        self.subTest(path=path.name),
                        mock.patch.dict(os.environ, SIGHTGLASS_SOCKET=str(path)),
                    ):
                        before = path.lstat()
                        svc = StewardService(
                            home, keys_override=KeyStore(db_keys={}), config_override={}
                        )
                        try:
                            with self.assertRaises(V2Error) as err:
                                svc.start()
                            self.assertEqual(err.exception.code, "socket_path_in_use")
                        finally:
                            svc.stop()
                        self.assertTrue(os.path.samestat(before, path.lstat()))
            self.assertEqual(sentinel.read_text(), "keep")

    def test_steward_recovers_stale_socket_and_preserves_replacement_on_stop(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-stop-") as tmp:
            home = V2Home(Path(tmp) / "st")
            path = Path(tmp) / "query.sock"
            with socket.socket(socket.AF_UNIX) as stale:
                stale.bind(str(path))
            svc = StewardService(home, keys_override=KeyStore(db_keys={}), config_override={})
            with mock.patch.dict(os.environ, SIGHTGLASS_SOCKET=str(path)):
                svc.start()
                try:
                    self.assertTrue(path.is_socket())
                    path.rename(path.with_suffix(".old"))
                    path.write_text("keep")
                finally:
                    svc.stop()
                svc.stop()
                self.assertEqual(path.read_text(), "keep")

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
