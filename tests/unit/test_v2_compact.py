"""Compact client projections operate only on already authorized public rows."""

from __future__ import annotations

import json
import unittest
from unittest.mock import patch

import anyio
from mcp.types import CallToolResult, TextContent

from sightglass.v2.compact import compact_rows, query_args
from sightglass.v2.ids import chat_id_for, encode_msg_id
from sightglass.v2.mcp import build_mcp_server

CHAT = chat_id_for("fixture@chatroom")


def message(number: int, **fields: object) -> dict:
    return {
        "chat_id": CHAT,
        "chat": "Synthetic reading group",
        "msg_id": encode_msg_id("fixture@chatroom", "s", (number,)),
        "time": "2025-01-02T00:00:01+08:00",
        "sender": "同名",
        "sender_id": "fixture_a",
        "kind": "text",
        "text": "第一行\n第二行",
        **fields,
    }


class CompactTests(unittest.TestCase):
    def test_defaults_and_overrides(self) -> None:
        for compact, limits in [(True, (8, 20, 3, 5, 1)), (False, (20, 100, 20, 30, 3))]:
            sessions = query_args("sessions", compact=compact, limit=None)
            read = query_args("read", compact=compact, limit=None, context=None)
            search = query_args("search", compact=compact, limit=None, window=None)
            self.assertEqual(
                (
                    sessions["limit"],
                    read["limit"],
                    read["context"],
                    search["limit"],
                    search["window"],
                ),
                limits,
            )
            self.assertEqual(
                query_args("read", compact=compact, limit=1, context=0), {"limit": 1, "context": 0}
            )
            self.assertEqual(query_args("search", compact=compact, limit=7, window=0)["window"], 0)
        for op in ("sessions", "read", "search"):
            self.assertEqual(compact_rows(op, []), [])

    def test_identity_time_replies_files_and_public_rows_survive(self) -> None:
        rows = [
            message(1),
            message(
                2,
                sender_id="fixture_b",
                kind="reply",
                reply_to={"sender": "同名", "msg_id": message(1)["msg_id"], "text": "引用"},
            ),
            message(
                3,
                sender_id="unresolved",
                sender="未核实发送方",
                kind="file",
                resources=[{"kind": "file", "index": 1, "filename": "example.txt"}],
            ),
        ]
        original = json.dumps(rows)
        (page,) = compact_rows("read", rows)
        self.assertEqual(page["chat_id"], CHAT)
        self.assertEqual(page["chat"], rows[0]["chat"])
        for small, full in zip(page["messages"], rows, strict=True):
            for key in ("time", "msg_id", "sender", "sender_id", "text"):
                self.assertEqual(small[key], full[key])
            self.assertNotIn("chat", small)
            self.assertNotIn("chat_id", small)
        self.assertEqual(page["messages"][1]["reply_to"], rows[1]["reply_to"])
        self.assertEqual(page["messages"][2]["resources"], rows[2]["resources"])
        self.assertEqual(original, json.dumps(rows))

    def test_short_text_uses_time_only_when_both_neighbors_prove_unique(self) -> None:
        rows = [
            message(i, time=f"2025-01-02T00:00:0{second}+08:00")
            for i, second in enumerate([1, 2, 3, 3, 4, 5, 6], start=1)
        ]
        rows[4].update(kind="voice", resources=[{"kind": "voice", "index": 0}])
        rows[5]["text"] = "长" * 4500
        (page,) = compact_rows("read", rows)
        texts = page["messages"]
        self.assertNotIn("msg_id", texts[1])
        self.assertEqual(texts[1]["time"], rows[1]["time"])
        for idx in (0, 2, 3, 4, 5, 6):
            self.assertEqual(texts[idx]["msg_id"], rows[idx]["msg_id"])
        self.assertTrue(texts[5]["truncated"])
        self.assertEqual(texts[5]["omitted_chars"], 404)
        self.assertEqual(texts[5]["text"], "长" * 4096 + "…[+404 chars truncated]")
        (filtered,) = compact_rows("read", rows, {"speaker": "self"})
        self.assertEqual(filtered["messages"][1]["msg_id"], rows[1]["msg_id"])

    def test_mcp_around_keeps_focus_in_an_asymmetric_read(self) -> None:
        server = build_mcp_server(profile="synthetic")
        rows = [message(i, time=f"2025-01-02T00:00:0{i}+08:00") for i in (1, 2, 3, 4)]
        anchor = rows[2]["msg_id"]

        async def run() -> None:
            with patch("sightglass.v2.mcp.execute_request", return_value=(rows, [])):
                result = await server.call_tool("wechat_read", {"chat": CHAT, "around": anchor})
                assert isinstance(result, CallToolResult) and result.structuredContent
                page = result.structuredContent["items"][0]
                self.assertEqual(page["messages"][2]["msg_id"], anchor)
                self.assertNotIn("msg_id", page["messages"][1])

        anyio.run(run)

    def test_sender_inheritance_resets_per_window_and_requires_verified_identity(self) -> None:
        rows = [
            message(1),
            message(2),
            message(3),
            message(4, sender_id="fixture_b"),
            message(5, sender_id="fixture_b", sender="新昵称"),
            message(6, sender_id="unresolved"),
            message(7, sender_id="unresolved"),
        ]
        hit = {
            "chat_id": CHAT,
            "chat": rows[0]["chat"],
            "kind": "group",
            "focus_msg_id": rows[1]["msg_id"],
            "retrieval_mode": "lexical_only",
            "messages": rows,
            "coverage": {},
        }
        (page,) = compact_rows("read", rows)
        for result in (page, *compact_rows("search", [hit, hit])):
            for index, item in enumerate(result["messages"]):
                self.assertEqual(item["sender"], rows[index]["sender"])
                if index in (1, 2):
                    self.assertNotIn("sender_id", item)
                else:
                    self.assertEqual(item["sender_id"], rows[index]["sender_id"])
                self.assertEqual(item["msg_id"], rows[index]["msg_id"])

    def test_search_without_edge_evidence_keeps_both_edges_and_actual_focus(self) -> None:
        rows = [message(i, time=f"2025-01-02T00:00:0{i}+08:00") for i in range(1, 6)]
        hit = {
            "chat_id": CHAT,
            "chat": rows[0]["chat"],
            "kind": "group",
            "focus_msg_id": rows[1]["msg_id"],
            "retrieval_mode": "lexical_only",
            "messages": rows,
            "coverage": {},
        }
        (result,) = compact_rows("search", [hit])
        self.assertEqual(
            [m.get("msg_id") for m in result["messages"]],
            [rows[0]["msg_id"], rows[1]["msg_id"], None, None, rows[4]["msg_id"]],
        )
        (timestamp,) = compact_rows("read", rows, {"around": rows[2]["time"]})
        self.assertEqual(timestamp["messages"][2]["msg_id"], rows[2]["msg_id"])

    def test_search_anchors_survive_empty_hydration_and_repeated_coverage(self) -> None:
        hit = {
            "chat_id": CHAT,
            "chat": "Synthetic reading group",
            "kind": "group",
            "focus_msg_id": message(3)["msg_id"],
            "score": 0.5,
            "retrieval_mode": "lexical_only",
            "messages": [],
            "coverage": {"scope": "all", "indexed_windows": 2},
            "read_around": {"chat_id": CHAT, "around": message(3)["msg_id"], "context": 20},
        }
        window = [message(i, time=f"2025-01-02T00:00:0{i}+08:00") for i in (2, 3, 4)]
        first, second = compact_rows("search", [hit, {**hit, "messages": window}])
        self.assertEqual(first["coverage"], hit["coverage"])
        self.assertEqual(first["messages"], [])
        self.assertEqual(first["focus_msg_id"], hit["focus_msg_id"])
        self.assertEqual(second["messages"][1]["msg_id"], second["focus_msg_id"])
        self.assertNotIn("coverage", second)

    def test_preview_and_authorized_fields_survive_projection(self) -> None:
        quote = {"msg_id": None, "sender": "同名", "text": "引" * 257}
        link = {"display_url": "https://example.test/page", "description": "摘要"}
        raw_link = {**link, "url": "https://example.test/page?demo=1"}
        many_items = [{"text": f"转发{i}"} for i in range(10)]
        rows = [
            message(1, kind="reply", text="长" * 4097, reply_to=quote),
            message(2, kind="text", text="中" * 1025),
            message(3, kind="link", link=link),
            message(4, kind="link", link=raw_link),
            message(
                5,
                kind="forwarded_chat",
                forwarded_items=many_items,
                forwarded_meta={"total_count": 10, "returned_count": 10, "truncated": False},
            ),
            message(6, kind="voice", text="转写内容", derived=True),
        ]
        (page,) = compact_rows("read", rows)
        reply, medium, redacted, raw, forwarded, voice = page["messages"]
        self.assertEqual(reply["msg_id"], rows[0]["msg_id"])
        self.assertEqual(reply["text"], "长" * 4096 + "…[+1 chars truncated]")
        self.assertTrue(reply["truncated"])
        self.assertEqual(reply["omitted_chars"], 1)
        self.assertEqual(
            reply["reply_to"],
            {
                **quote,
                "text": "引" * 256 + "…[+1 chars truncated]",
                "truncated": True,
                "omitted_chars": 1,
            },
        )
        self.assertEqual(len(quote["text"]), 257)
        self.assertEqual(medium["text"], "中" * 1025)
        self.assertNotIn("truncated", medium)
        self.assertEqual(redacted["link"], link)
        self.assertEqual(raw["link"], raw_link)
        self.assertEqual(len(forwarded["forwarded_items"]), 8)
        self.assertTrue(forwarded["forwarded_meta"]["truncated"])
        self.assertEqual(forwarded["forwarded_meta"]["returned_count"], 8)
        self.assertEqual(voice["derived"], True)
        self.assertEqual(voice["text"], "转写内容")

        # Single-anchor expansion with context=0 never truncates text, quote, or forwards.
        (expanded_reply,) = compact_rows(
            "read", [rows[0]], {"around": rows[0]["msg_id"], "context": 0}
        )
        exp_msg = expanded_reply["messages"][0]
        self.assertEqual(exp_msg["text"], "长" * 4097)
        self.assertNotIn("truncated", exp_msg)
        self.assertEqual(exp_msg["reply_to"]["text"], "引" * 257)
        self.assertNotIn("truncated", exp_msg["reply_to"])

        (expanded_fwd,) = compact_rows(
            "read", [rows[4]], {"around": rows[4]["msg_id"], "context": 0}
        )
        self.assertEqual(len(expanded_fwd["messages"][0]["forwarded_items"]), 10)
        self.assertFalse(expanded_fwd["messages"][0]["forwarded_meta"]["truncated"])

        # Search compact still clips at 1024 chars with inline tail and omitted_chars.
        hit = {
            "chat_id": CHAT,
            "chat": "Synthetic reading group",
            "kind": "group",
            "focus_msg_id": rows[1]["msg_id"],
            "retrieval_mode": "lexical_only",
            "coverage": {"scope": "all"},
            "messages": [rows[1]],
        }
        (search_hit,) = compact_rows("search", [hit])
        sm = search_hit["messages"][0]
        self.assertTrue(sm["truncated"])
        self.assertEqual(sm["omitted_chars"], 1)
        self.assertEqual(sm["text"], "中" * 1024 + "…[+1 chars truncated]")

    def test_mcp_projects_on_client_preserving_full_output_and_warnings(self) -> None:
        server = build_mcp_server(profile="synthetic")
        rows = [message(1), message(2)]
        warnings = [{"warning": "synthetic_warning"}]

        async def run() -> None:
            with patch("sightglass.v2.mcp.execute_request", return_value=(rows, warnings)) as call:
                for compact, arguments in [(True, {}), (False, {"compact": False})]:
                    result = await server.call_tool("wechat_read", {"chat": CHAT, **arguments})
                    request = call.call_args.args[1]
                    self.assertEqual(request["args"]["limit"], 20 if compact else 100)
                    self.assertEqual(request["profile"], "synthetic")
                    self.assertNotIn("compact", request["args"])
                    payload = {
                        "items": compact_rows("read", rows) if compact else rows,
                        "warnings": warnings,
                    }
                    assert isinstance(result, CallToolResult)
                    self.assertEqual(result.structuredContent, payload)
                    content = result.content[0]
                    assert isinstance(content, TextContent)
                    self.assertEqual(json.loads(content.text), payload)
                    self.assertNotIn("\n", content.text)

        anyio.run(run)
