"""Fresh discovery across a real stdio bridge and generated Core/Edge."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import unittest
from contextlib import closing
from pathlib import Path

import anyio
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import TextContent

from sightglass.model.repositories import WindowRepository
from sightglass.reader.service import ReaderService
from sightglass.runtime.capture_core import CoreCapture
from sightglass.runtime.config import ConfigStore
from sightglass.source.synthetic import _row
from tests.integration import test_daily_recents as daily


class FreshRetrievalStdioTests(unittest.TestCase):
    root: Path
    source_root: Path
    baseline: ReaderService
    store: ConfigStore
    core: CoreCapture
    group: str
    repository: WindowRepository

    setUp = daily.DailyRecentsTests.setUp
    start_edge = daily.DailyRecentsTests.start_edge
    stop_edge = daily.DailyRecentsTests.stop_edge
    start_daemon = daily.DailyRecentsTests.start_daemon
    stop_daemon = daily.DailyRecentsTests.stop_daemon
    client = daily.DailyRecentsTests.client
    prepare_catalog_daemon = daily.DailyRecentsTests.prepare_catalog_daemon

    def test_fresh_discovery_delivers_both_complete_urls(self):
        urls = (
            "https://pair-alpha.example/catalog/?key=synthetic#alpha",
            "https://pair-beta.example/garden/?key=synthetic#beta",
        )
        query = "synthetic project pair"
        with closing(sqlite3.connect(self.source_root / "messages-1.db")) as connection:
            for index, url in enumerate(urls):
                row = _row(
                    f"synthetic-fresh-link-{index}", "conv_group",
                    f"2026-10-30T00:00:0{index}+00:00", index + 1, 10_001 + index,
                    1, f"{query} note {index} {url}", sender="wxid_demo_member",
                )
                connection.execute(
                    f"INSERT INTO messages({','.join(row)}) VALUES({','.join('?' for _ in row)})",
                    tuple(row.values()),
                )
            connection.commit()
        self.baseline.sync_source_once(initial_tail=200)
        self.prepare_catalog_daemon()
        env = {**os.environ, "SIGHTGLASS_CONFIG": str(self.store.path),
               "SIGHTGLASS_SYNTHETIC_TEST_SECRETS": "1",
               "SIGHTGLASS_TEST_READER_TOKEN": "synthetic-reader",
               "SIGHTGLASS_TEST_OPERATOR_TOKEN": "synthetic-operator"}

        async def exercise():
            process = StdioServerParameters(
                command=sys.executable, args=["-m", "sightglass.mcp.server"], env=env,
            )
            with (self.root / "discovery-stdio.stderr").open("w") as log:
                async with stdio_client(process, errlog=log) as streams:
                    async with ClientSession(*streams) as session:
                        await session.initialize()

                        async def call(name, args, error=None):
                            result = await session.call_tool(name, args)
                            payload = result.structuredContent
                            if payload is None:
                                content = result.content[0]
                                assert isinstance(content, TextContent)
                                payload = json.loads(content.text)
                            if error is not None:
                                self.assertTrue(result.isError, payload)
                                self.assertEqual(payload.get("code"), error, payload)
                            else:
                                self.assertFalse(result.isError, payload)
                                self.assertIsNone(payload.get("code"), payload)
                            return payload

                        for tool, text_key, search, optional in (
                            ("wechat_find_links", "query", "pair-",
                             ("conversation_ids", "hints", "domains")),
                            ("wechat_retrieve", "concept", query,
                             ("conversation_ids", "hints", "participant_ids", "kinds")),
                        ):
                            arguments = {text_key: search, "view": "fresh"}
                            for arrays in (
                                {}, dict.fromkeys(optional), {field: [] for field in optional},
                                {"conversation_ids": [self.group]},
                            ):
                                result = await call(tool, {**arguments, **arrays})
                                self.assertEqual(result["freshness"], "live_validated")
                                self.assertEqual(result["source_receipt"]["view"], "fresh")
                                self.assertTrue(result["source_receipt"]["freshness"]
                                                ["live_refresh_confirmed"])
                                links = (result["items"] if tool == "wechat_find_links"
                                         else result["contexts"][0]["links"])
                                self.assertCountEqual([link["raw_url"] for link in links], urls)
                                for link in links:
                                    index = urls.index(link["raw_url"])
                                    self.assertEqual(link["normalized_url"], urls[index])
                                    self.assertEqual(link["ordinal"], 0)
                                    self.assertTrue(link["link_id"])
                                    row = self.repository.message_position_row(link["message_id"])
                                    assert row is not None
                                    self.assertEqual(row["source_message_id"],
                                                     f"synthetic-fresh-link-{index}")
                                    page = await call("wechat_read_messages", {
                                        "mode": "context", "anchor": link["context_anchor"],
                                        "before": 0, "after": 0, "refresh": True,
                                    })
                                    self.assertEqual(page["messages"][0][0], link["message_id"])
                                    self.assertIn(f"{query} note {index}", page["messages"][0][4])
                            await call(tool, {**arguments, "hints": ["x" * 201]}, "QUERY_INVALID")
                            invalid = await session.call_tool(tool, {**arguments, "hints": [123]})
                            self.assertTrue(invalid.isError)

                        lookup = {"query": "pair-", "view": "fresh", "limit": 1}
                        first = await call("wechat_find_links", lookup)
                        cursor = first["page"]["next_cursor"]
                        self.assertTrue(cursor)
                        second = await call(
                            "wechat_find_links", {**lookup, "cursor": cursor, "hints": []},
                        )
                        self.assertCountEqual(
                            [first["items"][0]["raw_url"], second["items"][0]["raw_url"]], urls,
                        )
                        self.assertFalse(second["page"]["has_more"])

                        self.stop_edge()
                        with self.core.broker._condition:
                            self.assertTrue(self.core.broker._condition.wait_for(
                                lambda: not self.core.broker.connected, 2))
                        await call("wechat_find_links", {**lookup, "cursor": cursor},
                                   "SERVICE_UNAVAILABLE")
                        await call("wechat_retrieve", {"concept": query, "view": "fresh"},
                                   "SERVICE_UNAVAILABLE")
                        replica = await call("wechat_retrieve", {"concept": query})
                        self.assertEqual(replica["source_receipt"]["view"], "replica")

        anyio.run(exercise)
