"""Portable unit tests for Sightglass v2 dialogue-window hybrid search (V2-M3)."""

from __future__ import annotations

import json
import math
import tempfile
import unittest
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

import httpx

from sightglass.v2 import search as search_module
from sightglass.v2.config import CallerProfile, V2Home
from sightglass.v2.engine import ConversationEntry, RawMessageRecord
from sightglass.v2.errors import V2Error
from sightglass.v2.ids import chat_id_for, encode_msg_id
from sightglass.v2.search import (
    V2SearchIndex,
    _http_rerank,
    cosine_scores_f16,
    pack_f16,
    slice_conversation_windows,
    tokenize_for_fts,
    tokenize_query_for_fts,
    validate_endpoint_tier,
)


def _rec(
    entry: ConversationEntry,
    seq: int,
    ts: int,
    text: str,
    *,
    sender_id: str = "wxid_a",
    sender_name: str = "友人甲",
) -> RawMessageRecord:
    return RawMessageRecord(
        shard="message/message_0.db",
        chat_username=entry.username,
        chat_id=entry.chat_id,
        chat_name=entry.name,
        is_group=entry.kind == "group",
        rowid=seq,
        local_id=seq,
        server_id=1000 + seq,
        local_type=1,
        sort_seq=seq,
        create_time=ts,
        status=0,
        raw_content=text,
        content_type=0,
        packed_info_data=None,
        real_sender_id=1,
        mapped_sender=sender_id,
        msg_id=encode_msg_id(entry.username, "s", (1000 + seq,)),
        sender_id=sender_id,
        sender_name=sender_name,
    )


class _FakeEngine:
    def __init__(
        self, entries: list[ConversationEntry], records: dict[str, list[RawMessageRecord]]
    ) -> None:
        self.timezone = "Asia/Shanghai"
        self.generation = "gen_synthetic_1"
        self._entries = entries
        self._records = records

    def snapshot_generation_id(self) -> str:
        return self.generation

    def chat_tail_signature(self, entry: ConversationEntry) -> str:
        items = self._records.get(entry.username, [])
        tail = items[-1] if items else None
        return f"v2tail:{tail.msg_id if tail else 'empty'}:{len(items)}"

    def catalog_entries(
        self, _profile: CallerProfile
    ) -> tuple[list[ConversationEntry], list[dict[str, Any]]]:
        return list(self._entries), []

    @staticmethod
    def _sort_tuple(rec: RawMessageRecord) -> tuple[int, int, str, int]:
        return (rec.create_time, rec.sort_seq, rec.shard, rec.rowid)

    def read_records_range(
        self,
        entry: ConversationEntry,
        *,
        after_ts: int | None = None,
        before_ts: int | None = None,
        limit: int | None = None,
        desc: bool = False,
    ) -> list[RawMessageRecord]:
        items = list(self._records.get(entry.username, []))
        if after_ts is not None:
            items = [r for r in items if r.create_time >= after_ts]
        if before_ts is not None:
            items = [r for r in items if r.create_time <= before_ts]
        items.sort(key=self._sort_tuple, reverse=desc)
        if limit is not None:
            items = items[:limit]
        return items

    def read(
        self,
        chat: str,
        _profile: CallerProfile,
        *,
        around: str | None = None,
        context: int = 3,
        raw_urls: bool = False,
        time_hints: bool = False,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        del raw_urls, time_hints
        items = self._records.get(chat, [])
        if not items or not around:
            return [], []
        idx = next((i for i, r in enumerate(items) if r.msg_id == around), 0)
        lo = max(0, idx - context)
        hi = min(len(items), idx + context + 1)
        return (
            [
                {
                    "msg_id": r.msg_id,
                    "chat_id": r.chat_id,
                    "sender": r.sender_name,
                    "text": str(r.raw_content),
                }
                for r in items[lo:hi]
            ],
            [],
        )


class WindowSlicerAndVectorTests(unittest.TestCase):
    def test_20min_gap_split_and_overlap_slicing(self) -> None:
        entry = ConversationEntry(
            username="100@chatroom",
            chat_id=chat_id_for("100@chatroom"),
            kind="group",
            name="读书群",
            nickname="读书群",
            remark="",
            last_timestamp=1_735_005_000,
            unread_count=0,
            shards=("message/message_0.db",),
        )
        # 18 contiguous messages (10s apart) -> splits at 15 with 2-msg overlap -> 2 windows,
        # then a >20 min gap -> 3rd window without overlap.
        base = 1_735_000_000
        recs = [_rec(entry, i, base + i * 10, f"讨论第{i}条内容") for i in range(1, 19)]
        recs.append(_rec(entry, 19, base + 2000, "隔了半小时后的新话题"))
        wins = slice_conversation_windows(
            entry, recs, tz_name="Asia/Shanghai", shard_generation="gen1"
        )
        self.assertEqual(len(wins), 3)
        self.assertEqual(len(wins[0].msg_ids), 15)
        self.assertEqual(wins[1].msg_ids[:2], wins[0].msg_ids[-2:])
        self.assertEqual(len(wins[2].msg_ids), 1)

    def test_tokenizer_emits_cjk_123_grams_and_ascii(self) -> None:
        toks = set(tokenize_for_fts("快来看 SQLCipher-v4 协议"))
        for expected in ("c_快", "c_快来", "c_快来看", "w_sqlcipher-v4", "c_协", "c_协议"):
            self.assertIn(expected, toks)

    def test_query_tokenizer_omits_1grams_for_multichar_cjk(self) -> None:
        self.assertEqual(tokenize_query_for_fts("的"), ["c_的"])
        phrase_toks = set(tokenize_query_for_fts("香港的申请"))
        self.assertNotIn("c_的", phrase_toks)
        for expected in ("c_香港", "c_港的", "c_的申", "c_申请", "c_香港的", "c_的申请"):
            self.assertIn(expected, phrase_toks)

    def test_float16_cosine_scan_accuracy(self) -> None:
        v0 = [1.0, 0.0, 0.0, 0.0]
        v1 = [0.0, 1.0, 0.0, 0.0]
        v2 = [0.6, 0.8, 0.0, 0.0]
        blob = pack_f16(v0) + pack_f16(v1) + pack_f16(v2)
        scores = cosine_scores_f16(blob, 3, 4, [1.0, 0.0, 0.0, 0.0])
        self.assertTrue(math.isclose(scores[0], 1.0, abs_tol=1e-2))
        self.assertTrue(math.isclose(scores[1], 0.0, abs_tol=1e-2))
        self.assertTrue(math.isclose(scores[2], 0.6, abs_tol=1e-2))

    def test_tier_privacy_gates(self) -> None:
        validate_endpoint_tier("http://127.0.0.1:18136/v1/embeddings", "tier1")
        validate_endpoint_tier("http://100.64.1.2:8080/v1/embeddings", "tier2")
        validate_endpoint_tier("https://mac.tail123.ts.net/v1/embeddings", "tier2")
        validate_endpoint_tier("http://192.168.1.9:8000/v1/embeddings", "tier2")
        with self.assertRaises(V2Error) as caught:
            validate_endpoint_tier("https://api.example.com/v1/embeddings", "tier2")
        self.assertEqual(caught.exception.code, "semantic_privacy_violation")
        with self.assertRaises(V2Error):
            validate_endpoint_tier("https://api.example.com/v1/embeddings", "tier1")

    def test_private_inference_connects_directly_with_proxy_env(self) -> None:
        # Inspect the actual connection target without opening a network connection.
        with (
            mock.patch.dict("os.environ", {"HTTP_PROXY": "http://proxy.invalid:8080"}, clear=True),
            mock.patch("socket.create_connection", side_effect=OSError("synthetic")) as connect,
        ):
            for tier, host in (("tier1", "127.0.0.1"), ("tier2", "192.168.1.9")):
                cfg = {"tier": tier, "endpoint": f"http://{host}:9000/"}
                with self.subTest(tier=tier):
                    with self.assertRaises(V2Error):
                        search_module._http_embed(cfg, ["synthetic"])
                    with self.assertRaises(V2Error):
                        _http_rerank(cfg, "query", ["synthetic"])
                    self.assertEqual(
                        [c.args[0] for c in connect.call_args_list], [(host, 9000)] * 2
                    )
                    connect.reset_mock()


class HybridSearchBehaviorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="sg-srch-")
        self.home = V2Home(Path(self.tmp.name) / "home")
        self.home.ensure_private_dirs()
        self.direct = ConversationEntry(
            username="wxid_friend",
            chat_id=chat_id_for("wxid_friend"),
            kind="direct",
            name="友人甲",
            nickname="友人甲",
            remark="",
            last_timestamp=1_735_000_100,
            unread_count=0,
            shards=("message/message_0.db",),
        )
        self.group = ConversationEntry(
            username="200@chatroom",
            chat_id=chat_id_for("200@chatroom"),
            kind="group",
            name="读书群",
            nickname="读书群",
            remark="",
            last_timestamp=1_735_000_200,
            unread_count=0,
            shards=("message/message_0.db",),
        )
        ts = 1_735_000_000
        self.records = {
            self.direct.username: [
                _rec(
                    self.direct,
                    1,
                    ts + 10,
                    "昨晚聊到架构迁移和快照备份方案，准备用APFS克隆",
                ),
            ],
            self.group.username: [
                _rec(
                    self.group,
                    2,
                    ts + 20,
                    "今天改方案改到破防了，彻底绷不住",
                ),
                _rec(
                    self.group,
                    3,
                    ts + 3000,
                    "午饭去吃拉面吧，顺便聊聊周末电影",
                ),
            ],
        }
        self.engine = _FakeEngine([self.direct, self.group], self.records)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _search(self, idx: V2SearchIndex, **kwargs: Any) -> list[dict[str, Any]]:
        profile = kwargs.pop("profile", CallerProfile.owner_default())
        return idx.search(self.engine, "方案", profile, days=0, **kwargs)[0]  # type: ignore[arg-type]

    @staticmethod
    def _http_send(
        calls: list[tuple[str, dict[str, Any]]],
    ) -> Callable[..., httpx.Response]:
        def send(_client: Any, request: httpx.Request, **_kwargs: Any) -> httpx.Response:
            body = json.loads(request.content)
            calls.append((str(request.url), body))
            if "input" in body:
                data = [{"index": i, "embedding": [1.0, 0.0]} for i in range(len(body["input"]))]
                return httpx.Response(200, json={"data": data}, request=request)
            # Reverse the submitted order to distinguish a real rerank from a no-op.
            results = [{"index": i, "score": i} for i in range(len(body["documents"]))]
            return httpx.Response(200, json={"results": results}, request=request)

        return send

    def test_tier3_rerank_filters_each_chat_for_explicit_and_auto_requests(self) -> None:
        endpoint = {"tier": "tier3", "endpoint": "https://synthetic.invalid/v1/rerank"}
        cases = (
            (None, set()),
            ([], set()),
            (["", " wxid_friend", 7, "*", self.group.name], set()),
            ([self.direct.username], {"direct"}),
            ([self.group.chat_id], {"group"}),
            ([self.direct.chat_id, self.group.username], {"direct", "group"}),
        )
        for allowlist, allowed in cases:
            for mode in ("lexical", "auto"):
                with self.subTest(allowlist=allowlist, mode=mode):
                    semantic: dict[str, Any] = {"rerank": endpoint, "rerank_default": True}
                    if allowlist is not None:
                        semantic["egress_allowlist"] = allowlist
                    idx = V2SearchIndex(self.home, config={"semantic": semantic})
                    calls: list[tuple[str, dict[str, Any]]] = []
                    with mock.patch("httpx.Client.send", new=self._http_send(calls)):
                        rows = self._search(idx, mode=mode, rerank=mode == "lexical")
                    self.assertEqual(len(calls), 1 if allowed else 0)
                    docs = [doc for _, body in calls for doc in body["documents"]]
                    self.assertEqual(len(docs), len(allowed))
                    self.assertEqual(any("架构迁移" in d for d in docs), "direct" in allowed)
                    self.assertEqual(any("破防" in d for d in docs), "group" in allowed)
                    self.assertEqual({row["kind"] for row in rows}, {"direct", "group"})
                    for row in rows:
                        expected = "lexical_reranked" if row["kind"] in allowed else "lexical_only"
                        self.assertEqual(row["retrieval_mode"], expected)

    def test_local_rerank_uses_its_own_tier_and_respects_top_n(self) -> None:
        for tier in ("tier1", "tier2"):
            with self.subTest(tier=tier):
                config = {
                    "semantic": {"embed": {"tier": "tier3"}, "rerank": {"tier": tier, "top_n": 1}}
                }
                rerank = mock.Mock(return_value=[0.9])
                idx = V2SearchIndex(self.home, config=config, rerank_fn=rerank)
                rows = self._search(idx, mode="lexical", rerank=True)
                self.assertEqual(len(rerank.call_args.args[1]), 1)
                self.assertEqual(
                    [r["retrieval_mode"] for r in rows], ["lexical_reranked", "lexical_only"]
                )

    def test_tier3_rerank_only_swaps_allowed_positions(self) -> None:
        extra = replace(
            self.direct, username="wxid_friend2", chat_id=chat_id_for("wxid_friend2"), name="友人乙"
        )
        self.records[self.direct.username] = [_rec(self.direct, 1, 1_735_000_010, "方案A")]
        self.records[extra.username] = [
            _rec(extra, 5, 1_735_000_400, "第二个方案讨论在私聊里继续，准备写迁移清单")
        ]
        self.engine = _FakeEngine([self.direct, self.group, extra], self.records)
        semantic = {
            "embed": {"tier": "tier1"},
            "rerank": {"tier": "tier3", "endpoint": "https://synthetic.invalid/v1/rerank"},
            "egress_allowlist": [self.direct.username, extra.chat_id],
        }
        idx = V2SearchIndex(self.home, config={"semantic": semantic})
        baseline = self._search(idx, mode="lexical")
        self.assertEqual([r["kind"] for r in baseline], ["direct", "group", "direct"])
        calls: list[tuple[str, dict[str, Any]]] = []
        with mock.patch("httpx.Client.send", new=self._http_send(calls)):
            rows = self._search(idx, mode="lexical", rerank=True)
        self.assertEqual(len(calls), 1)
        body = calls[0][1]
        self.assertEqual(body["query"], "方案")
        self.assertEqual(len(body["documents"]), 2)
        self.assertNotIn("破防", str(body))
        self.assertEqual(rows[1], baseline[1])
        self.assertEqual([r["chat_id"] for r in rows], [r["chat_id"] for r in reversed(baseline)])
        self.assertIn("迁移清单", rows[0]["messages"][0]["text"])
        self.assertIn("方案A", rows[2]["messages"][0]["text"])

    def test_tier3_query_requires_allowed_vectors_in_scope(self) -> None:
        embed = {"tier": "tier3", "endpoint": "https://synthetic.invalid/v1/embeddings"}
        cfg = {"semantic": {"embed": embed, "egress_allowlist": [self.group.username]}}
        idx = V2SearchIndex(self.home, config=cfg)
        calls: list[tuple[str, dict[str, Any]]] = []
        with mock.patch("httpx.Client.send", new=self._http_send(calls)):
            receipt = idx.sync_windows(self.engine, embed=True)  # type: ignore[arg-type]
            self.assertEqual(receipt["embedded_windows"], 2)
            calls.clear()
            peer = CallerProfile(
                name="peer", mode="allowlist", allow_chats=frozenset({self.direct.chat_id})
            )
            for filters in (
                {"scope": "direct"},
                {"chats": [self.direct.username]},
                {"profile": peer},
            ):
                rows = self._search(idx, mode="auto", **filters)
                self.assertEqual([r["retrieval_mode"] for r in rows], ["lexical_only"])
            self.assertEqual(self._search(idx, mode="semantic", scope="direct"), [])
            self.assertEqual(calls, [])
            rows = self._search(idx, mode="semantic")
            self.assertEqual([body["input"] for _, body in calls], [["方案"]])
            self.assertEqual([r["kind"] for r in rows], ["group", "group"])
            idx.update_config({"semantic": {"embed": embed, "egress_allowlist": []}})
            calls.clear()
            revoked = self._search(idx, mode="hybrid")
            self.assertEqual(calls, [])
            self.assertEqual([r["retrieval_mode"] for r in revoked], ["lexical_only"] * 2)

    def test_reload_cannot_redirect_selected_text_or_continue_backfill(self) -> None:
        for operation in ("rerank", "backfill", "query"):
            with self.subTest(operation=operation):
                key = "rerank" if operation == "rerank" else "embed"
                local = {"tier": "tier1", "endpoint": "http://127.0.0.1:9000", "batch_size": 1}
                remote = {"tier": "tier3", "endpoint": "https://synthetic.invalid"}
                idx = V2SearchIndex(self.home, config={"semantic": {key: local}})
                idx.sync_windows(self.engine, rebuild=True)  # type: ignore[arg-type]
                calls: list[tuple[str, dict[str, Any]]] = []
                with mock.patch("httpx.Client.send", new=self._http_send(calls)):
                    if operation == "query":
                        idx.embed_missing()
                        calls.clear()
                        target, method = idx, "_window_allowed"
                    else:
                        target, method = search_module, "clean_index_text"
                    original = getattr(target, method)

                    def reload(*args: Any, **kwargs: Any) -> Any:
                        idx.update_config({"semantic": {key: remote, "egress_allowlist": []}})
                        return original(*args, **kwargs)

                    with mock.patch.object(target, method, side_effect=reload) as switch:
                        if operation == "backfill":
                            self.assertEqual(idx.embed_missing(), 1)
                        elif operation == "query":
                            self.assertTrue(self._search(idx, mode="semantic", auto_sync=False))
                        else:
                            self.assertTrue(
                                self._search(idx, mode="lexical", rerank=True, auto_sync=False)
                            )
                        self.assertTrue(switch.called)
                expected = 2 if operation == "rerank" else 1
                self.assertEqual([url for url, _ in calls], [local["endpoint"]] * expected)

    def test_old_window_native_payloads_stay_out_of_both_model_inputs(self) -> None:
        embedded: list[str] = []
        ranked: list[str] = []

        def encode(texts: Sequence[str]) -> list[list[float]]:
            embedded.extend(texts)
            return [[1.0, 0.0] for _ in texts]

        def rerank(_query: str, docs: Sequence[str]) -> list[float]:
            ranked.extend(docs)
            return [1.0] * len(docs)

        idx = V2SearchIndex(self.home, config={}, embed_fn=encode, rerank_fn=rerank)
        idx.sync_windows(self.engine, embed=False)  # type: ignore[arg-type]
        legacy = (
            '[00:01] Example: 架构 ↪ <msg><videomsg aeskey="fixture" cdnvideourl="truncat\n'
            '[00:02] System: <?xml version="1.0"?><sysmsg type="revokemsg"><revokemsg>'
            "<session>fixture</session><content>示例撤回了一条消息</content></revokemsg></sysmsg>\n"
            "[00:03] Example: 普通文本 <code>example</code> 和 <img> 标签"
        )
        conn = idx._connect()
        try:
            conn.execute("UPDATE windows SET rendered_text = ?", (legacy,))
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(idx.embed_missing(), 3)
        idx.search(
            self.engine,  # type: ignore[arg-type]
            "架构",
            CallerProfile.owner_default(),
            days=0,
            mode="lexical",
            rerank=True,
        )
        for documents in (embedded, ranked):
            self.assertTrue(documents)
            for doc in documents:
                self.assertIn("架构 ↪ [video]", doc)
                self.assertIn("示例撤回了一条消息", doc)
                self.assertIn("普通文本 <code>example</code> 和 <img> 标签", doc)
                self.assertNotRegex(doc, r"fixture|aeskey|cdnvideo|<msg|<sysmsg|<\?xml")

    def test_scope_all_relaxed_or_strict_and_missing_dense_degrades(self) -> None:
        idx = V2SearchIndex(self.home, config={"timezone": "Asia/Shanghai"})
        # Default auto without dense index explicitly degrades to lexical_only and covers direct.
        rows, warns = idx.search(
            self.engine,  # type: ignore[arg-type]
            "架构迁移 APFS 未出现同义词",
            CallerProfile.owner_default(),
            days=0,
            mode="hybrid",
        )
        self.assertGreaterEqual(len(rows), 1)
        self.assertEqual(rows[0]["kind"], "direct")
        self.assertEqual(rows[0]["retrieval_mode"], "lexical_only")
        self.assertEqual(rows[0]["read_around"]["chat_id"], self.direct.chat_id)
        self.assertTrue(any(w["warning"] == "semantic_degraded" for w in warns))

        # Strict lexical AND rejects query containing an absent token.
        strict_rows, strict_warns = idx.search(
            self.engine,  # type: ignore[arg-type]
            "架构迁移 不存在的词",
            CallerProfile.owner_default(),
            days=0,
            mode="lexical",
        )
        self.assertEqual(strict_rows, [])
        self.assertTrue(any(w["warning"] == "search_empty_within_window" for w in strict_warns))

    def test_dense_rrf_and_reranker_lift_zero_overlap_synonym(self) -> None:
        def fake_embed(texts: Sequence[str]) -> list[list[float]]:
            vecs: list[list[float]] = []
            for t in texts:
                if any(k in t for k in ("破防", "绷不住", "情绪崩溃", "吐槽")):
                    vecs.append([1.0, 0.0, 0.0, 0.0])
                elif "架构" in t:
                    vecs.append([0.0, 1.0, 0.0, 0.0])
                else:
                    vecs.append([0.0, 0.0, 1.0, 0.0])
            return vecs

        def fake_rerank(_query: str, docs: Sequence[str]) -> list[float]:
            return [0.99 if "破防" in d else 0.1 for d in docs]

        idx = V2SearchIndex(
            self.home,
            config={"timezone": "Asia/Shanghai"},
            embed_fn=fake_embed,
            rerank_fn=fake_rerank,
        )
        receipt = idx.sync_windows(self.engine, embed=True)  # type: ignore[arg-type]
        self.assertEqual(receipt["embedded_windows"], 3)

        rows, _ = idx.search(
            self.engine,  # type: ignore[arg-type]
            "情绪崩溃吐槽",
            CallerProfile.owner_default(),
            days=0,
            mode="hybrid",
            rerank=True,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["kind"], "group")
        self.assertEqual(rows[0]["retrieval_mode"], "hybrid_reranked")
        self.assertIn("破防", rows[0]["messages"][0]["text"])

    def test_tier3_enforces_egress_allowlist(self) -> None:
        seen_texts: list[str] = []

        def fake_embed(texts: Sequence[str]) -> list[list[float]]:
            seen_texts.extend(texts)
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

        idx = V2SearchIndex(
            self.home,
            config={
                "semantic": {
                    "embed": {"tier": "tier3", "model": "ext-embed"},
                    "egress_allowlist": [self.direct.username],
                }
            },
            embed_fn=fake_embed,
        )
        receipt = idx.sync_windows(self.engine, embed=True)  # type: ignore[arg-type]
        self.assertEqual(receipt["embedded_windows"], 1)
        self.assertTrue(all("破防" not in t and "拉面" not in t for t in seen_texts))

    def test_embed_profile_skips_chats_that_profile_cannot_read(self) -> None:
        seen_texts: list[str] = []

        def fake_embed(texts: Sequence[str]) -> list[list[float]]:
            seen_texts.extend(texts)
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

        config: dict[str, Any] = {
            "profiles": {
                "reader": {"mode": "all_except_denylist", "deny_chats": [self.group.chat_id]}
            },
            "semantic": {"embed": {"tier": "tier1", "model": "fake", "profile": "reader"}},
        }
        idx = V2SearchIndex(self.home, config=config, embed_fn=fake_embed)
        receipt = idx.sync_windows(self.engine, embed=True)  # type: ignore[arg-type]
        self.assertEqual(receipt["total_windows"], 3)
        self.assertEqual(receipt["embedded_windows"], 1)
        self.assertEqual(receipt["dense_windows"], 1)
        self.assertTrue(any("架构迁移" in t for t in seen_texts))
        self.assertTrue(all("破防" not in t and "拉面" not in t for t in seen_texts))

        # Excluded chats stay searchable by keyword for callers that may read them.
        rows, _ = idx.search(
            self.engine,  # type: ignore[arg-type]
            "拉面",
            CallerProfile.owner_default(),
            days=0,
            mode="lexical",
            auto_sync=False,
        )
        self.assertEqual([row["chat_id"] for row in rows], [self.group.chat_id])

        # Removing the profile on reload lets the next backfill embed the skipped windows.
        idx.update_config({"semantic": {"embed": {"tier": "tier1", "model": "fake"}}})
        self.assertEqual(idx.embed_missing(), 2)

    def test_embed_profile_drops_vectors_it_no_longer_permits(self) -> None:
        def fake_embed(texts: Sequence[str]) -> list[list[float]]:
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

        embed = {"tier": "tier1", "model": "fake"}
        idx = V2SearchIndex(self.home, config={"semantic": {"embed": embed}}, embed_fn=fake_embed)
        self.assertEqual(idx.sync_windows(self.engine, embed=True)["dense_windows"], 3)  # type: ignore[arg-type]
        stride = 4 * 2

        def slots() -> dict[str, int]:
            conn = idx._connect()
            try:
                return {
                    str(row["window_id"]): int(row["vec_slot"])
                    for row in conn.execute("SELECT window_id, vec_slot FROM windows")
                }
            finally:
                conn.close()

        def chat_of(window_id: str) -> str:
            conn = idx._connect()
            try:
                row = conn.execute(
                    "SELECT chat_id FROM windows WHERE window_id = ?", (window_id,)
                ).fetchone()
                return str(row["chat_id"])
            finally:
                conn.close()

        before = slots()
        raw_before = idx.vec_path.read_bytes()
        idx.update_config(
            {
                "profiles": {
                    "reader": {"mode": "all_except_denylist", "deny_chats": [self.group.username]}
                },
                "semantic": {"embed": {**embed, "profile": "reader"}},
            }
        )
        self.assertEqual(idx.embed_missing(), 0)
        after = slots()
        raw_after = idx.vec_path.read_bytes()
        self.assertEqual(len(raw_after), len(raw_before))
        for window_id, slot in before.items():
            with self.subTest(window_id=window_id):
                span = slice(slot * stride, (slot + 1) * stride)
                if chat_of(window_id) == self.group.chat_id:
                    self.assertEqual(after[window_id], -1)
                    self.assertEqual(raw_after[span], bytes(stride))
                else:
                    self.assertEqual(after[window_id], slot)
                    self.assertEqual(raw_after[span], raw_before[span])

        rows, _ = idx.search(
            self.engine,  # type: ignore[arg-type]
            "拉面",
            CallerProfile.owner_default(),
            days=0,
            mode="semantic",
            auto_sync=False,
        )
        self.assertNotIn(self.group.chat_id, {row["chat_id"] for row in rows})

        # Lifting the exclusion re-embeds the dropped windows into new slots.
        idx.update_config({"semantic": {"embed": embed}})
        self.assertEqual(idx.embed_missing(), 2)
        self.assertEqual(len(idx.vec_path.read_bytes()), 5 * stride)

    def test_unknown_embed_profile_stops_embedding(self) -> None:
        calls: list[Sequence[str]] = []

        def fake_embed(texts: Sequence[str]) -> list[list[float]]:
            calls.append(texts)
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

        for profile in ("missing", "", 3):
            with self.subTest(profile=profile):
                idx = V2SearchIndex(
                    self.home,
                    config={"semantic": {"embed": {"tier": "tier1", "profile": profile}}},
                    embed_fn=fake_embed,
                )
                with self.assertRaises(V2Error) as ctx:
                    idx.sync_windows(self.engine, embed=True)  # type: ignore[arg-type]
                self.assertEqual(ctx.exception.code, "config_invalid")
        self.assertEqual(calls, [])

    def test_incremental_sync_skips_unchanged_tail_and_replaces_superseded_window(self) -> None:
        idx = V2SearchIndex(self.home, config={"timezone": "Asia/Shanghai"})
        first = idx.sync_windows(self.engine)  # type: ignore[arg-type]
        self.assertEqual(first["synced_chats"], 2)
        self.assertEqual(first["total_windows"], 3)

        # Changing snapshot generation with identical chat tails skips all chats.
        self.engine.generation = "gen_synthetic_2"
        second = idx.sync_windows(self.engine)  # type: ignore[arg-type]
        self.assertEqual(second["synced_chats"], 0)
        self.assertEqual(second["new_windows"], 0)
        self.assertEqual(second["total_windows"], 3)

        # Appending a follow-up message within 20 minutes replaces the partial tail window
        # rather than keeping both [m3] and [m3, m4] in windows / windows_fts.
        ts = 1_735_000_000
        self.records[self.group.username].append(
            _rec(self.group, 4, ts + 3060, "吃完拉面去喝杯咖啡")
        )
        self.engine.generation = "gen_synthetic_3"
        third = idx.sync_windows(self.engine)  # type: ignore[arg-type]
        self.assertEqual(third["synced_chats"], 1)
        self.assertEqual(third["total_windows"], 3)

        conn = idx._connect()
        try:
            old_hits = conn.execute(
                "SELECT COUNT(*) FROM windows WHERE chat_id = ?", (self.group.chat_id,)
            ).fetchone()[0]
            self.assertEqual(old_hits, 2)
            fts_count = conn.execute("SELECT COUNT(*) FROM windows_fts").fetchone()[0]
            self.assertEqual(fts_count, 3)
        finally:
            conn.close()
        rows, _ = idx.search(
            self.engine,  # type: ignore[arg-type]
            "喝杯咖啡",
            CallerProfile.owner_default(),
            days=0,
            auto_sync=False,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["kind"], "group")

    def test_embed_limit_checkpoints_newest_first_and_resumes(self) -> None:
        calls: list[list[str]] = []

        def fake_embed(texts: Sequence[str]) -> list[list[float]]:
            calls.append(list(texts))
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

        idx = V2SearchIndex(
            self.home,
            config={"semantic": {"embed": {"tier": "tier1", "model": "fake", "batch_size": 1}}},
            embed_fn=fake_embed,
        )
        first = idx.sync_windows(self.engine, embed=True, embed_limit=2)  # type: ignore[arg-type]
        self.assertEqual(first["embedded_windows"], 2)
        self.assertEqual(first["dense_windows"], 2)
        self.assertEqual(len(calls), 2)
        # Newest windows first: ramen (ts+3000) and breakdown (ts+20) before direct (ts+10).
        self.assertIn("拉面", calls[0][0])
        self.assertIn("破防", calls[1][0])
        self.assertEqual(idx.vec_path.stat().st_size, 2 * 4 * 2)

        # Resume embeds only the remaining oldest window without re-embedding prior two.
        second = idx.sync_windows(self.engine, embed=True, embed_limit=2)  # type: ignore[arg-type]
        self.assertEqual(second["embedded_windows"], 1)
        self.assertEqual(second["dense_windows"], 3)
        self.assertEqual(len(calls), 3)
        self.assertIn("架构迁移", calls[2][0])
        self.assertEqual(idx.vec_path.stat().st_size, 3 * 4 * 2)

    def test_http_embed_failure_degrades_gracefully_to_lexical_only(self) -> None:
        idx = V2SearchIndex(
            self.home,
            config={
                "semantic": {
                    "embed": {
                        "tier": "tier1",
                        "endpoint": "http://127.0.0.1:9/v1/embeddings",
                        "model": "offline",
                        "query_timeout_seconds": 1.0,
                    }
                }
            },
        )
        # Populate one dense slot via an injected encoder so search attempts the HTTP query call.
        seed_idx = V2SearchIndex(
            self.home,
            config=idx.config,
            embed_fn=lambda texts: [[1.0, 0.0, 0.0, 0.0] for _ in texts],
        )
        seed_idx.sync_windows(self.engine, embed=True, embed_limit=1)  # type: ignore[arg-type]

        with mock.patch(
            "sightglass.v2.search.httpx.Client.post",
            side_effect=httpx.ConnectError("connection refused"),
        ):
            rows, warns = idx.search(
                self.engine,  # type: ignore[arg-type]
                "拉面",
                CallerProfile.owner_default(),
                days=0,
                mode="auto",
                auto_sync=False,
            )
        self.assertGreaterEqual(len(rows), 1)
        self.assertEqual(rows[0]["retrieval_mode"], "lexical_only")
        self.assertTrue(any(w["warning"] == "semantic_degraded" for w in warns))

    def test_http_rerank_chunks_batches_and_respects_top_n(self) -> None:
        seen_batches: list[list[str]] = []

        class _Resp:
            def __init__(self, n: int) -> None:
                self._n = n

            def raise_for_status(self) -> None:
                return None

            def json(self) -> dict[str, Any]:
                return {
                    "results": [{"index": i, "relevance_score": float(i)} for i in range(self._n)]
                }

        def fake_post(_self: Any, _url: str, *, json: dict[str, Any], headers: Any) -> _Resp:
            del headers
            docs = list(json["documents"])
            seen_batches.append(docs)
            return _Resp(len(docs))

        cfg = {
            "tier": "tier2",
            "endpoint": "http://127.0.0.1:18137/v1/rerank",
            "model": "fake-rr",
            "batch_size": 2,
            "max_text_chars": 5,
        }
        with mock.patch("sightglass.v2.search.httpx.Client.post", new=fake_post):
            scores = _http_rerank(cfg, "q", ["abcdef", "ghijkl", "mnopqr"])
        self.assertEqual(seen_batches, [["abcde", "ghijk"], ["mnopq"]])
        self.assertEqual(scores, [0.0, 1.0, 0.0])

        rerank_calls: list[int] = []

        def fake_rerank(_q: str, docs: Sequence[str]) -> list[float]:
            rerank_calls.append(len(docs))
            return [0.9 if "架构" in d else 0.1 for d in docs]

        idx = V2SearchIndex(
            self.home,
            config={"semantic": {"rerank": {"top_n": 2}}},
            rerank_fn=fake_rerank,
        )
        rows, _ = idx.search(
            self.engine,  # type: ignore[arg-type]
            "拉面 架构 破防",
            CallerProfile.owner_default(),
            days=0,
            mode="auto",
            rerank=True,
        )
        self.assertEqual(rerank_calls, [2])
        self.assertGreaterEqual(len(rows), 2)
        self.assertEqual(rows[0]["retrieval_mode"], "lexical_reranked")

    def test_voice_transcript_enters_search_windows_via_dirty_chat_resync(self) -> None:
        voice_rec = replace(
            _rec(self.direct, 99, 1_735_000_050, ""),
            local_type=34,
            raw_content='<msg><voicemsg voicelength="1500"/></msg>',
        )
        self.records[self.direct.username].append(voice_rec)
        idx = V2SearchIndex(self.home, config={"timezone": "Asia/Shanghai"})
        idx.sync_windows(self.engine)  # type: ignore[arg-type]
        # Mark chat dirty as V2ResourceManager does after transcribing an existing voice row.
        dirty_path = self.home.cas_dir / "transcripts" / ".dirty_chats.json"
        dirty_path.parent.mkdir(parents=True, exist_ok=True)
        dirty_path.write_text(json.dumps([self.direct.chat_id]), encoding="utf-8")
        transcripts = {voice_rec.msg_id: "周五晚七点一起吃火锅"}
        idx.sync_windows(
            self.engine,  # type: ignore[arg-type]
            voice_text_lookup=transcripts.get,
        )
        self.assertFalse(dirty_path.exists())
        rows, _ = idx.search(
            self.engine,  # type: ignore[arg-type]
            "火锅",
            CallerProfile.owner_default(),
            days=0,
            auto_sync=False,
            voice_text_lookup=transcripts.get,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["focus_msg_id"], voice_rec.msg_id)


if __name__ == "__main__":
    unittest.main()
