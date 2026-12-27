"""Portable unit tests for Sightglass v2 dialogue-window hybrid search (V2-M3)."""

from __future__ import annotations

import math
import tempfile
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from unittest import mock

import httpx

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


if __name__ == "__main__":
    unittest.main()
