"""Dialogue-window slicer, FTS5 CJK n-gram store, float16 vector scan, RRF, and reranking."""

from __future__ import annotations

import ctypes
import hashlib
import ipaddress
import json
import math
import os
import re
import sqlite3
import struct
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import httpx

from .config import CallerProfile, V2Home
from .engine import ConversationEntry, RawMessageRecord, V2Engine
from .errors import V2Error
from .ids import format_timestamp, parse_timestamp
from .parser import clean_index_text, parse_v2_message

WINDOW_GAP_SECONDS = 20 * 60
WINDOW_MIN_MESSAGES = 8
WINDOW_MAX_MESSAGES = 15
WINDOW_TARGET_CHARS = 800
WINDOW_OVERLAP_MESSAGES = 2
LEXICAL_CANDIDATE_LIMIT = 100
DENSE_CANDIDATE_LIMIT = 100
DENSE_MIN_COSINE = 0.20
RRF_K = 60
RERANK_TOP_N = 30
MAX_MESSAGES_PER_CHAT_SYNC = 5000

_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")
_ASCII_TOK_RE = re.compile(r"[a-z0-9][a-z0-9_.-]*")
_RRF_SCHEMA_VERSION = "v2.window.v1"

EmbedFn = Callable[[Sequence[str]], list[list[float]]]
RerankFn = Callable[[str, Sequence[str]], list[float]]


@dataclass(frozen=True)
class _SemanticPolicy:
    """Keep endpoint selection and egress permissions together across config reloads."""

    embed: dict[str, Any] | None
    rerank: dict[str, Any]
    rerank_default: bool
    egress_allowlist: frozenset[str]
    # `semantic.embed.profile` limits embedding to windows that caller profile can read.
    embed_profile: CallerProfile | None = None
    embed_profile_invalid: bool = False

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> _SemanticPolicy:
        semantic = config.get("semantic")
        if not isinstance(semantic, dict):
            semantic = {}
        embed = semantic.get("embed")
        rerank = semantic.get("rerank")
        chats = semantic.get("egress_allowlist")
        if not isinstance(chats, list):
            chats = []
        embed_profile: CallerProfile | None = None
        embed_profile_invalid = False
        profile_name = embed.get("profile") if isinstance(embed, dict) else None
        if profile_name is not None:
            try:
                if not isinstance(profile_name, str) or not profile_name:
                    raise V2Error("config_invalid", "semantic.embed.profile must be a name")
                embed_profile = CallerProfile.from_config(config, profile_name)
            except V2Error:
                embed_profile_invalid = True
        return cls(
            embed=dict(embed) if isinstance(embed, dict) else None,
            rerank=dict(rerank) if isinstance(rerank, dict) else {},
            rerank_default=bool(semantic.get("rerank_default")),
            egress_allowlist=frozenset(item for item in chats if isinstance(item, str) and item),
            embed_profile=embed_profile,
            embed_profile_invalid=embed_profile_invalid,
        )

    def permits(self, endpoint: dict[str, Any] | None, row: sqlite3.Row) -> bool:
        tier = str((endpoint or {}).get("tier") or "tier1")
        if tier in {"tier1", "tier2"}:
            return True
        return tier == "tier3" and (
            row["chat_username"] in self.egress_allowlist or row["chat_id"] in self.egress_allowlist
        )

    def embeds(self, row: sqlite3.Row) -> bool:
        if self.embed_profile is not None and not self.embed_profile.permits_chat(
            str(row["chat_username"]), str(row["chat_id"])
        ):
            return False
        return self.permits(self.embed, row)


class _VImageBuffer(ctypes.Structure):
    _fields_ = [
        ("data", ctypes.c_void_p),
        ("height", ctypes.c_ulong),
        ("width", ctypes.c_ulong),
        ("rowBytes", ctypes.c_size_t),
    ]


_ACCEL_CACHE: tuple[Any, Any] | None = None


def _load_accelerate() -> tuple[Any, Any] | None:
    global _ACCEL_CACHE
    if sys.platform != "darwin":
        return None
    if _ACCEL_CACHE is not None:
        return _ACCEL_CACHE
    try:
        accel = ctypes.CDLL("/System/Library/Frameworks/Accelerate.framework/Accelerate")
        f16_to_f32 = accel.vImageConvert_Planar16FtoPlanarF
        f16_to_f32.argtypes = [
            ctypes.POINTER(_VImageBuffer),
            ctypes.POINTER(_VImageBuffer),
            ctypes.c_uint32,
        ]
        f16_to_f32.restype = ctypes.c_long
        sgemv = accel.cblas_sgemv
        sgemv.argtypes = [
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_float,
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_float,
            ctypes.c_void_p,
            ctypes.c_int,
        ]
        sgemv.restype = None
        _ACCEL_CACHE = (f16_to_f32, sgemv)
        return _ACCEL_CACHE
    except OSError:
        return None


def normalize_vector(vec: Sequence[float]) -> list[float]:
    norm = math.sqrt(sum(float(x) * float(x) for x in vec))
    if norm <= 0.0 or not math.isfinite(norm):
        return [0.0 for _ in vec]
    return [float(x) / norm for x in vec]


def pack_f16(vec: Sequence[float]) -> bytes:
    normed = normalize_vector(vec)
    return struct.pack(f"<{len(normed)}e", *normed)


def cosine_scores_f16(
    raw_matrix: bytes, count: int, dim: int, query: Sequence[float]
) -> list[float]:
    """Compute dot products of unit-normalized float16 vectors against a query vector."""
    if count <= 0 or dim <= 0:
        return []
    expected = count * dim * 2
    if len(raw_matrix) < expected:
        raise V2Error("semantic_index_corrupt", "vectors.f16 is shorter than indexed slot count")
    q_norm = normalize_vector(query)
    if len(q_norm) != dim:
        raise V2Error(
            "semantic_dim_mismatch",
            f"query dimension {len(q_norm)} does not match index dimension {dim}",
        )
    accel = _load_accelerate()
    if accel is not None:
        f16_to_f32, sgemv = accel
        src_buf = ctypes.create_string_buffer(raw_matrix[:expected], expected)
        dst_buf = (ctypes.c_float * (count * dim))()
        q_buf = (ctypes.c_float * dim)(*q_norm)
        out_buf = (ctypes.c_float * count)()
        v_src = _VImageBuffer(ctypes.addressof(src_buf), 1, count * dim, count * dim * 2)
        v_dst = _VImageBuffer(ctypes.addressof(dst_buf), 1, count * dim, count * dim * 4)
        rc = f16_to_f32(ctypes.byref(v_src), ctypes.byref(v_dst), 0)
        if rc == 0:
            sgemv(101, 111, count, dim, 1.0, dst_buf, dim, q_buf, 1, 0.0, out_buf, 1)
            return [float(out_buf[i]) for i in range(count)]
    stride = dim * 2
    scores: list[float] = []
    for row in range(count):
        vals = struct.unpack_from(f"<{dim}e", raw_matrix, row * stride)
        acc = 0.0
        for val, qval in zip(vals, q_norm, strict=True):
            acc += float(val) * qval
        scores.append(acc)
    return scores


def tokenize_for_fts(text: str) -> list[str]:
    """Emit atomic CJK 1/2/3-gram tokens (c_*) and ASCII word tokens (w_*)."""
    folded = text.casefold()
    tokens: list[str] = []
    for match in _CJK_RUN_RE.finditer(folded):
        run = match.group(0)
        n = len(run)
        for i in range(n):
            tokens.append(f"c_{run[i]}")
            if i + 2 <= n:
                tokens.append(f"c_{run[i : i + 2]}")
            if i + 3 <= n:
                tokens.append(f"c_{run[i : i + 3]}")
    for match in _ASCII_TOK_RE.finditer(folded):
        tokens.append(f"w_{match.group(0)}")
    return tokens


def tokenize_query_for_fts(text: str) -> list[str]:
    """Emit CJK 2/3-grams for multi-char runs (1-gram only for length 1) and ASCII words."""
    folded = text.casefold()
    tokens: list[str] = []
    for match in _CJK_RUN_RE.finditer(folded):
        run = match.group(0)
        n = len(run)
        if n == 1:
            tokens.append(f"c_{run}")
        else:
            for i in range(n):
                if i + 2 <= n:
                    tokens.append(f"c_{run[i : i + 2]}")
                if i + 3 <= n:
                    tokens.append(f"c_{run[i : i + 3]}")
    for match in _ASCII_TOK_RE.finditer(folded):
        tokens.append(f"w_{match.group(0)}")
    return tokens


def _fts_quote(token: str) -> str:
    return '"' + token.replace('"', '""') + '"'


def _is_private_or_tailnet_host(host: str) -> bool:
    h = host.strip().casefold().rstrip(".")
    if h in {"localhost", "127.0.0.1", "::1"} or h.endswith(".ts.net"):
        return True
    try:
        ip = ipaddress.ip_address(h)
    except ValueError:
        return False
    if ip.is_loopback or ip.is_private or ip.is_link_local:
        return True
    if isinstance(ip, ipaddress.IPv4Address) and ip in ipaddress.ip_network("100.64.0.0/10"):
        return True
    return False


def validate_endpoint_tier(url: str, tier: str) -> None:
    """Enforce SPEC-V2.md §4.3 three-tier privacy boundaries before sending text."""
    parsed = urlsplit(url)
    host = parsed.hostname or ""
    if not parsed.scheme or not host:
        raise V2Error("config_invalid", f"invalid semantic endpoint URL: {url}")
    if tier == "tier1":
        if host.casefold() not in {"localhost", "127.0.0.1", "::1"}:
            raise V2Error(
                "semantic_privacy_violation",
                "tier1 semantic endpoint must run on loopback",
            )
        return
    if tier == "tier2":
        if not _is_private_or_tailnet_host(host):
            raise V2Error(
                "semantic_privacy_violation",
                f"tier2 semantic endpoint must stay on loopback, LAN, or tailnet: {host}",
            )
        return
    if tier != "tier3":
        raise V2Error("config_invalid", f"unknown semantic privacy tier: {tier}")


@dataclass(frozen=True)
class DialogueWindow:
    window_id: str
    chat_id: str
    chat_username: str
    chat_name: str
    chat_kind: str
    shard_generation: str
    start_msg_id: str
    end_msg_id: str
    start_ts: int
    end_ts: int
    rendered_text: str
    msg_ids: tuple[str, ...]
    msg_texts: tuple[str, ...]


def _render_message_line(
    rec: RawMessageRecord,
    tz_name: str,
    *,
    voice_text_lookup: Callable[[str], str | None] | None = None,
) -> str:
    parsed = parse_v2_message(
        chat_username=rec.chat_username,
        is_group=rec.is_group,
        sender_id=rec.sender_id,
        local_type=rec.local_type,
        raw_content=rec.raw_content,
        content_type=rec.content_type,
        raw_urls=False,
    )
    parts: list[str] = []
    if parsed.kind == "call":
        parts.append("[call]")
    if parsed.text:
        parts.append(" ".join(parsed.text.split()))
    if parsed.kind == "voice" and voice_text_lookup is not None:
        vtxt = voice_text_lookup(rec.msg_id)
        if vtxt and vtxt.strip():
            parts.append(" ".join(vtxt.split()))
    if parsed.link:
        host = parsed.link.get("display_url") or parsed.link.get("host") or ""
        desc = parsed.link.get("description") or ""
        extra = " ".join(p for p in (desc, host) if p)
        if extra:
            parts.append(extra)
    if parsed.reply_to and parsed.reply_to.get("text"):
        parts.append(f"↪ {' '.join(str(parsed.reply_to['text']).split())[:120]}")
    if parsed.forwarded_items:
        joined = " / ".join(str(item.get("text") or "") for item in parsed.forwarded_items[:4])
        if joined.strip():
            parts.append(joined[:240])
    for spec in parsed.resources:
        label = f"[{spec.kind}: {spec.filename}]" if spec.filename else f"[{spec.kind}]"
        parts.append(label)
    body = " ".join(parts).strip()
    if not body:
        return ""
    hhmm = (
        datetime.fromtimestamp(int(rec.create_time), UTC)
        .astimezone(ZoneInfo(tz_name))
        .strftime("%H:%M")
    )
    return f"[{hhmm}] {rec.sender_name}: {body}"


def slice_conversation_windows(
    entry: ConversationEntry,
    records: Sequence[RawMessageRecord],
    *,
    tz_name: str,
    shard_generation: str,
    voice_text_lookup: Callable[[str], str | None] | None = None,
) -> list[DialogueWindow]:
    """Slice chronological messages into overlapping dialogue-cluster windows."""
    if not records:
        return []
    windows: list[DialogueWindow] = []
    buf: list[tuple[RawMessageRecord, str]] = []

    def flush() -> None:
        if not buf:
            return
        first = buf[0][0]
        last = buf[-1][0]
        wid_raw = f"{_RRF_SCHEMA_VERSION}\0{entry.chat_id}\0{first.msg_id}\0{last.msg_id}"
        window_id = "sgwin_" + hashlib.sha256(wid_raw.encode("utf-8")).hexdigest()[:20]
        rendered = "\n".join(line for _, line in buf)
        windows.append(
            DialogueWindow(
                window_id=window_id,
                chat_id=entry.chat_id,
                chat_username=entry.username,
                chat_name=entry.name,
                chat_kind=entry.kind,
                shard_generation=shard_generation,
                start_msg_id=first.msg_id,
                end_msg_id=last.msg_id,
                start_ts=first.create_time,
                end_ts=last.create_time,
                rendered_text=rendered,
                msg_ids=tuple(r.msg_id for r, _ in buf),
                msg_texts=tuple(line for _, line in buf),
            )
        )

    for rec in records:
        line = _render_message_line(rec, tz_name, voice_text_lookup=voice_text_lookup)
        if not line:
            continue
        if buf and (rec.create_time - buf[-1][0].create_time > WINDOW_GAP_SECONDS):
            flush()
            buf = []
        elif buf:
            char_count = sum(len(item[1]) for item in buf)
            if len(buf) >= WINDOW_MAX_MESSAGES or (
                len(buf) >= WINDOW_MIN_MESSAGES and char_count >= WINDOW_TARGET_CHARS
            ):
                flush()
                buf = buf[-WINDOW_OVERLAP_MESSAGES:]
        buf.append((rec, line))
    flush()
    return windows


def _semantic_client(tier: str, timeout: float) -> httpx.Client:
    # A direct transport bypasses environment proxies while retaining custom CA settings.
    transport = None if tier == "tier3" else httpx.HTTPTransport()
    return httpx.Client(timeout=timeout, transport=transport)


def _http_embed(
    cfg: dict[str, Any], texts: Sequence[str], *, is_query: bool = False
) -> list[list[float]]:
    url = str(cfg.get("endpoint") or "").strip()
    tier = str(cfg.get("tier") or "tier1")
    validate_endpoint_tier(url, tier)
    model = str(cfg.get("model") or "")
    headers: dict[str, str] = {}
    api_key_env = cfg.get("api_key_env")
    if isinstance(api_key_env, str) and api_key_env and os.environ.get(api_key_env):
        headers["Authorization"] = f"Bearer {os.environ[api_key_env]}"
    batch_size = max(1, int(cfg.get("batch_size", 16)))
    max_chars = int(cfg.get("max_text_chars", 2400))
    timeout = float(
        cfg.get("query_timeout_seconds", 8.0) if is_query else cfg.get("timeout_seconds", 60.0)
    )
    vectors: list[list[float]] = []
    try:
        with _semantic_client(tier, timeout) as client:
            for i in range(0, len(texts), batch_size):
                batch = [t[:max_chars] if max_chars > 0 else t for t in texts[i : i + batch_size]]
                payload: dict[str, Any] = {"input": batch}
                if model:
                    payload["model"] = model
                resp = client.post(url, json=payload, headers=headers)
                resp.raise_for_status()
                data = resp.json()
                items = sorted(data.get("data", []), key=lambda item: int(item.get("index", 0)))
                if len(items) != len(batch):
                    raise V2Error("semantic_unavailable", "embedding response count mismatch")
                for item in items:
                    vec = item.get("embedding")
                    if not isinstance(vec, list) or not vec:
                        raise V2Error("semantic_unavailable", "embedding response missing vector")
                    vectors.append([float(x) for x in vec])
    except (httpx.HTTPError, ValueError) as exc:
        raise V2Error("semantic_unavailable", f"embedding request failed: {exc}") from exc
    return vectors


def _http_rerank(cfg: dict[str, Any], query: str, documents: Sequence[str]) -> list[float]:
    if not documents:
        return []
    url = str(cfg.get("endpoint") or "").strip()
    tier = str(cfg.get("tier") or "tier1")
    validate_endpoint_tier(url, tier)
    model = str(cfg.get("model") or "")
    headers: dict[str, str] = {}
    api_key_env = cfg.get("api_key_env")
    if isinstance(api_key_env, str) and api_key_env and os.environ.get(api_key_env):
        headers["Authorization"] = f"Bearer {os.environ[api_key_env]}"
    batch_size = max(1, int(cfg.get("batch_size", 8)))
    max_chars = int(cfg.get("max_text_chars", 1600))
    timeout = float(cfg.get("timeout_seconds", 30.0))
    scores = [float("-inf")] * len(documents)
    try:
        with _semantic_client(tier, timeout) as client:
            for i in range(0, len(documents), batch_size):
                chunk = [
                    d[:max_chars] if max_chars > 0 else d for d in documents[i : i + batch_size]
                ]
                payload: dict[str, Any] = {"query": query, "documents": chunk}
                if model:
                    payload["model"] = model
                resp = client.post(url, json=payload, headers=headers)
                resp.raise_for_status()
                data = resp.json()
                results = data.get("results")
                if not isinstance(results, list):
                    raise V2Error("reranker_unavailable", "rerank response missing results")
                seen: set[int] = set()
                for item in results:
                    idx = int(item.get("index", -1))
                    if 0 <= idx < len(chunk):
                        scores[i + idx] = float(item.get("relevance_score", item.get("score", 0.0)))
                        seen.add(idx)
                if len(seen) != len(chunk):
                    raise V2Error("reranker_unavailable", "rerank response count mismatch")
    except (httpx.HTTPError, ValueError) as exc:
        raise V2Error("reranker_unavailable", f"rerank request failed: {exc}") from exc
    return scores


class V2SearchIndex:
    """Local dialogue-window FTS5 + float16 vector index with RRF and optional reranking."""

    def __init__(
        self,
        home: V2Home,
        *,
        config: dict[str, Any] | None = None,
        embed_fn: EmbedFn | None = None,
        rerank_fn: RerankFn | None = None,
        ephemeral: bool = False,
    ) -> None:
        self.home = home
        self.update_config(config or {})
        self.embed_fn = embed_fn
        self.rerank_fn = rerank_fn
        self._sync_lock = threading.Lock()
        self._embed_lock = threading.Lock()
        self._ephemeral_dir: tempfile.TemporaryDirectory[str] | None = None
        if ephemeral:
            self._ephemeral_dir = tempfile.TemporaryDirectory(prefix="sg-idx-")
            self.index_dir = Path(self._ephemeral_dir.name)
        else:
            self.index_dir = home.index_dir
            self.index_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db_path = self.index_dir / "semantic.sqlite"
        self.vec_path = self.index_dir / "vectors.f16"

    def update_config(self, config: dict[str, Any]) -> None:
        self.config = dict(config)
        self._policy = _SemanticPolicy.from_config(config)

    def close(self) -> None:
        if self._ephemeral_dir is not None:
            self._ephemeral_dir.cleanup()
            self._ephemeral_dir = None

    def _connect(self) -> sqlite3.Connection:
        self.index_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS chat_state (
                chat_id TEXT PRIMARY KEY,
                shard_sig TEXT NOT NULL,
                indexed_after_ts INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS windows (
                window_row INTEGER PRIMARY KEY AUTOINCREMENT,
                window_id TEXT UNIQUE NOT NULL,
                chat_id TEXT NOT NULL,
                chat_username TEXT NOT NULL,
                chat_name TEXT NOT NULL,
                chat_kind TEXT NOT NULL,
                shard_generation TEXT NOT NULL,
                start_msg_id TEXT NOT NULL,
                end_msg_id TEXT NOT NULL,
                start_ts INTEGER NOT NULL,
                end_ts INTEGER NOT NULL,
                rendered_text TEXT NOT NULL,
                messages_json TEXT NOT NULL,
                vec_slot INTEGER NOT NULL DEFAULT -1
            );
            CREATE INDEX IF NOT EXISTS idx_windows_time ON windows(end_ts, start_ts);
            CREATE INDEX IF NOT EXISTS idx_windows_chat ON windows(chat_id, start_ts);
            CREATE VIRTUAL TABLE IF NOT EXISTS windows_fts USING fts5(tokens);
            """
        )
        if self.db_path.is_file():
            try:
                os.chmod(self.db_path, 0o600)
            except OSError:
                pass
        return conn

    def _has_encoder(self, policy: _SemanticPolicy) -> bool:
        return self.embed_fn is not None or bool(policy.embed and policy.embed.get("endpoint"))

    def _encode_texts(
        self, policy: _SemanticPolicy, texts: Sequence[str], *, is_query: bool = False
    ) -> list[list[float]]:
        if not texts:
            return []
        embed_cfg = policy.embed
        prefix = ""
        if is_query and embed_cfg and embed_cfg.get("query_instruction"):
            prefix = f"Instruct: {embed_cfg['query_instruction']}\nQuery: "
        inputs = [f"{prefix}{t}" if prefix else t for t in texts]
        if self.embed_fn is not None:
            return self.embed_fn(inputs)
        if not embed_cfg or not embed_cfg.get("endpoint"):
            raise V2Error("semantic_unavailable", "no semantic embedding endpoint configured")
        return _http_embed(embed_cfg, inputs, is_query=is_query)

    def _rerank_texts(
        self, policy: _SemanticPolicy, query: str, docs: Sequence[str]
    ) -> list[float]:
        if self.rerank_fn is not None:
            return self.rerank_fn(query, docs)
        if not policy.rerank.get("endpoint"):
            raise V2Error("reranker_unavailable", "no reranker endpoint configured")
        return _http_rerank(policy.rerank, query, docs)

    def _recipe_id(self, policy: _SemanticPolicy) -> str:
        embed_cfg = policy.embed
        if embed_cfg is None:
            return "injected:v1" if self.embed_fn is not None else "none"
        return f"{embed_cfg.get('tier', 'tier1')}:{embed_cfg.get('model', 'custom')}"

    def _index_meta(self, conn: sqlite3.Connection) -> dict[str, str]:
        return {
            str(r["key"]): str(r["value"])
            for r in conn.execute("SELECT key, value FROM meta").fetchall()
        }

    def _consume_dirty_chats(self) -> set[str]:
        path = self.home.cas_dir / "transcripts" / ".dirty_chats.json"
        if not path.is_file() or path.is_symlink():
            return set()
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            dirty = (
                {str(x) for x in loaded if isinstance(x, str) and x}
                if isinstance(loaded, list)
                else set()
            )
        except (OSError, ValueError):
            dirty = set()
        try:
            path.unlink()
        except OSError:
            pass
        return dirty

    def sync_windows(
        self,
        engine: V2Engine,
        *,
        after_ts: int | None = None,
        chats: set[str] | None = None,
        embed: bool = False,
        embed_limit: int | None = None,
        rebuild: bool = False,
        voice_text_lookup: Callable[[str], str | None] | None = None,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        if embed and not self._has_encoder(self._policy):
            raise V2Error("semantic_unavailable", "no semantic embedding endpoint configured")
        entries, warnings = engine.catalog_entries(CallerProfile.owner_default())
        gen = engine.snapshot_generation_id()
        now_iso = datetime.now(UTC).isoformat(timespec="seconds")
        target_after = 0 if after_ts is None else max(0, int(after_ts))
        synced_chats = 0
        new_windows = 0

        with self._sync_lock:
            dirty_chats = self._consume_dirty_chats()
            conn = self._connect()
            try:
                if rebuild:
                    conn.executescript(
                        "DELETE FROM windows_fts; DELETE FROM windows; "
                        "DELETE FROM chat_state; DELETE FROM meta;"
                    )
                    if self.vec_path.exists():
                        self.vec_path.unlink()
                    conn.commit()
                    meta: dict[str, str] = {}
                else:
                    meta = self._index_meta(conn)

                skip_scan = (
                    not rebuild
                    and not dirty_chats
                    and chats is None
                    and meta.get("last_sync_gen") == gen
                    and "last_sync_after_ts" in meta
                    and int(meta["last_sync_after_ts"]) <= target_after
                )
                if not skip_scan:
                    for entry in entries:
                        is_dirty = entry.chat_id in dirty_chats
                        if (
                            chats
                            and not is_dirty
                            and entry.username not in chats
                            and entry.chat_id not in chats
                        ):
                            continue
                        if (
                            not is_dirty
                            and entry.last_timestamp > 0
                            and target_after > 0
                            and entry.last_timestamp < target_after
                        ):
                            continue
                        shard_sig = (
                            engine.chat_tail_signature(entry)
                            if hasattr(engine, "chat_tail_signature")
                            else f"{gen}:{entry.last_timestamp}"
                        )
                        prev = conn.execute(
                            "SELECT shard_sig, indexed_after_ts FROM chat_state WHERE chat_id = ?",
                            (entry.chat_id,),
                        ).fetchone()
                        if (
                            not is_dirty
                            and prev is not None
                            and prev["shard_sig"] == shard_sig
                            and int(prev["indexed_after_ts"]) <= target_after
                        ):
                            continue
                        replace_from_ts = target_after
                        anchor_start_msg_id: str | None = None
                        if (
                            not is_dirty
                            and prev is not None
                            and int(prev["indexed_after_ts"]) <= target_after
                        ):
                            last_win = conn.execute(
                                "SELECT start_ts, start_msg_id FROM windows "
                                "WHERE chat_id = ? ORDER BY end_ts DESC, window_row DESC LIMIT 1",
                                (entry.chat_id,),
                            ).fetchone()
                            if last_win is not None:
                                replace_from_ts = max(target_after, int(last_win["start_ts"]))
                                anchor_start_msg_id = str(last_win["start_msg_id"])
                        effective_after = (
                            min(target_after, int(prev["indexed_after_ts"]))
                            if (is_dirty and prev is not None)
                            else replace_from_ts
                        )
                        recs = engine.read_records_range(
                            entry,
                            after_ts=effective_after if effective_after > 0 else None,
                            limit=MAX_MESSAGES_PER_CHAT_SYNC,
                            desc=True,
                        )
                        recs.sort(key=engine._sort_tuple)
                        if anchor_start_msg_id is not None:
                            anchor_idx = next(
                                (i for i, r in enumerate(recs) if r.msg_id == anchor_start_msg_id),
                                None,
                            )
                            if anchor_idx is not None:
                                recs = recs[anchor_idx:]
                            else:
                                anchor_start_msg_id = None
                                replace_from_ts = target_after
                                recs = engine.read_records_range(
                                    entry,
                                    after_ts=target_after if target_after > 0 else None,
                                    limit=MAX_MESSAGES_PER_CHAT_SYNC,
                                    desc=True,
                                )
                                recs.sort(key=engine._sort_tuple)
                        windows = slice_conversation_windows(
                            entry,
                            recs,
                            tz_name=engine.timezone,
                            shard_generation=gen,
                            voice_text_lookup=voice_text_lookup,
                        )
                        new_ids = {w.window_id for w in windows}
                        cleanup_from_ts = (
                            recs[0].create_time
                            if (
                                anchor_start_msg_id is None
                                and len(recs) >= MAX_MESSAGES_PER_CHAT_SYNC
                                and recs
                            )
                            else effective_after
                        )
                        stale_rows = conn.execute(
                            "SELECT window_row, window_id FROM windows "
                            "WHERE chat_id = ? AND start_ts >= ?",
                            (entry.chat_id, cleanup_from_ts),
                        ).fetchall()
                        for sr in stale_rows:
                            if str(sr["window_id"]) not in new_ids:
                                wrow = int(sr["window_row"])
                                conn.execute("DELETE FROM windows_fts WHERE rowid = ?", (wrow,))
                                conn.execute("DELETE FROM windows WHERE window_row = ?", (wrow,))
                        for win in windows:
                            existing = conn.execute(
                                "SELECT window_row, rendered_text FROM windows WHERE window_id = ?",
                                (win.window_id,),
                            ).fetchone()
                            if existing is not None:
                                if is_dirty and str(existing["rendered_text"]) != win.rendered_text:
                                    wrow = int(existing["window_row"])
                                    msg_meta = json.dumps(
                                        {"ids": list(win.msg_ids), "lines": list(win.msg_texts)},
                                        ensure_ascii=False,
                                        separators=(",", ":"),
                                    )
                                    conn.execute(
                                        "UPDATE windows SET rendered_text = ?, messages_json = ?, "
                                        "vec_slot = -1 WHERE window_row = ?",
                                        (win.rendered_text, msg_meta, wrow),
                                    )
                                    conn.execute("DELETE FROM windows_fts WHERE rowid = ?", (wrow,))
                                    fts_text = " ".join(
                                        tokenize_for_fts(f"{win.chat_name} {win.rendered_text}")
                                    )
                                    conn.execute(
                                        "INSERT INTO windows_fts(rowid, tokens) VALUES (?, ?)",
                                        (wrow, fts_text),
                                    )
                                    new_windows += 1
                                continue
                            msg_meta = json.dumps(
                                {"ids": list(win.msg_ids), "lines": list(win.msg_texts)},
                                ensure_ascii=False,
                                separators=(",", ":"),
                            )
                            cur = conn.execute(
                                """
                                INSERT INTO windows(
                                    window_id, chat_id, chat_username, chat_name, chat_kind,
                                    shard_generation, start_msg_id, end_msg_id, start_ts, end_ts,
                                    rendered_text, messages_json, vec_slot
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, -1)
                                """,
                                (
                                    win.window_id,
                                    win.chat_id,
                                    win.chat_username,
                                    win.chat_name,
                                    win.chat_kind,
                                    win.shard_generation,
                                    win.start_msg_id,
                                    win.end_msg_id,
                                    win.start_ts,
                                    win.end_ts,
                                    win.rendered_text,
                                    msg_meta,
                                ),
                            )
                            win_row = int(cur.lastrowid or 0)
                            fts_text = " ".join(
                                tokenize_for_fts(f"{win.chat_name} {win.rendered_text}")
                            )
                            conn.execute(
                                "INSERT INTO windows_fts(rowid, tokens) VALUES (?, ?)",
                                (win_row, fts_text),
                            )
                            new_windows += 1
                        conn.execute(
                            """
                            INSERT INTO chat_state(chat_id, shard_sig, indexed_after_ts, updated_at)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT(chat_id) DO UPDATE SET
                                shard_sig = excluded.shard_sig,
                                indexed_after_ts = MIN(
                                    chat_state.indexed_after_ts, excluded.indexed_after_ts
                                ),
                                updated_at = excluded.updated_at
                            """,
                            (entry.chat_id, shard_sig, effective_after, now_iso),
                        )
                        synced_chats += 1

                    conn.execute(
                        "INSERT INTO meta(key, value) VALUES ('indexed_at', ?) "
                        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        (now_iso,),
                    )
                    if chats is None:
                        new_after = (
                            target_after
                            if (rebuild or "last_sync_after_ts" not in meta)
                            else min(int(meta["last_sync_after_ts"]), target_after)
                        )
                        conn.execute(
                            "INSERT INTO meta(key, value) VALUES ('last_sync_gen', ?) "
                            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            (gen,),
                        )
                        conn.execute(
                            "INSERT INTO meta(key, value) VALUES ('last_sync_after_ts', ?) "
                            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            (str(new_after),),
                        )
                    conn.commit()
            finally:
                conn.close()

        embedded_now = 0
        if embed:
            embedded_now = self.embed_missing(
                after_ts=target_after if target_after > 0 else None,
                chats=chats,
                max_windows=embed_limit,
            )

        with self._sync_lock:
            conn = self._connect()
            try:
                total_windows = int(conn.execute("SELECT COUNT(*) FROM windows").fetchone()[0])
                dense_windows = int(
                    conn.execute("SELECT COUNT(*) FROM windows WHERE vec_slot >= 0").fetchone()[0]
                )
            finally:
                conn.close()
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        return {
            "synced_chats": synced_chats,
            "new_windows": new_windows,
            "embedded_windows": embedded_now,
            "total_windows": total_windows,
            "dense_windows": dense_windows,
            "elapsed_ms": elapsed_ms,
            "warnings": warnings,
        }

    def _drop_excluded_vectors(
        self, conn: sqlite3.Connection, policy: _SemanticPolicy, dim: int
    ) -> int:
        """Unlink and zero vectors for windows the current embed policy no longer permits.

        Slots are never renumbered, so lock-free searches and later appends stay aligned.
        """
        drop = [
            (int(row["window_row"]), int(row["vec_slot"]))
            for row in conn.execute(
                "SELECT window_row, vec_slot, chat_username, chat_id FROM windows "
                "WHERE vec_slot >= 0"
            ).fetchall()
            if not policy.embeds(row)
        ]
        if not drop:
            return 0
        conn.executemany(
            "UPDATE windows SET vec_slot = -1 WHERE window_row = ? AND vec_slot = ?", drop
        )
        conn.commit()
        if self.vec_path.is_file():
            stride = dim * 2
            fd = os.open(self.vec_path, os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0))
            try:
                zeros = bytes(stride)
                for _, slot in drop:
                    os.pwrite(fd, zeros, slot * stride)
                os.fsync(fd)
            finally:
                os.close(fd)
        return len(drop)

    def embed_missing(
        self,
        *,
        after_ts: int | None = None,
        chats: set[str] | None = None,
        max_windows: int | None = None,
    ) -> int:
        """Embed pending windows newest-first in checkpointed batches.

        Avoids holding SQLite locks during HTTP encoding calls.
        """
        with self._embed_lock:
            policy = self._policy
            if not self._has_encoder(policy):
                raise V2Error("semantic_unavailable", "no semantic embedding endpoint configured")
            if policy.embed_profile_invalid:
                # Embedding everything would ignore the operator's exclusions, so stop instead.
                raise V2Error(
                    "config_invalid",
                    "semantic.embed.profile must name a configured caller profile",
                )
            recipe = self._recipe_id(policy)
            with self._sync_lock:
                conn = self._connect()
                try:
                    meta = self._index_meta(conn)
                    prev_recipe = meta.get("embed_recipe")
                    dim = int(meta["embed_dim"]) if meta.get("embed_dim") else 0
                    if prev_recipe and prev_recipe != recipe:
                        conn.execute("UPDATE windows SET vec_slot = -1")
                        if self.vec_path.exists():
                            self.vec_path.unlink()
                        conn.execute("DELETE FROM meta WHERE key IN ('embed_dim', 'embed_recipe')")
                        conn.commit()
                        dim = 0
                    elif dim > 0:
                        self._drop_excluded_vectors(conn, policy, dim)
                    if after_ts is not None and after_ts > 0:
                        pending = conn.execute(
                            "SELECT window_row, chat_username, chat_id, rendered_text FROM windows "
                            "WHERE vec_slot < 0 AND end_ts >= ? "
                            "ORDER BY end_ts DESC, window_row DESC",
                            (int(after_ts),),
                        ).fetchall()
                    else:
                        pending = conn.execute(
                            "SELECT window_row, chat_username, chat_id, rendered_text FROM windows "
                            "WHERE vec_slot < 0 ORDER BY end_ts DESC, window_row DESC"
                        ).fetchall()
                finally:
                    conn.close()

            eligible = [
                (int(row["window_row"]), str(row["rendered_text"]))
                for row in pending
                if (not chats or str(row["chat_username"]) in chats or str(row["chat_id"]) in chats)
                and policy.embeds(row)
            ]
            if max_windows is not None and max_windows > 0:
                eligible = eligible[: int(max_windows)]
            if not eligible:
                return 0

            step = max(1, int((policy.embed or {}).get("batch_size", 16)))
            total_embedded = 0
            for offset in range(0, len(eligible), step):
                if self._policy is not policy:
                    break
                chunk = eligible[offset : offset + step]
                vectors = self._encode_texts(policy, [clean_index_text(text) for _, text in chunk])
                if len(vectors) != len(chunk):
                    raise V2Error("semantic_unavailable", "embedding count mismatch")
                vec_dim = len(vectors[0])
                if dim == 0:
                    dim = vec_dim
                elif vec_dim != dim:
                    raise V2Error(
                        "semantic_dim_mismatch",
                        f"embedding dimension {vec_dim} does not match existing index {dim}",
                    )
                blob = bytearray()
                for vec in vectors:
                    if len(vec) != dim:
                        raise V2Error(
                            "semantic_dim_mismatch", "inconsistent vector dimension in batch"
                        )
                    blob.extend(pack_f16(vec))
                now_iso = datetime.now(UTC).isoformat(timespec="seconds")
                with self._sync_lock:
                    conn = self._connect()
                    try:
                        next_slot = (
                            (self.vec_path.stat().st_size // (dim * 2))
                            if self.vec_path.exists()
                            else 0
                        )
                        updates = [
                            (next_slot + idx, win_row) for idx, (win_row, _) in enumerate(chunk)
                        ]
                        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
                        fd = os.open(self.vec_path, flags, 0o600)
                        try:
                            os.write(fd, blob)
                            os.fchmod(fd, 0o600)
                            os.fsync(fd)
                        finally:
                            os.close(fd)
                        cur = conn.executemany(
                            "UPDATE windows SET vec_slot = ? WHERE window_row = ? AND vec_slot < 0",
                            updates,
                        )
                        conn.execute(
                            "INSERT INTO meta(key, value) VALUES ('embed_dim', ?) "
                            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            (str(dim),),
                        )
                        conn.execute(
                            "INSERT INTO meta(key, value) VALUES ('embed_recipe', ?) "
                            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            (recipe,),
                        )
                        conn.execute(
                            "INSERT INTO meta(key, value) VALUES ('indexed_at', ?) "
                            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                            (now_iso,),
                        )
                        conn.commit()
                        total_embedded += int(cur.rowcount) if cur.rowcount >= 0 else len(updates)
                    finally:
                        conn.close()
            return total_embedded

    def _window_allowed(
        self,
        row: sqlite3.Row,
        profile: CallerProfile,
        *,
        scope: str,
        chats: set[str] | None,
        after_ts: int | None,
        before_ts: int | None,
    ) -> bool:
        uname = str(row["chat_username"])
        cid = str(row["chat_id"])
        if not profile.permits_chat(uname, cid):
            return False
        kind = str(row["chat_kind"])
        if scope == "groups" and kind != "group":
            return False
        if scope == "direct" and kind != "direct":
            return False
        if chats and uname not in chats and cid not in chats:
            return False
        if after_ts is not None and int(row["end_ts"]) < after_ts:
            return False
        if before_ts is not None and int(row["start_ts"]) > before_ts:
            return False
        return True

    def _lexical_candidates(
        self,
        conn: sqlite3.Connection,
        query: str,
        profile: CallerProfile,
        *,
        scope: str,
        chats: set[str] | None,
        after_ts: int | None,
        before_ts: int | None,
        strict_and: bool,
    ) -> list[tuple[int, float]]:
        q_tokens = list(dict.fromkeys(tokenize_query_for_fts(query)))
        terms = [t.casefold() for t in query.split() if t.strip()]
        hits: list[tuple[int, float]] = []
        if q_tokens:
            fts_expr = " OR ".join(_fts_quote(tok) for tok in q_tokens)
            # Query windows_fts without JOIN first so SQLite FTS5 uses its native C top-K heap.
            fts_limit = LEXICAL_CANDIDATE_LIMIT * 8
            fts_rows = conn.execute(
                """
                SELECT rowid, bm25(windows_fts) AS rank
                FROM windows_fts
                WHERE windows_fts MATCH ?
                ORDER BY rank ASC
                LIMIT ?
                """,
                (fts_expr, fts_limit),
            ).fetchall()
            win_map: dict[int, sqlite3.Row] = {}
            if fts_rows:
                rowids = [int(r["rowid"]) for r in fts_rows]
                ph = ",".join("?" for _ in rowids)
                for wrow in conn.execute(
                    f"SELECT * FROM windows WHERE window_row IN ({ph})", tuple(rowids)
                ).fetchall():
                    win_map[int(wrow["window_row"])] = wrow
            seen_rows: set[int] = set()
            for frow in fts_rows:
                wr = int(frow["rowid"])
                row = win_map.get(wr)
                if row is None:
                    continue
                if not self._window_allowed(
                    row, profile, scope=scope, chats=chats, after_ts=after_ts, before_ts=before_ts
                ):
                    continue
                haystack = f"{row['chat_name']} {row['rendered_text']}".casefold()
                if strict_and and not all(term in haystack for term in terms):
                    continue
                score = max(0.001, -float(frow["rank"]))
                if query.casefold() in haystack:
                    score += 2.0
                hits.append((wr, score))
                seen_rows.add(wr)
                if len(hits) >= LEXICAL_CANDIDATE_LIMIT:
                    break
            has_filter = bool(
                chats
                or scope != "all"
                or after_ts is not None
                or before_ts is not None
                or profile.mode == "allowlist"
                or profile.deny_chats
            )
            if len(fts_rows) == fts_limit and len(hits) < LEXICAL_CANDIDATE_LIMIT and has_filter:
                clauses: list[str] = ["windows_fts MATCH ?"]
                params: list[Any] = [fts_expr]
                if after_ts is not None:
                    clauses.append("w.end_ts >= ?")
                    params.append(after_ts)
                if before_ts is not None:
                    clauses.append("w.start_ts <= ?")
                    params.append(before_ts)
                if scope == "groups":
                    clauses.append("w.chat_kind = 'group'")
                elif scope == "direct":
                    clauses.append("w.chat_kind = 'direct'")
                if chats:
                    c_list = sorted(chats)
                    c_ph = ",".join("?" for _ in c_list)
                    clauses.append(f"(w.chat_username IN ({c_ph}) OR w.chat_id IN ({c_ph}))")
                    params.extend(c_list)
                    params.extend(c_list)
                if profile.mode == "allowlist":
                    if not profile.allow_chats:
                        return hits
                    a_list = sorted(profile.allow_chats)
                    a_ph = ",".join("?" for _ in a_list)
                    clauses.append(f"(w.chat_username IN ({a_ph}) OR w.chat_id IN ({a_ph}))")
                    params.extend(a_list)
                    params.extend(a_list)
                params.append(LEXICAL_CANDIDATE_LIMIT * 4)
                fb_rows = conn.execute(
                    f"""
                    SELECT w.*, bm25(windows_fts) AS rank
                    FROM windows_fts
                    JOIN windows w ON w.window_row = windows_fts.rowid
                    WHERE {" AND ".join(clauses)}
                    ORDER BY rank ASC
                    LIMIT ?
                    """,
                    tuple(params),
                ).fetchall()
                for row in fb_rows:
                    wr = int(row["window_row"])
                    if wr in seen_rows:
                        continue
                    if not self._window_allowed(
                        row,
                        profile,
                        scope=scope,
                        chats=chats,
                        after_ts=after_ts,
                        before_ts=before_ts,
                    ):
                        continue
                    haystack = f"{row['chat_name']} {row['rendered_text']}".casefold()
                    if strict_and and not all(term in haystack for term in terms):
                        continue
                    score = max(0.001, -float(row["rank"]))
                    if query.casefold() in haystack:
                        score += 2.0
                    hits.append((wr, score))
                    seen_rows.add(wr)
                    if len(hits) >= LEXICAL_CANDIDATE_LIMIT:
                        break
        elif terms:
            for row in conn.execute("SELECT * FROM windows ORDER BY end_ts DESC").fetchall():
                if not self._window_allowed(
                    row, profile, scope=scope, chats=chats, after_ts=after_ts, before_ts=before_ts
                ):
                    continue
                haystack = f"{row['chat_name']} {row['rendered_text']}".casefold()
                if all(term in haystack for term in terms):
                    hits.append((int(row["window_row"]), 1.0))
                    if len(hits) >= LEXICAL_CANDIDATE_LIMIT:
                        break
        return hits

    def _dense_candidates(
        self,
        conn: sqlite3.Connection,
        query: str,
        profile: CallerProfile,
        *,
        policy: _SemanticPolicy,
        scope: str,
        chats: set[str] | None,
        after_ts: int | None,
        before_ts: int | None,
    ) -> list[tuple[int, float]] | None:
        """Return None when no vector can be queried, or a list of scored matches."""
        meta = self._index_meta(conn)
        dim = int(meta["embed_dim"]) if meta.get("embed_dim") else 0
        if dim <= 0 or not self.vec_path.is_file():
            return None
        raw_mat = self.vec_path.read_bytes()
        slot_count = len(raw_mat) // (dim * 2)
        if slot_count <= 0:
            return None
        rows = conn.execute(
            "SELECT window_row, vec_slot, chat_username, chat_id, chat_kind, start_ts, end_ts "
            "FROM windows WHERE vec_slot >= 0 AND vec_slot < ?",
            (slot_count,),
        )
        eligible: list[tuple[int, int]] = []
        for row in rows:
            if not self._window_allowed(
                row, profile, scope=scope, chats=chats, after_ts=after_ts, before_ts=before_ts
            ):
                continue
            if policy.permits(policy.embed, row):
                eligible.append((int(row["window_row"]), int(row["vec_slot"])))
        if not eligible:
            return None
        q_vec = self._encode_texts(policy, [query], is_query=True)[0]
        scores = cosine_scores_f16(raw_mat, slot_count, dim, q_vec)
        scored: list[tuple[int, float]] = []
        for window_row, slot in eligible:
            sim = scores[slot]
            if sim >= DENSE_MIN_COSINE:
                scored.append((window_row, sim))
        scored.sort(key=lambda item: item[1], reverse=True)
        return scored[:DENSE_CANDIDATE_LIMIT]

    @staticmethod
    def _pick_focus_msg_id(query: str, msg_ids: Sequence[str], msg_lines: Sequence[str]) -> str:
        if not msg_ids:
            return ""
        q_toks = set(tokenize_query_for_fts(query))
        best_idx = len(msg_ids) - 1
        best_overlap = -1
        for idx, line in enumerate(msg_lines):
            overlap = len(q_toks & set(tokenize_query_for_fts(line))) if q_toks else 0
            if overlap > best_overlap or (overlap == best_overlap and idx > best_idx):
                best_overlap = overlap
                best_idx = idx
        return str(msg_ids[best_idx])

    def search(
        self,
        engine: V2Engine,
        query: str,
        profile: CallerProfile,
        *,
        scope: str = "all",
        chats: Sequence[str] | None = None,
        days: int | None = 30,
        after: str | None = None,
        before: str | None = None,
        mode: str = "auto",
        rerank: bool = False,
        window: int = 3,
        limit: int = 30,
        raw_urls: bool = False,
        time_hints: bool = False,
        auto_sync: bool = True,
        voice_text_lookup: Callable[[str], str | None] | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        q_text = str(query or "").strip()
        if not q_text:
            raise V2Error("invalid_argument", "search query is required")
        if scope not in {"all", "groups", "direct"}:
            raise V2Error("invalid_argument", f"invalid scope: {scope}")
        if mode not in {"auto", "lexical", "hybrid", "semantic"}:
            raise V2Error("invalid_argument", f"invalid search mode: {mode}")
        if window < 0:
            raise V2Error("invalid_argument", "window must be >= 0")
        allow_raw = profile.require_raw_urls(raw_urls)
        bounded_limit = profile.clamp_limit(limit)

        after_ts = parse_timestamp(after, engine.timezone) if after else None
        before_ts = parse_timestamp(before, engine.timezone) if before else None
        if after_ts is None and days is not None and days > 0:
            after_ts = int(time.time() - days * 86400)
        chat_filter = {c.strip() for c in chats if c.strip()} if chats else None

        warnings: list[dict[str, Any]] = []
        if auto_sync:
            sync_info = self.sync_windows(
                engine,
                after_ts=after_ts,
                chats=chat_filter,
                voice_text_lookup=voice_text_lookup,
            )
            warnings.extend(sync_info.get("warnings") or [])

        policy = self._policy
        conn = self._connect()
        try:
            total_windows = int(conn.execute("SELECT COUNT(*) FROM windows").fetchone()[0])
            dense_windows = int(
                conn.execute("SELECT COUNT(*) FROM windows WHERE vec_slot >= 0").fetchone()[0]
            )
            lex_hits: list[tuple[int, float]] = []
            dense_hits: list[tuple[int, float]] = []
            dense_active = False

            if mode == "lexical":
                lex_hits = self._lexical_candidates(
                    conn,
                    q_text,
                    profile,
                    scope=scope,
                    chats=chat_filter,
                    after_ts=after_ts,
                    before_ts=before_ts,
                    strict_and=True,
                )
                base_retrieval_mode = "lexical_only"
            elif mode == "semantic":
                if dense_windows <= 0 or not self._has_encoder(policy):
                    raise V2Error(
                        "semantic_unavailable",
                        "semantic search requires a dense vector index and configured encoder",
                    )
                dense_result = self._dense_candidates(
                    conn,
                    q_text,
                    profile,
                    policy=policy,
                    scope=scope,
                    chats=chat_filter,
                    after_ts=after_ts,
                    before_ts=before_ts,
                )
                dense_hits = dense_result or []
                dense_active = True
                base_retrieval_mode = "semantic"
            else:
                lex_hits = self._lexical_candidates(
                    conn,
                    q_text,
                    profile,
                    scope=scope,
                    chats=chat_filter,
                    after_ts=after_ts,
                    before_ts=before_ts,
                    strict_and=False,
                )
                if dense_windows > 0 and self._has_encoder(policy):
                    try:
                        dense_result = self._dense_candidates(
                            conn,
                            q_text,
                            profile,
                            policy=policy,
                            scope=scope,
                            chats=chat_filter,
                            after_ts=after_ts,
                            before_ts=before_ts,
                        )
                        if dense_result is not None:
                            dense_hits = dense_result
                            dense_active = True
                    except V2Error as exc:
                        warnings.append(
                            {
                                "warning": "semantic_degraded",
                                "message": exc.message,
                                "retrieval_mode": "lexical_only",
                            }
                        )
                elif mode == "hybrid":
                    warnings.append(
                        {
                            "warning": "semantic_degraded",
                            "message": "dense vector index unavailable; degraded to lexical_only",
                            "retrieval_mode": "lexical_only",
                        }
                    )
                base_retrieval_mode = "hybrid" if dense_active else "lexical_only"

            fused: dict[int, float] = {}
            if dense_active and lex_hits:
                for rank, (win_row, _) in enumerate(lex_hits, start=1):
                    fused[win_row] = fused.get(win_row, 0.0) + 1.0 / (RRF_K + rank)
                for rank, (win_row, _) in enumerate(dense_hits, start=1):
                    fused[win_row] = fused.get(win_row, 0.0) + 1.0 / (RRF_K + rank)
                ordered = sorted(fused.items(), key=lambda item: item[1], reverse=True)
            elif dense_active:
                ordered = list(dense_hits)
            else:
                ordered = list(lex_hits)

            top_n = int(policy.rerank.get("top_n", RERANK_TOP_N))
            rerank_top_n = max(1, min(RERANK_TOP_N, top_n))
            row_map: dict[int, sqlite3.Row] = {}
            if ordered:
                top_ids = [win_row for win_row, _ in ordered[: max(bounded_limit, rerank_top_n)]]
                ph = ",".join("?" for _ in top_ids)
                for row in conn.execute(
                    f"SELECT * FROM windows WHERE window_row IN ({ph})", tuple(top_ids)
                ).fetchall():
                    row_map[int(row["window_row"])] = row

            should_rerank = rerank or (
                mode == "auto"
                and policy.rerank_default
                and (self.rerank_fn is not None or policy.rerank.get("endpoint"))
            )
            reranked_rows: set[int] = set()
            reranked_mode = "hybrid_reranked" if dense_active else "lexical_reranked"
            if should_rerank and ordered:
                # Only eligible positions may trade places. Local-only scores stay intact.
                positions = [
                    pos
                    for pos, (row_id, _) in enumerate(ordered[:rerank_top_n])
                    if row_id in row_map and policy.permits(policy.rerank, row_map[row_id])
                ]
                if positions:
                    row_ids = [ordered[pos][0] for pos in positions]
                    docs = [clean_index_text(str(row_map[r]["rendered_text"])) for r in row_ids]
                    try:
                        scores = self._rerank_texts(policy, q_text, docs)
                        ranked = sorted(
                            zip(row_ids, scores, strict=True),
                            key=lambda item: item[1],
                            reverse=True,
                        )
                        for pos, hit in zip(positions, ranked, strict=True):
                            ordered[pos] = hit
                        reranked_rows = set(row_ids)
                    except (V2Error, httpx.HTTPError, ValueError) as exc:
                        if rerank:
                            warnings.append(
                                {
                                    "warning": "reranker_unavailable",
                                    "message": (
                                        f"reranker failed ({exc}); keeping pre-rerank ranking"
                                    ),
                                }
                            )

            coverage = {
                "scope": scope,
                "after": format_timestamp(after_ts, engine.timezone) if after_ts else None,
                "before": format_timestamp(before_ts, engine.timezone) if before_ts else None,
                "indexed_windows": total_windows,
                "dense_windows": dense_windows,
            }
            if not ordered:
                warnings.append(
                    {
                        "warning": "search_empty_within_window",
                        "message": (
                            "no hits within searched window; does not prove full-history absence"
                        ),
                        "coverage": coverage,
                    }
                )
                return [], warnings

            results: list[dict[str, Any]] = []
            for win_row, score in ordered[:bounded_limit]:
                row = row_map.get(win_row)
                if row is None:
                    continue
                msg_meta = json.loads(str(row["messages_json"]))
                msg_ids = list(msg_meta.get("ids") or [])
                msg_lines = list(msg_meta.get("lines") or [])
                focus_id = self._pick_focus_msg_id(q_text, msg_ids, msg_lines)
                hydrated: list[dict[str, Any]] = []
                if focus_id:
                    try:
                        hydrated, _ = engine.read(
                            str(row["chat_username"]),
                            profile,
                            around=focus_id,
                            context=window,
                            raw_urls=allow_raw,
                            time_hints=time_hints,
                        )
                    except V2Error:
                        hydrated = []
                    if voice_text_lookup is not None:
                        for item in hydrated:
                            if item.get("kind") == "voice" and item.get("msg_id"):
                                vtxt = voice_text_lookup(str(item["msg_id"]))
                                if vtxt is not None:
                                    item["text"] = vtxt
                                    item["derived"] = True
                results.append(
                    {
                        "chat_id": str(row["chat_id"]),
                        "chat": str(row["chat_name"]),
                        "kind": str(row["chat_kind"]),
                        "focus_msg_id": focus_id,
                        "window_start": format_timestamp(int(row["start_ts"]), engine.timezone),
                        "window_end": format_timestamp(int(row["end_ts"]), engine.timezone),
                        "score": round(float(score), 4),
                        "retrieval_mode": (
                            reranked_mode if win_row in reranked_rows else base_retrieval_mode
                        ),
                        "coverage": coverage,
                        "messages": hydrated,
                        "read_around": {
                            "chat_id": str(row["chat_id"]),
                            "around": focus_id,
                            "context": 20,
                        },
                    }
                )
            return results, warnings
        finally:
            conn.close()
