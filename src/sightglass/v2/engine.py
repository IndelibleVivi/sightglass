"""Version-decoupled SQLCipher snapshot reader and Mode B direct fallback for Sightglass v2."""

from __future__ import annotations

import atexit
import fcntl
import hashlib
import hmac
import importlib
import os
import re
import shutil
import signal
import sqlite3
import struct
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from sightglass.source.macos_wechat.image_index import _read_varint
from sightglass.source.macos_wechat.keys import PAGE_SIZE, verify_page1

from .config import CallerProfile, KeyStore, V2Home, atomic_write_private
from .errors import V2Error
from .ids import (
    chat_id_for,
    decode_msg_id,
    encode_msg_id,
    format_timestamp,
    parse_timestamp,
    unnamed_group_label,
)
from .parser import (
    _MAX_FULL_FORWARDED_ITEMS,
    base_message_type,
    decode_message_content,
    msg_table_name,
    parse_v2_message,
)
from .snapshot import _clonefile_in_process, load_manifest, read_wechat_bundle_info
from .url_redaction import redact_text_urls

_MSG_SHARD_RE = re.compile(r"^message/(?:biz_)?message_\d+\.db$")
_MEDIA_SHARD_RE = re.compile(r"^message/media_\d+\.db$")
_MSG_TABLE_RE = re.compile(r"^Msg_[0-9a-f]{32}$")
_MIN_EPOCH_MS_SORTSEQ = 946_684_800_000
_SORTSEQ_SLACK_MS = 3_600_000
_SORTSEQ_LIMIT_PAD = 16
_REQUIRED_MSG_COLS = frozenset(
    {
        "local_id",
        "server_id",
        "local_type",
        "sort_seq",
        "create_time",
        "status",
        "message_content",
        "WCDB_CT_message_content",
    }
)
_SYSTEM_TYPES = frozenset({10000, 10002})
_MAX_ROOM_DATA_BYTES = 1024 * 1024
_MAX_ROOM_MEMBERS = 4096


def _clean_room_member_username(raw: bytes) -> str | None:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return None
    if not text or len(text) > 128 or any(ch in text for ch in ("\x00", "\n", "\r")):
        return None
    return text


def _parse_room_member(node: bytes) -> tuple[str, str] | None:
    username: str | None = None
    display_name = ""
    offset = 0
    while offset < len(node):
        key = _read_varint(node, offset)
        if key is None:
            return None
        raw_key, offset = key
        field_num = raw_key >> 3
        wire_type = raw_key & 0x07
        if field_num == 0:
            return None
        if wire_type == 0:
            val = _read_varint(node, offset)
            if val is None:
                return None
            _, offset = val
        elif wire_type == 1:
            offset += 8
        elif wire_type == 2:
            length_info = _read_varint(node, offset)
            if length_info is None:
                return None
            length, offset = length_info
            end = offset + length
            if length < 0 or end > len(node):
                return None
            chunk = node[offset:end]
            if field_num == 1:
                username = _clean_room_member_username(chunk)
            elif field_num == 2:
                try:
                    display_name = " ".join(chunk.decode("utf-8").split())[:120]
                except UnicodeDecodeError:
                    display_name = ""
            offset = end
        elif wire_type == 5:
            offset += 4
        else:
            return None
        if offset > len(node):
            return None
    if username and display_name:
        return username, display_name
    return None


def _parse_room_data_blob(payload: Any) -> dict[str, str]:
    """Bounded zero-dependency protobuf reader for WeChat chat_room.ext_buffer / RoomData."""
    if isinstance(payload, memoryview):
        payload = payload.tobytes()
    if not isinstance(payload, bytes) or not payload or len(payload) > _MAX_ROOM_DATA_BYTES:
        return {}
    cards: dict[str, str] = {}
    offset = 0
    seen = 0
    while offset < len(payload) and seen < _MAX_ROOM_MEMBERS:
        key = _read_varint(payload, offset)
        if key is None:
            break
        raw_key, offset = key
        field_num = raw_key >> 3
        wire_type = raw_key & 0x07
        if field_num == 0:
            break
        if wire_type == 0:
            val = _read_varint(payload, offset)
            if val is None:
                break
            _, offset = val
        elif wire_type == 1:
            offset += 8
        elif wire_type == 2:
            length_info = _read_varint(payload, offset)
            if length_info is None:
                break
            length, offset = length_info
            end = offset + length
            if length < 0 or end > len(payload):
                break
            if field_num == 1:
                seen += 1
                parsed = _parse_room_member(payload[offset:end])
                if parsed is not None:
                    cards[parsed[0]] = parsed[1]
            offset = end
        elif wire_type == 5:
            offset += 4
        else:
            break
        if offset > len(payload):
            break
    return cards


@dataclass(frozen=True)
class RawMessageRecord:
    shard: str
    chat_username: str
    chat_id: str
    chat_name: str
    is_group: bool
    rowid: int
    local_id: int
    server_id: int
    local_type: int
    sort_seq: int
    create_time: int
    status: int
    raw_content: Any
    content_type: Any
    packed_info_data: bytes | None
    real_sender_id: int | None
    mapped_sender: str | None
    msg_id: str
    sender_id: str
    sender_name: str


@dataclass(frozen=True)
class ConversationEntry:
    username: str
    chat_id: str
    kind: str  # "direct" | "group"
    name: str
    nickname: str
    remark: str
    last_timestamp: int
    unread_count: int
    shards: tuple[str, ...]


class V2Engine:
    """Shared read-only query engine for Steward (Mode A) and direct fallback (Mode B)."""

    def __init__(
        self,
        home: V2Home,
        keys: KeyStore,
        *,
        timezone: str = "Asia/Shanghai",
        self_wxid: str | None = None,
        stale_after_seconds: int = 900,
        cache_connections: bool = True,
        wechat_plist: Path | None = None,
        source_root: Path | None = None,
    ) -> None:
        self.home = home
        self.keys = keys
        self.timezone = timezone
        self.self_wxid = self_wxid or None
        self.stale_after_seconds = max(30, int(stale_after_seconds))
        self.cache_connections = cache_connections
        self.wechat_plist = wechat_plist
        self.source_root = source_root.resolve() if source_root is not None else None
        self._lock = threading.RLock()
        self._cached_generation: str | None = None
        self._cached_conns: dict[str, Any] = {}
        self._cached_verify: tuple[list[str], list[dict[str, str]]] | None = None
        self._cached_contacts: dict[str, tuple[str, str]] | None = None
        self._cached_strangers: dict[str, str] | None = None
        self._cached_room_cards: dict[str, dict[str, str]] | None = None
        self._cached_sessions: dict[str, tuple[int, int]] | None = None
        self._cached_shard_meta: dict[
            str, tuple[frozenset[str], dict[int, str], frozenset[str]]
        ] = {}
        self._cached_table_cols: dict[tuple[str, str], frozenset[str]] = {}
        self._cached_sortseq_ms: dict[tuple[str, str], bool] = {}
        self._snapshot_lock_fd: int | None = None
        self._temp_dir: Path | None = None
        self._decrypted_paths: dict[str, Path] = {}
        self._prev_handlers: dict[int, Any] = {}
        self._closed = False
        if not cache_connections:
            self._enter_mode_b()

    def _enter_mode_b(self) -> None:
        if not self.home.manifest_path.is_file():
            raise V2Error("steward_unavailable", "snapshot manifest is unavailable", exit_code=2)
        lock_fd = os.open(self.home.snapshot_lock, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        fcntl.flock(lock_fd, fcntl.LOCK_SH)
        self._snapshot_lock_fd = lock_fd
        self._temp_dir = Path(tempfile.mkdtemp(prefix="sightglass-v2-dec-"))
        os.chmod(self._temp_dir, 0o700)
        atexit.register(self.close)
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGTERM, signal.SIGHUP):
                self._prev_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, self._handle_signal)

    def _handle_signal(self, signum: int, _frame: Any) -> None:
        self.close()
        signal.signal(signum, signal.SIG_DFL)
        os.kill(os.getpid(), signum)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._close_cached_locked()
            temp_dir, self._temp_dir = self._temp_dir, None
            lock_fd, self._snapshot_lock_fd = self._snapshot_lock_fd, None
            handlers, self._prev_handlers = self._prev_handlers, {}
        if temp_dir is not None:
            shutil.rmtree(temp_dir, ignore_errors=True)
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)
        if handlers and threading.current_thread() is threading.main_thread():
            for sig, prev in handlers.items():
                try:
                    signal.signal(sig, prev)
                except (OSError, ValueError):
                    pass

    def _close_cached_locked(self) -> None:
        for conn in self._cached_conns.values():
            try:
                conn.close()
            except Exception:
                pass
        self._cached_conns.clear()
        self._cached_verify = None
        self._cached_contacts = None
        self._cached_strangers = None
        self._cached_room_cards = None
        self._cached_sessions = None
        self._cached_shard_meta.clear()
        self._cached_table_cols.clear()
        self._cached_sortseq_ms.clear()
        self._cached_generation = None

    def invalidate_cache(self) -> None:
        """Close all cached read-only SQLCipher handles before snapshot RENAME_SWAP."""
        with self._lock:
            self._close_cached_locked()

    @contextmanager
    def swap_guard(self) -> Iterator[None]:
        """Hold engine lock across cache close and atomic snapshot RENAME_SWAP."""
        with self._lock:
            self._close_cached_locked()
            yield

    def _manifest(self) -> dict[str, Any]:
        manifest = load_manifest(self.home)
        gen = str(manifest.get("generation_id") or "")
        with self._lock:
            if (
                self.cache_connections
                and self._cached_generation
                and self._cached_generation != gen
            ):
                self._close_cached_locked()
            self._cached_generation = gen
        return manifest

    def _snapshot_db_paths(self) -> list[str]:
        snap = self.home.snapshot_dir
        if not snap.is_dir():
            raise V2Error("snapshot_missing", "db_snapshot directory is missing")
        rels: list[str] = []
        for path in sorted(snap.rglob("*.db")):
            if path.is_symlink() or not path.is_file():
                continue
            rels.append(path.relative_to(snap).as_posix().lower())
        return rels

    def _verify_page1_file(self, relative: str) -> tuple[bool, str | None, str | None]:
        key_hex = self.keys.key_hex_for(relative)
        if key_hex is None:
            return False, "key_missing", None
        path = self.home.snapshot_dir / relative
        try:
            fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            try:
                page = os.read(fd, PAGE_SIZE)
            finally:
                os.close(fd)
        except OSError:
            return False, "shard_unreadable", None
        if len(page) < PAGE_SIZE or not verify_page1(bytes.fromhex(key_hex), page):
            return False, "key_refresh_required", None
        return True, None, page[:16].hex()

    def _open_sqlcipher_ro(
        self, db_path: Path, key_hex: str, salt_hex: str, *, query_only: bool = True
    ) -> Any:
        sqlite = importlib.import_module("sqlcipher3.dbapi2")
        conn = sqlite.connect(
            f"file:{quote(str(db_path), safe='/')}?mode=ro",
            uri=True,
            check_same_thread=False,
        )
        conn.row_factory = sqlite.Row
        conn.execute(f'''PRAGMA key = "x'{key_hex}{salt_hex}'"''')
        if query_only:
            conn.execute("PRAGMA query_only = ON")
        return conn

    @staticmethod
    def _copy_or_clone(src: Path, dst: Path) -> None:
        if dst.exists():
            dst.unlink()
        if sys.platform == "darwin":
            try:
                _clonefile_in_process(src, dst)
                return
            except (V2Error, OSError):
                if dst.exists():
                    dst.unlink()
        shutil.copy2(src, dst)

    def _raw_decrypt_sqlcipher4(
        self, enc_copy: Path, plain_path: Path, key_hex: str, salt_hex: str
    ) -> None:
        """Decrypt a private SQLCipher 4 staging copy page-by-page after WAL folding.

        Used as a fallback when ``sqlcipher_export`` aborts on benign WCDB duplicate
        overflow references inside unused tables. Never touches ``db_snapshot``.
        """
        wal_path = Path(f"{enc_copy}-wal")
        if wal_path.is_file():
            sqlite = importlib.import_module("sqlcipher3.dbapi2")
            conn = sqlite.connect(str(enc_copy))
            try:
                conn.execute(f'''PRAGMA key = "x'{key_hex}{salt_hex}'"''')
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            finally:
                conn.close()
        data = enc_copy.read_bytes()
        if len(data) < PAGE_SIZE or len(data) % PAGE_SIZE != 0:
            raise V2Error("key_refresh_required", f"invalid shard size: {enc_copy.name}")
        raw_key = bytes.fromhex(key_hex)
        salt = data[:16]
        mac_salt = bytes(b ^ 0x3A for b in salt)
        mac_key = hashlib.pbkdf2_hmac("sha512", raw_key, mac_salt, 2, dklen=32)
        out = bytearray()
        page_count = len(data) // PAGE_SIZE
        for pno in range(1, page_count + 1):
            page = data[(pno - 1) * PAGE_SIZE : pno * PAGE_SIZE]
            off = 16 if pno == 1 else 0
            verifier = hmac.new(mac_key, page[off : PAGE_SIZE - 64], hashlib.sha512)
            verifier.update(struct.pack("<I", pno))
            if not hmac.compare_digest(verifier.digest(), page[PAGE_SIZE - 64 :]):
                raise V2Error(
                    "key_refresh_required",
                    f"SQLCipher page {pno} HMAC mismatch for {enc_copy.name}",
                )
            iv = page[PAGE_SIZE - 80 : PAGE_SIZE - 64]
            decryptor = Cipher(algorithms.AES(raw_key), modes.CBC(iv)).decryptor()
            pt = decryptor.update(page[off : PAGE_SIZE - 80]) + decryptor.finalize()
            if pno == 1:
                out.extend(b"SQLite format 3\x00")
            out.extend(pt)
            out.extend(b"\x00" * 80)
        # Switch journal format bytes to single-file rollback since WAL is folded.
        out[18] = 1
        out[19] = 1
        atomic_write_private(plain_path, bytes(out), 0o600)

    def _ensure_mode_b_staged(self, relative: str) -> tuple[Path, str, str]:
        """Stage a CoW encrypted copy of one shard (+ -wal) inside self._temp_dir."""
        assert self._temp_dir is not None
        ok, reason, salt_hex = self._verify_page1_file(relative)
        if not ok or salt_hex is None:
            raise V2Error(
                reason or "key_refresh_required",
                f"shard {relative} cannot be decrypted ({reason})",
                details={"shard": relative},
            )
        key_hex = self.keys.key_hex_for(relative)
        assert key_hex is not None
        enc_copy = self._temp_dir / "enc" / relative
        if not enc_copy.is_file():
            enc_copy.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            src_db = self.home.snapshot_dir / relative
            self._copy_or_clone(src_db, enc_copy)
            src_wal = Path(f"{src_db}-wal")
            if src_wal.is_file() and not src_wal.is_symlink():
                self._copy_or_clone(src_wal, Path(f"{enc_copy}-wal"))
        return enc_copy, key_hex, salt_hex

    def _ensure_mode_b_decrypted(self, relative: str) -> Path:
        assert self._temp_dir is not None
        cached = self._decrypted_paths.get(relative)
        if cached is not None and cached.is_file():
            return cached
        enc_copy, key_hex, salt_hex = self._ensure_mode_b_staged(relative)
        plain_path = self._temp_dir / "plain" / relative
        plain_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Source encrypted copy remains mode=ro via URI; query_only is omitted
        # solely so sqlcipher_export can write the attached private temp file.
        conn = self._open_sqlcipher_ro(enc_copy, key_hex, salt_hex, query_only=False)
        export_failed = False
        try:
            escaped = str(plain_path).replace("'", "''")
            conn.execute(f"ATTACH DATABASE '{escaped}' AS plaintext KEY ''")
            conn.execute("SELECT sqlcipher_export('plaintext')")
            conn.execute("DETACH DATABASE plaintext")
        except Exception:
            export_failed = True
        finally:
            conn.close()
        if export_failed:
            plain_path.unlink(missing_ok=True)
            self._raw_decrypt_sqlcipher4(enc_copy, plain_path, key_hex, salt_hex)
        os.chmod(plain_path, 0o600)
        self._decrypted_paths[relative] = plain_path
        return plain_path

    @contextmanager
    def _open_metadata_ro(self, relative: str) -> Iterator[Any]:
        """Yield a short-lived read-only SQLCipher handle without full Mode B export.

        Stages a private CoW copy in ``self._temp_dir`` for Mode B so WAL ``-shm``
        index files are never written inside ``db_snapshot``.
        """
        with self._lock:
            if self.cache_connections or relative in self._decrypted_paths:
                with self.open_shard(relative) as conn:
                    yield conn
                return
            enc_copy, key_hex, salt_hex = self._ensure_mode_b_staged(relative)
            conn = self._open_sqlcipher_ro(enc_copy, key_hex, salt_hex)
            try:
                yield conn
            finally:
                conn.close()

    @contextmanager
    def open_shard(self, relative: str) -> Iterator[Any]:
        """Yield a read-only DB connection for one verified snapshot shard."""
        with self._lock:
            if self.cache_connections:
                conn = self._cached_conns.get(relative)
                if conn is None:
                    ok, reason, salt_hex = self._verify_page1_file(relative)
                    if not ok or salt_hex is None:
                        raise V2Error(
                            reason or "key_refresh_required",
                            f"shard {relative} is unreadable ({reason})",
                            details={"shard": relative},
                        )
                    key_hex = self.keys.key_hex_for(relative)
                    assert key_hex is not None
                    conn = self._open_sqlcipher_ro(
                        self.home.snapshot_dir / relative, key_hex, salt_hex
                    )
                    self._cached_conns[relative] = conn
                yield conn
                return
            plain_path = self._ensure_mode_b_decrypted(relative)
            conn = sqlite3.connect(f"file:{quote(str(plain_path), safe='/')}?mode=ro", uri=True)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only = ON")
            try:
                yield conn
            finally:
                conn.close()

    def _probe_shard_schema(self, relative: str) -> tuple[bool, str | None]:
        try:
            with self._open_metadata_ro(relative) as conn:
                tables = {
                    str(row[0])
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                if relative == "contact/contact.db":
                    if "contact" not in tables:
                        return False, "schema_invalid"
                    cols = {
                        str(r[1]) for r in conn.execute("PRAGMA table_info(contact)").fetchall()
                    }
                    if not {"username", "nick_name", "remark"}.issubset(cols):
                        return False, "schema_invalid"
                elif relative == "session/session.db":
                    if "SessionTable" not in tables:
                        return False, "schema_invalid"
                    cols = {
                        str(r[1])
                        for r in conn.execute("PRAGMA table_info(SessionTable)").fetchall()
                    }
                    if not {"username", "last_timestamp"}.issubset(cols):
                        return False, "schema_invalid"
                elif _MSG_SHARD_RE.fullmatch(relative):
                    msg_tables = [t for t in tables if _MSG_TABLE_RE.fullmatch(t)]
                    for tbl in msg_tables[:1]:
                        cols = {
                            str(r[1])
                            for r in conn.execute(f"PRAGMA table_info([{tbl}])").fetchall()
                        }
                        if not _REQUIRED_MSG_COLS.issubset(cols):
                            return False, "schema_invalid"
        except V2Error as exc:
            return False, exc.code
        except Exception:
            return False, "key_refresh_required"
        return True, None

    def verify_shards(self) -> tuple[list[str], list[dict[str, str]]]:
        """Verify page-1 HMAC and basic schema independently of WeChat app version."""
        self._manifest()
        with self._lock:
            if self._cached_verify is not None:
                return list(self._cached_verify[0]), [dict(x) for x in self._cached_verify[1]]
            verified: list[str] = []
            unreadable: list[dict[str, str]] = []
            for rel in self._snapshot_db_paths():
                ok, reason, _ = self._verify_page1_file(rel)
                if not ok:
                    unreadable.append({"shard": rel, "reason": reason or "key_refresh_required"})
                    continue
                schema_ok, schema_reason = self._probe_shard_schema(rel)
                if not schema_ok:
                    unreadable.append({"shard": rel, "reason": schema_reason or "schema_invalid"})
                    continue
                verified.append(rel)
            self._cached_verify = (verified, unreadable)
            return list(verified), [dict(x) for x in unreadable]

    def _warnings_for_unreadable(self, unreadable: list[dict[str, str]]) -> list[dict[str, Any]]:
        relevant = [
            item
            for item in unreadable
            if item.get("shard") in {"contact/contact.db", "session/session.db"}
            or _MSG_SHARD_RE.fullmatch(str(item.get("shard") or ""))
        ]
        if not relevant:
            return []
        return [
            {
                "warning": "unreadable_shards",
                "message": f"{len(relevant)} shard(s) require key refresh or schema inspection",
                "shards": relevant,
            }
        ]

    def _require_core_shards(self) -> tuple[list[str], list[dict[str, str]]]:
        verified, unreadable = self.verify_shards()
        for required in ("contact/contact.db", "session/session.db"):
            if required not in verified:
                raise V2Error(
                    "key_refresh_required",
                    f"required shard unavailable: {required}",
                    details={"shard": required, "unreadable_shards": unreadable},
                )
        return verified, unreadable

    def _semantic_index_status(self) -> dict[str, Any]:
        db_path = self.home.index_dir / "semantic.sqlite"
        if not db_path.is_file() or db_path.is_symlink():
            return {
                "present": False,
                "windows": 0,
                "dense_vectors": 0,
                "embed_recipe": None,
                "indexed_at": None,
            }
        try:
            conn = sqlite3.connect(f"file:{quote(str(db_path), safe='/')}?mode=ro", uri=True)
            try:
                win_count = int(conn.execute("SELECT COUNT(*) FROM windows").fetchone()[0])
                dense_count = int(
                    conn.execute("SELECT COUNT(*) FROM windows WHERE vec_slot >= 0").fetchone()[0]
                )
                meta = {
                    str(r[0]): str(r[1])
                    for r in conn.execute("SELECT key, value FROM meta").fetchall()
                }
            finally:
                conn.close()
            return {
                "present": True,
                "windows": win_count,
                "dense_vectors": dense_count,
                "embed_recipe": meta.get("embed_recipe") or None,
                "indexed_at": meta.get("indexed_at") or None,
            }
        except sqlite3.Error:
            return {
                "present": True,
                "windows": 0,
                "dense_vectors": 0,
                "embed_recipe": None,
                "indexed_at": None,
            }

    def snapshot_generation_id(self) -> str:
        return str(self._manifest().get("generation_id") or "")

    def status(
        self,
        *,
        diagnostic: bool = False,
        broker_online: bool = False,
        last_refresh_error: str | None = None,
        last_embed_error: str | None = None,
        last_index_error: str | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        manifest = self._manifest()
        verified, unreadable = self.verify_shards()
        checked_at = str(manifest.get("checked_at") or "")
        stale = False
        if checked_at:
            try:
                parsed = datetime.fromisoformat(checked_at.replace("Z", "+00:00"))
                stale = (datetime.now(UTC) - parsed).total_seconds() > self.stale_after_seconds
            except ValueError:
                stale = True
        cas_bytes = 0
        cas_objects = 0
        sha_dir = self.home.cas_dir / "sha256"
        if sha_dir.is_dir():
            for item in sha_dir.rglob("*"):
                if item.is_file() and not item.is_symlink():
                    cas_objects += 1
                    cas_bytes += item.stat().st_size
        row: dict[str, Any] = {
            "snapshot": {
                "generation_id": manifest.get("generation_id"),
                "published_at": manifest.get("published_at"),
                "checked_at": checked_at,
                "latest_file_at": manifest.get("latest_file_at"),
                "stale": stale,
            },
            "verified_shards": verified,
            "unreadable_shards": unreadable,
            "wechat_bundle": manifest.get("wechat_bundle")
            or read_wechat_bundle_info(self.wechat_plist),
            "broker_online": broker_online,
            "cas": {"objects": cas_objects, "bytes": cas_bytes},
            "semantic_index": self._semantic_index_status(),
        }
        if diagnostic:
            row["timezone"] = self.timezone
            row["mode"] = "broker" if self.cache_connections else "direct_snapshot"
            if last_refresh_error is not None:
                row["last_refresh_error"] = last_refresh_error
            if last_embed_error is not None:
                row["last_embed_error"] = last_embed_error
            if last_index_error is not None:
                row["last_index_error"] = last_index_error
        return row, self._warnings_for_unreadable(unreadable)

    def _contacts_map(self) -> dict[str, tuple[str, str]]:
        self._manifest()
        with self._lock:
            if self._cached_contacts is not None:
                return self._cached_contacts
        with self.open_shard("contact/contact.db") as conn:
            rows = conn.execute("SELECT username, nick_name, remark FROM contact").fetchall()
        result: dict[str, tuple[str, str]] = {}
        for row in rows:
            username = str(row["username"] or "")
            if username:
                result[username] = (str(row["nick_name"] or ""), str(row["remark"] or ""))
        with self._lock:
            self._cached_contacts = result
        return result

    def _strangers_map(self) -> dict[str, str]:
        self._manifest()
        with self._lock:
            if self._cached_strangers is not None:
                return self._cached_strangers
        result: dict[str, str] = {}
        try:
            with self.open_shard("contact/contact.db") as conn:
                has_tbl = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='stranger'"
                ).fetchone()
                if has_tbl is not None:
                    cols = {
                        str(r[1]) for r in conn.execute("PRAGMA table_info(stranger)").fetchall()
                    }
                    if {"username", "nick_name"}.issubset(cols):
                        for row in conn.execute(
                            "SELECT username, nick_name FROM stranger "
                            "WHERE username IS NOT NULL AND nick_name IS NOT NULL"
                        ).fetchall():
                            uname = str(row["username"] or "")
                            nick = str(row["nick_name"] or "").strip()
                            if uname and nick:
                                result[uname] = nick
        except (V2Error, Exception):
            result = {}
        with self._lock:
            self._cached_strangers = result
        return result

    def _room_cards_map(self) -> dict[str, dict[str, str]]:
        self._manifest()
        with self._lock:
            if self._cached_room_cards is not None:
                return self._cached_room_cards
        result: dict[str, dict[str, str]] = {}
        try:
            with self.open_shard("contact/contact.db") as conn:
                tables = {
                    str(r[0])
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                room_tbl: str | None = None
                user_col: str | None = None
                blob_col: str | None = None
                for cand_tbl, cand_user, cand_blob in (
                    ("chat_room", "username", "ext_buffer"),
                    ("ChatRoom", "ChatRoomName", "RoomData"),
                ):
                    if cand_tbl not in tables:
                        continue
                    cols = {
                        str(r[1])
                        for r in conn.execute(f"PRAGMA table_info([{cand_tbl}])").fetchall()
                    }
                    if {cand_user, cand_blob}.issubset(cols):
                        room_tbl, user_col, blob_col = cand_tbl, cand_user, cand_blob
                        break
                if room_tbl and user_col and blob_col:
                    for row in conn.execute(
                        f"SELECT [{user_col}], [{blob_col}] FROM [{room_tbl}] "
                        f"WHERE [{user_col}] IS NOT NULL AND [{blob_col}] IS NOT NULL"
                    ).fetchall():
                        room_id = str(row[0] or "")
                        if not room_id:
                            continue
                        parsed = _parse_room_data_blob(row[1])
                        if parsed:
                            result[room_id] = parsed
        except (V2Error, Exception):
            result = {}
        with self._lock:
            self._cached_room_cards = result
        return result

    def _sessions_map(self) -> dict[str, tuple[int, int]]:
        self._manifest()
        with self._lock:
            if self._cached_sessions is not None:
                return self._cached_sessions
        with self.open_shard("session/session.db") as conn:
            rows = conn.execute(
                "SELECT username, last_timestamp, COALESCE(unread_count, 0) AS unread_count "
                "FROM SessionTable"
            ).fetchall()
        result: dict[str, tuple[int, int]] = {}
        for row in rows:
            username = str(row["username"] or "")
            if username:
                result[username] = (
                    int(row["last_timestamp"] or 0),
                    max(0, int(row["unread_count"] or 0)),
                )
        with self._lock:
            self._cached_sessions = result
        return result

    def _shard_tables_and_names(
        self, relative: str
    ) -> tuple[frozenset[str], dict[int, str], frozenset[str]]:
        self._manifest()
        with self._lock:
            if relative in self._cached_shard_meta:
                return self._cached_shard_meta[relative]
        with self._open_metadata_ro(relative) as conn:
            msg_tables = frozenset(
                str(r[0])
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'"
                ).fetchall()
                if _MSG_TABLE_RE.fullmatch(str(r[0]))
            )
            has_name2id = (
                conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='Name2Id'"
                ).fetchone()
                is not None
            )
            id_to_name: dict[int, str] = {}
            if has_name2id:
                for row in conn.execute(
                    "SELECT rowid, user_name FROM Name2Id WHERE user_name IS NOT NULL"
                ).fetchall():
                    if row[1]:
                        id_to_name[int(row[0])] = str(row[1])
        value = (msg_tables, id_to_name, frozenset(id_to_name.values()))
        with self._lock:
            self._cached_shard_meta[relative] = value
        return value

    def _table_columns(self, relative: str, table: str) -> frozenset[str]:
        key = (relative, table)
        with self._lock:
            if key in self._cached_table_cols:
                return self._cached_table_cols[key]
        with self._open_metadata_ro(relative) as conn:
            cols = frozenset(
                str(r[1]) for r in conn.execute(f"PRAGMA table_info([{table}])").fetchall()
            )
        with self._lock:
            self._cached_table_cols[key] = cols
        return cols

    def _table_has_ms_sortseq_index(self, relative: str, table: str) -> bool:
        key = (relative, table)
        with self._lock:
            cached = self._cached_sortseq_ms.get(key)
            if cached is not None:
                return cached
        has_leading_idx = False
        is_clean_ms = False
        with self.open_shard(relative) as conn:
            for idx_row in conn.execute(f"PRAGMA index_list([{table}])").fetchall():
                if len(idx_row) > 4 and int(idx_row[4] or 0) != 0:
                    continue
                idx_name = str(idx_row[1]).replace('"', '""')
                info_rows = conn.execute(f'PRAGMA index_info("{idx_name}")').fetchall()
                if any(int(r[0]) == 0 and str(r[2]) == "sort_seq" for r in info_rows):
                    has_leading_idx = True
                    break
            if has_leading_idx:
                has_null = conn.execute(
                    f"SELECT 1 FROM [{table}] WHERE sort_seq IS NULL LIMIT 1"
                ).fetchone()
                has_small = conn.execute(
                    f"SELECT 1 FROM [{table}] WHERE sort_seq < ? LIMIT 1",
                    (_MIN_EPOCH_MS_SORTSEQ,),
                ).fetchone()
                is_clean_ms = has_null is None and has_small is None
        with self._lock:
            self._cached_sortseq_ms[key] = is_clean_ms
        return is_clean_ms

    def chat_tail_signature(self, entry: ConversationEntry) -> str:
        """Return an O(log N) digest of a conversation's tail rows across shards."""
        digest = hashlib.sha256()
        digest.update(f"ts:{entry.last_timestamp}\n".encode())
        table = msg_table_name(entry.username)
        for shard in sorted(entry.shards):
            digest.update(f"s:{shard}\n".encode())
            with self.open_shard(shard) as conn:
                rows = conn.execute(
                    f"SELECT rowid, COALESCE(sort_seq, 0), COALESCE(create_time, 0), "
                    f"COALESCE(local_type, 0), COALESCE(status, 0) "
                    f"FROM [{table}] ORDER BY rowid DESC LIMIT 5"
                ).fetchall()
            for row in rows:
                digest.update(f"{row[0]}:{row[1]}:{row[2]}:{row[3]}:{row[4]}\n".encode())
        return f"v2tail:{digest.hexdigest()[:24]}"

    def catalog_entries(
        self, profile: CallerProfile
    ) -> tuple[list[ConversationEntry], list[dict[str, Any]]]:
        return self._catalog(profile)

    def _catalog(
        self, profile: CallerProfile
    ) -> tuple[list[ConversationEntry], list[dict[str, Any]]]:
        verified, unreadable = self._require_core_shards()
        contacts = self._contacts_map()
        sessions = self._sessions_map()
        msg_shards = [r for r in verified if _MSG_SHARD_RE.fullmatch(r)]
        table_shards: dict[str, list[str]] = {}
        name2id_users: set[str] = set()
        for rel in msg_shards:
            tables, _, names = self._shard_tables_and_names(rel)
            name2id_users.update(names)
            for tbl in tables:
                table_shards.setdefault(tbl, []).append(rel)
        known_users = set(contacts) | set(sessions) | name2id_users
        entries: list[ConversationEntry] = []
        for username in sorted(known_users):
            tbl = msg_table_name(username)
            shards = tuple(table_shards.get(tbl, ()))
            if not shards:
                # SessionTable UI containers lack any backing Msg_* table.
                continue
            cid = chat_id_for(username)
            if not profile.permits_chat(username, cid):
                continue
            nickname, remark = contacts.get(username, ("", ""))
            is_group = "@chatroom" in username
            name = remark or nickname or (unnamed_group_label(cid) if is_group else username)
            last_ts, unread = sessions.get(username, (0, 0))
            entries.append(
                ConversationEntry(
                    username=username,
                    chat_id=cid,
                    kind="group" if is_group else "direct",
                    name=name,
                    nickname=nickname,
                    remark=remark,
                    last_timestamp=last_ts,
                    unread_count=unread,
                    shards=shards,
                )
            )
        entries.sort(key=lambda e: (e.last_timestamp, e.username), reverse=True)
        return entries, self._warnings_for_unreadable(unreadable)

    def _latest_summary(
        self, entry: ConversationEntry, contacts: dict[str, tuple[str, str]]
    ) -> tuple[int, str]:
        best_ts = entry.last_timestamp
        best_rec: RawMessageRecord | None = None
        for rel in entry.shards:
            recs = self._read_shard_records(entry, rel, contacts, limit=1, desc=True)
            if recs and (
                best_rec is None or self._sort_tuple(recs[0]) > self._sort_tuple(best_rec)
            ):
                best_rec = recs[0]
        if best_rec is None:
            return best_ts, ""
        best_ts = max(best_ts, best_rec.create_time)
        parsed = parse_v2_message(
            chat_username=entry.username,
            is_group=entry.kind == "group",
            sender_id=best_rec.sender_id,
            local_type=best_rec.local_type,
            raw_content=best_rec.raw_content,
            content_type=best_rec.content_type,
            raw_urls=False,
        )
        summary = parsed.text if parsed.text else f"[{parsed.kind}]"
        cleaned = redact_text_urls(" ".join(summary.split()))
        if (
            entry.kind == "group"
            and best_rec.sender_id not in {"system", "unresolved", ""}
            and best_rec.sender_name
        ):
            cleaned = f"{best_rec.sender_name}: {cleaned}"
        return best_ts, cleaned[:160]

    def sessions(
        self,
        profile: CallerProfile,
        *,
        limit: int = 20,
        kind: str = "all",
        unread_only: bool = False,
        hours: float | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if kind not in {"all", "direct", "group"}:
            raise V2Error("invalid_argument", f"invalid session kind: {kind}")
        cutoff: int | None = None
        if hours is not None:
            if hours <= 0:
                raise V2Error("invalid_argument", "hours must be > 0")
            cutoff = int(time.time() - hours * 3600)
        bounded = profile.clamp_limit(limit)
        entries, warnings = self._catalog(profile)
        filtered = [e for e in entries if kind == "all" or e.kind == kind]
        if unread_only:
            filtered = [e for e in filtered if e.unread_count > 0]
        if cutoff is not None:
            selected = [
                e for e in filtered if e.last_timestamp >= cutoff - 86400 or e.unread_count > 0
            ]
        else:
            active = [e for e in filtered if e.last_timestamp > 0]
            inactive = [e for e in filtered if e.last_timestamp <= 0]
            selected = active[: bounded + 5] + inactive[: max(0, bounded - len(active))]
        contacts = self._contacts_map()
        rows: list[dict[str, Any]] = []
        for entry in selected:
            ts, summary = self._latest_summary(entry, contacts)
            if cutoff is not None and ts < cutoff:
                continue
            rows.append(
                {
                    "chat_id": entry.chat_id,
                    "raw_id": entry.username,
                    "kind": entry.kind,
                    "name": entry.name,
                    "time": format_timestamp(ts, self.timezone) if ts > 0 else None,
                    "unread": entry.unread_count,
                    "summary": summary,
                    "_ts": ts,
                }
            )
        rows.sort(key=lambda r: (r["_ts"], r["raw_id"]), reverse=True)
        out: list[dict[str, Any]] = []
        for row in rows[:bounded]:
            row.pop("_ts", None)
            out.append(row)
        return out, warnings

    def contacts(
        self, profile: CallerProfile, *, query: str | None = None
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        verified, unreadable = self._require_core_shards()
        del verified
        q = (query or "").strip().casefold()
        contacts = self._contacts_map()
        rows: list[dict[str, Any]] = []
        for username in sorted(contacts):
            if "@chatroom" in username:
                continue
            cid = chat_id_for(username)
            if not profile.permits_chat(username, cid):
                continue
            nickname, remark = contacts[username]
            name = remark or nickname or username
            if (
                q
                and q not in username.casefold()
                and q not in nickname.casefold()
                and q not in remark.casefold()
            ):
                continue
            rows.append(
                {
                    "chat_id": cid,
                    "raw_id": username,
                    "name": name,
                    "nickname": nickname,
                    "remark": remark,
                }
            )
        return rows, self._warnings_for_unreadable(unreadable)

    def groups(
        self, profile: CallerProfile, *, query: str | None = None
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        entries, warnings = self._catalog(profile)
        q = (query or "").strip().casefold()
        rows: list[dict[str, Any]] = []
        for entry in entries:
            if entry.kind != "group":
                continue
            if (
                q
                and q not in entry.username.casefold()
                and q not in entry.chat_id.casefold()
                and q not in entry.name.casefold()
                and q not in entry.nickname.casefold()
                and q not in entry.remark.casefold()
            ):
                continue
            rows.append(
                {
                    "chat_id": entry.chat_id,
                    "raw_id": entry.username,
                    "name": entry.name,
                    "nickname": entry.nickname,
                    "remark": entry.remark,
                }
            )
        return rows, warnings

    def _resolve_chat(
        self, selector: str, profile: CallerProfile
    ) -> tuple[ConversationEntry, list[dict[str, Any]]]:
        entries, warnings = self._catalog(profile)
        needle = selector.strip()
        if not needle:
            raise V2Error("invalid_argument", "chat selector is required")
        exact = [e for e in entries if e.chat_id == needle or e.username == needle]
        if len(exact) == 1:
            return exact[0], warnings
        folded = needle.casefold()
        named = [
            e
            for e in entries
            if e.name.casefold() == folded
            or e.remark.casefold() == folded
            or e.nickname.casefold() == folded
        ]
        if len(named) == 1:
            return named[0], warnings
        if len(named) > 1:
            raise V2Error(
                "chat_ambiguous",
                f"multiple conversations match '{needle}'; use chat_id or raw_id",
                details={
                    "candidates": [
                        {"chat_id": e.chat_id, "raw_id": e.username, "name": e.name, "kind": e.kind}
                        for e in named
                    ]
                },
            )
        sub = [
            e
            for e in entries
            if folded in e.name.casefold()
            or folded in e.remark.casefold()
            or folded in e.nickname.casefold()
        ]
        if len(sub) == 1:
            return sub[0], warnings
        if len(sub) > 1:
            raise V2Error(
                "chat_ambiguous",
                f"multiple conversations match '{needle}'; use chat_id or raw_id",
                details={
                    "candidates": [
                        {"chat_id": e.chat_id, "raw_id": e.username, "name": e.name, "kind": e.kind}
                        for e in sub
                    ]
                },
            )
        unreadable_msg = [u for u in warnings if u.get("warning") == "unreadable_shards"]
        if unreadable_msg:
            all_unreadable = unreadable_msg[0].get("shards", [])
            if any(_MSG_SHARD_RE.fullmatch(str(item.get("shard", ""))) for item in all_unreadable):
                raise V2Error(
                    "key_refresh_required",
                    f"conversation '{needle}' not found in verified shards; "
                    "some message shards require key refresh",
                    details={"unreadable_shards": all_unreadable},
                )
        raise V2Error("chat_not_found", f"conversation not found: {needle}")

    @staticmethod
    def _group_member_display(
        member_id: str,
        contacts: dict[str, tuple[str, str]],
        strangers: dict[str, str],
        room_cards: dict[str, str],
    ) -> str:
        nick, rem = contacts.get(member_id, ("", ""))
        card = room_cards.get(member_id, "")
        stranger_nick = strangers.get(member_id, "")
        return rem or card or nick or stranger_nick or member_id

    def _attribute_sender(
        self,
        entry: ConversationEntry,
        *,
        local_type: int,
        status: int,
        raw_content: Any,
        content_type: Any,
        real_sender_id: int | None,
        mapped_sender: str | None,
        has_name2id: bool,
        contacts: dict[str, tuple[str, str]],
        strangers: dict[str, str] | None = None,
        room_cards: dict[str, str] | None = None,
    ) -> tuple[str, str]:
        msg_type = base_message_type(local_type)
        if msg_type in _SYSTEM_TYPES:
            return "system", "系统消息"

        strangers_map = strangers or {}
        cards_map = room_cards or {}

        if entry.kind == "direct":
            # v6.r2 rule: exact same-shard peer Name2Id mapping outranks status=3.
            if mapped_sender == entry.username:
                nick, rem = contacts.get(entry.username, ("", ""))
                stranger_nick = strangers_map.get(entry.username, "")
                return entry.username, rem or nick or stranger_nick or entry.name
            has_sender_evidence = bool(
                mapped_sender or (real_sender_id is not None and real_sender_id != 0)
            )
            if has_sender_evidence:
                if self.self_wxid and mapped_sender == self.self_wxid:
                    return "self", "我"
                return "unresolved", "未核实发送方"
            if status in {2, 3}:
                return "self", "我"
            if status in {0, 1}:
                nick, rem = contacts.get(entry.username, ("", ""))
                stranger_nick = strangers_map.get(entry.username, "")
                return entry.username, rem or nick or stranger_nick or entry.name
            return "unresolved", "未核实发送方"

        # Group chat attribution.
        decoded = decode_message_content(raw_content, content_type)
        prefix = decoded.split(":\n", 1)[0] if ":\n" in decoded else None
        if has_name2id:
            if prefix and mapped_sender == prefix:
                return prefix, self._group_member_display(
                    prefix, contacts, strangers_map, cards_map
                )
            if prefix:
                return "unresolved", "未核实成员"
            if mapped_sender and mapped_sender != entry.username and status in {0, 1}:
                return mapped_sender, self._group_member_display(
                    mapped_sender, contacts, strangers_map, cards_map
                )
            if self.self_wxid and mapped_sender == self.self_wxid:
                return "self", "我"
            if (
                not mapped_sender
                and not (real_sender_id is not None and real_sender_id != 0)
                and status in {2, 3}
            ):
                return "self", "我"
            return "unresolved", "未核实成员"
        if prefix and (prefix in contacts or prefix in strangers_map or prefix in cards_map):
            return prefix, self._group_member_display(prefix, contacts, strangers_map, cards_map)
        if not prefix and status in {2, 3}:
            return "self", "我"
        return "unresolved", "未核实成员"

    @staticmethod
    def _sort_tuple(rec: RawMessageRecord) -> tuple[int, int, str, int]:
        return (rec.create_time, rec.sort_seq, rec.shard, rec.rowid)

    @staticmethod
    def _msg_id_for(
        username: str,
        shard: str,
        rowid: int,
        local_id: int,
        server_id: int,
        create_time: int,
        sort_seq: int,
    ) -> str:
        if server_id > 0:
            return encode_msg_id(username, "s", (server_id,))
        if local_id > 0:
            return encode_msg_id(username, "l", (shard, local_id, create_time))
        return encode_msg_id(username, "f", (shard, rowid, create_time, sort_seq))

    def _read_shard_records(
        self,
        entry: ConversationEntry,
        shard: str,
        contacts: dict[str, tuple[str, str]],
        *,
        after_ts: int | None = None,
        before_ts: int | None = None,
        limit: int | None = None,
        desc: bool = False,
        extra_where: str | None = None,
        extra_params: tuple[Any, ...] = (),
    ) -> list[RawMessageRecord]:
        table = msg_table_name(entry.username)
        cols = self._table_columns(shard, table)
        has_packed = "packed_info_data" in cols
        has_sender_col = "real_sender_id" in cols
        _, id_to_name, _ = self._shard_tables_and_names(shard)
        has_name2id = bool(id_to_name)
        clauses: list[str] = []
        params: list[Any] = []
        # Never force ORDER BY sort_seq when extra_where is set so server_id/local_id/rowid
        # point lookups keep using their dedicated indexes.
        use_ms_sortseq = (extra_where is None) and self._table_has_ms_sortseq_index(shard, table)
        if after_ts is not None:
            if use_ms_sortseq:
                clauses.append(f"[{table}].sort_seq >= ?")
                params.append(max(0, int(after_ts) * 1000 - _SORTSEQ_SLACK_MS))
            clauses.append("create_time >= ?")
            params.append(after_ts)
        if before_ts is not None:
            if use_ms_sortseq:
                clauses.append(f"[{table}].sort_seq <= ?")
                params.append(int(before_ts) * 1000 + _SORTSEQ_SLACK_MS + 999)
            clauses.append("create_time <= ?")
            params.append(before_ts)
        if extra_where:
            clauses.append(f"({extra_where})")
            params.extend(extra_params)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        order = "DESC" if desc else "ASC"
        order_sql = (
            f"ORDER BY [{table}].sort_seq {order}, [{table}].rowid {order}"
            if use_ms_sortseq
            else f"ORDER BY create_time {order}, COALESCE(sort_seq, 0) {order}, rowid {order}"
        )
        sql_limit = (
            (int(limit) + _SORTSEQ_LIMIT_PAD if use_ms_sortseq else int(limit))
            if limit is not None
            else None
        )
        limit_sql = "LIMIT ?" if sql_limit is not None else ""
        if sql_limit is not None:
            params.append(sql_limit)
        sort_seq_expr = (
            f"[{table}].sort_seq" if use_ms_sortseq else "COALESCE(sort_seq, 0) AS sort_seq"
        )
        packed_expr = "packed_info_data" if has_packed else "NULL AS packed_info_data"
        sender_expr = "real_sender_id" if has_sender_col else "NULL AS real_sender_id"
        sql = (
            f"SELECT rowid AS source_rowid, local_id, server_id, local_type, "
            f"{sort_seq_expr}, create_time, status, "
            f"message_content, WCDB_CT_message_content, {packed_expr}, {sender_expr} "
            f"FROM [{table}] {where} {order_sql} {limit_sql}"
        )
        with self.open_shard(shard) as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        strangers = self._strangers_map()
        room_cards = self._room_cards_map().get(entry.username, {}) if entry.kind == "group" else {}
        out: list[RawMessageRecord] = []
        for row in rows:
            raw_sender = int(row["real_sender_id"]) if row["real_sender_id"] is not None else None
            mapped = (
                id_to_name.get(raw_sender) if (has_name2id and raw_sender is not None) else None
            )
            local_type = int(row["local_type"] or 0)
            status = int(row["status"] or 0)
            raw_content = row["message_content"]
            content_type = row["WCDB_CT_message_content"]
            packed = row["packed_info_data"]
            packed_bytes = bytes(packed) if isinstance(packed, (bytes, memoryview)) else None
            sender_id, sender_name = self._attribute_sender(
                entry,
                local_type=local_type,
                status=status,
                raw_content=raw_content,
                content_type=content_type,
                real_sender_id=raw_sender,
                mapped_sender=mapped,
                has_name2id=has_name2id,
                contacts=contacts,
                strangers=strangers,
                room_cards=room_cards,
            )
            server_id = int(row["server_id"] or 0)
            local_id = int(row["local_id"] or 0)
            create_time = int(row["create_time"] or 0)
            sort_seq = int(row["sort_seq"] or 0)
            rowid = int(row["source_rowid"])
            out.append(
                RawMessageRecord(
                    shard=shard,
                    chat_username=entry.username,
                    chat_id=entry.chat_id,
                    chat_name=entry.name,
                    is_group=entry.kind == "group",
                    rowid=rowid,
                    local_id=local_id,
                    server_id=server_id,
                    local_type=local_type,
                    sort_seq=sort_seq,
                    create_time=create_time,
                    status=status,
                    raw_content=raw_content,
                    content_type=content_type,
                    packed_info_data=packed_bytes,
                    real_sender_id=raw_sender,
                    mapped_sender=mapped,
                    msg_id=self._msg_id_for(
                        entry.username, shard, rowid, local_id, server_id, create_time, sort_seq
                    ),
                    sender_id=sender_id,
                    sender_name=sender_name,
                )
            )
        if use_ms_sortseq:
            out.sort(key=self._sort_tuple, reverse=desc)
            if limit is not None:
                out = out[: int(limit)]
        return out

    def _merge_and_dedupe(self, records: list[RawMessageRecord]) -> list[RawMessageRecord]:
        records.sort(key=self._sort_tuple)
        out: list[RawMessageRecord] = []
        seen_text: dict[int, RawMessageRecord] = {}
        for rec in records:
            if rec.server_id > 0 and base_message_type(rec.local_type) == 1:
                prev = seen_text.get(rec.server_id)
                if prev is not None:
                    same = (
                        prev.create_time == rec.create_time
                        and prev.sort_seq == rec.sort_seq
                        and prev.status == rec.status
                        and prev.sender_id == rec.sender_id
                        and decode_message_content(prev.raw_content, prev.content_type)
                        == decode_message_content(rec.raw_content, rec.content_type)
                    )
                    if same:
                        continue
                seen_text[rec.server_id] = rec
            out.append(rec)
        return out

    def _project_record(self, rec: RawMessageRecord, *, raw_urls: bool) -> dict[str, Any]:
        parsed = parse_v2_message(
            chat_username=rec.chat_username,
            is_group=rec.is_group,
            sender_id=rec.sender_id,
            local_type=rec.local_type,
            raw_content=rec.raw_content,
            content_type=rec.content_type,
            raw_urls=raw_urls,
            max_forwarded_items=_MAX_FULL_FORWARDED_ITEMS,
        )
        row: dict[str, Any] = {
            "time": format_timestamp(rec.create_time, self.timezone),
            "msg_id": rec.msg_id,
            "chat_id": rec.chat_id,
            "chat": rec.chat_name,
            "sender_id": rec.sender_id,
            "sender": rec.sender_name,
            "kind": parsed.kind,
            "text": parsed.text,
        }
        if parsed.reply_to is not None:
            row["reply_to"] = parsed.reply_to
        if parsed.link is not None:
            row["link"] = parsed.link
        if parsed.forwarded_items:
            row["forwarded_items"] = parsed.forwarded_items
        if parsed.forwarded_meta is not None:
            row["forwarded_meta"] = parsed.forwarded_meta
        if parsed.resources:
            row["resources"] = [spec.as_public_dict() for spec in parsed.resources]
        return row

    def _filter_speaker(
        self, records: list[RawMessageRecord], speaker: str
    ) -> list[RawMessageRecord]:
        needle = speaker.strip()
        if not needle:
            return records
        folded = needle.casefold()
        if folded in {"self", "me", "我"}:
            return [r for r in records if r.sender_id == "self"]
        exact_ids = {r.sender_id for r in records if r.sender_id == needle}
        if exact_ids:
            return [r for r in records if r.sender_id == needle]
        matching_ids = {r.sender_id for r in records if r.sender_name.casefold() == folded}
        if len(matching_ids) > 1:
            raise V2Error(
                "speaker_ambiguous",
                f"multiple participants match speaker '{needle}'; use sender_id",
                details={"candidates": sorted(matching_ids)},
            )
        if not matching_ids:
            return []
        target = next(iter(matching_ids))
        return [r for r in records if r.sender_id == target]

    def read_records_range(
        self,
        entry: ConversationEntry,
        *,
        after_ts: int | None = None,
        before_ts: int | None = None,
        limit: int | None = None,
        desc: bool = False,
    ) -> list[RawMessageRecord]:
        contacts = self._contacts_map()
        recs: list[RawMessageRecord] = []
        for shard in entry.shards:
            recs.extend(
                self._read_shard_records(
                    entry,
                    shard,
                    contacts,
                    after_ts=after_ts,
                    before_ts=before_ts,
                    limit=limit,
                    desc=desc,
                )
            )
        return self._merge_and_dedupe(recs)

    def project_record(self, rec: RawMessageRecord, *, raw_urls: bool) -> dict[str, Any]:
        return self._project_record(rec, raw_urls=raw_urls)

    def read(
        self,
        chat: str,
        profile: CallerProfile,
        *,
        limit: int = 100,
        hours: float | None = None,
        around: str | None = None,
        after: str | None = None,
        before: str | None = None,
        context: int = 20,
        speaker: str | None = None,
        raw_urls: bool = False,
        time_hints: bool = False,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        allow_raw = profile.require_raw_urls(raw_urls)
        bounded_limit = profile.clamp_limit(limit)
        if context < 0:
            raise V2Error("invalid_argument", "context must be >= 0")
        entry, warnings = self._resolve_chat(chat, profile)
        contacts = self._contacts_map()

        after_ts = parse_timestamp(after, self.timezone) if after else None
        before_ts = parse_timestamp(before, self.timezone) if before else None
        if hours is not None:
            if hours <= 0:
                raise V2Error("invalid_argument", "hours must be > 0")
            cutoff = int(time.time() - hours * 3600)
            after_ts = cutoff if after_ts is None else max(after_ts, cutoff)

        if around:
            if around.startswith("sgmsg_"):
                anchor_rec, _ = self.locate_message_raw(around, profile)
                if anchor_rec.chat_username != entry.username:
                    raise V2Error(
                        "message_not_found", f"anchor message not found in chat: {around}"
                    )
                anchor_ts = anchor_rec.create_time
            else:
                anchor_ts = parse_timestamp(around, self.timezone)
            win = max(64, (context + 8) * (10 if speaker else 3))
            seen_pos: set[tuple[str, int]] = set()
            all_recs: list[RawMessageRecord] = []
            for shard in entry.shards:
                for rec in self._read_shard_records(
                    entry, shard, contacts, before_ts=anchor_ts, limit=win, desc=True
                ):
                    key = (rec.shard, rec.rowid)
                    if key not in seen_pos:
                        seen_pos.add(key)
                        all_recs.append(rec)
                for rec in self._read_shard_records(
                    entry, shard, contacts, after_ts=anchor_ts, limit=win, desc=False
                ):
                    key = (rec.shard, rec.rowid)
                    if key not in seen_pos:
                        seen_pos.add(key)
                        all_recs.append(rec)
            merged = self._merge_and_dedupe(all_recs)
            if not merged:
                return [], warnings
            if around.startswith("sgmsg_"):
                anchor_idx: int | None = None
                for idx, rec in enumerate(merged):
                    if rec.msg_id == around:
                        anchor_idx = idx
                        break
                if anchor_idx is None:
                    raise V2Error(
                        "message_not_found", f"anchor message not found in chat: {around}"
                    )
            else:
                anchor_idx = min(
                    range(len(merged)), key=lambda i: abs(merged[i].create_time - anchor_ts)
                )
            start = max(0, anchor_idx - context)
            end = min(len(merged), anchor_idx + context + 1)
            selected = merged[start:end]
            if speaker:
                selected = self._filter_speaker(selected, speaker)
            rows = [self._project_record(r, raw_urls=allow_raw) for r in selected]
            if time_hints and not speaker:
                # Check both neighbors before clipping the window. A tie just outside
                # the requested context would make a visible edge ambiguous.
                for i, row in enumerate(rows, start):
                    if (
                        i != anchor_idx
                        and 0 < i < len(merged) - 1
                        and merged[i - 1].create_time
                        != merged[i].create_time
                        != merged[i + 1].create_time
                    ):
                        row["_time_anchor"] = True
            return rows, warnings

        if speaker:
            scan_limit = max(2500, bounded_limit * 25)
            desc = after_ts is None
            all_recs = []
            for shard in entry.shards:
                all_recs.extend(
                    self._read_shard_records(
                        entry,
                        shard,
                        contacts,
                        after_ts=after_ts,
                        before_ts=before_ts,
                        limit=scan_limit,
                        desc=desc,
                    )
                )
            merged = self._filter_speaker(self._merge_and_dedupe(all_recs), speaker)
            selected = merged[-bounded_limit:] if after_ts is None else merged[:bounded_limit]
            return [self._project_record(r, raw_urls=allow_raw) for r in selected], warnings

        per_shard_limit = bounded_limit * 2
        if after_ts is not None:
            desc = False
        else:
            desc = True
        all_recs = []
        for shard in entry.shards:
            all_recs.extend(
                self._read_shard_records(
                    entry,
                    shard,
                    contacts,
                    after_ts=after_ts,
                    before_ts=before_ts,
                    limit=per_shard_limit,
                    desc=desc,
                )
            )
        merged = self._merge_and_dedupe(all_recs)
        selected = merged[:bounded_limit] if after_ts is not None else merged[-bounded_limit:]
        return [self._project_record(r, raw_urls=allow_raw) for r in selected], warnings

    def locate_message_raw(
        self, msg_id: str, profile: CallerProfile
    ) -> tuple[RawMessageRecord, list[dict[str, Any]]]:
        username, kind, parts = decode_msg_id(msg_id)
        cid = chat_id_for(username)
        if not profile.permits_chat(username, cid):
            raise V2Error("access_denied", "caller profile cannot access this conversation")
        entry, warnings = self._resolve_chat(username, profile)
        contacts = self._contacts_map()
        candidates = (
            [parts[0]] if kind in {"l", "f"} and parts[0] in entry.shards else list(entry.shards)
        )
        if kind == "s":
            extra_where = "server_id = ?"
            extra_params: tuple[Any, ...] = (parts[0],)
        elif kind == "l":
            extra_where = "local_id = ? AND create_time = ?"
            extra_params = (parts[1], parts[2])
        else:
            extra_where = "rowid = ? AND create_time = ?"
            extra_params = (parts[1], parts[2])
        for shard in candidates:
            for rec in self._read_shard_records(
                entry,
                shard,
                contacts,
                limit=8,
                extra_where=extra_where,
                extra_params=extra_params,
            ):
                if rec.msg_id == msg_id:
                    return rec, warnings
        raise V2Error("message_not_found", f"message not found: {msg_id}")

    def auxiliary_shards(self) -> list[str]:
        verified, _ = self.verify_shards()
        return [
            rel
            for rel in verified
            if rel in {"message/message_resource.db", "hardlink/hardlink.db"}
            or _MEDIA_SHARD_RE.fullmatch(rel)
        ]
