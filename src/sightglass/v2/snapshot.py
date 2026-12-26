"""APFS copy-on-write encrypted snapshot publisher for Sightglass v2."""

from __future__ import annotations

import ctypes
import fcntl
import hashlib
import json
import os
import plistlib
import secrets
import shutil
import stat
import struct
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import SNAPSHOT_MANIFEST_NAME, SNAPSHOT_SCHEMA
from .config import V2Home, atomic_write_private, is_allowed_db_relative
from .errors import V2Error

_PLAINTEXT_SQLITE_MAGIC = b"SQLite format 3\x00"
_ATTR_BIT_MAP_COUNT = 5
_ATTR_CMNEXT_CLONEID = 0x00000100
_FSOPT_ATTR_CMN_EXTENDED = 0x00000020
_FSOPT_NOFOLLOW = 0x00000001
_RENAME_SWAP = 0x00000002
_DEFAULT_WECHAT_PLIST = Path("/Applications/WeChat.app/Contents/Info.plist")
_MAX_CLONE_RETRIES = 3


class _AttrList(ctypes.Structure):
    _fields_ = [
        ("bitmapcount", ctypes.c_ushort),
        ("reserved", ctypes.c_ushort),
        ("commonattr", ctypes.c_uint32),
        ("volattr", ctypes.c_uint32),
        ("dirattr", ctypes.c_uint32),
        ("fileattr", ctypes.c_uint32),
        ("forkattr", ctypes.c_uint32),
    ]


def _darwin_libc() -> ctypes.CDLL:
    return ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)


def get_apfs_clone_id(path: Path) -> int:
    """Return Darwin ATTR_CMNEXT_CLONEID using the packed 12-byte (<IQ) layout."""
    if sys.platform != "darwin":
        raise V2Error("snapshot_clone_failed", "APFS clone verification requires macOS")
    libc = _darwin_libc()
    fn = libc.getattrlist
    fn.argtypes = [
        ctypes.c_char_p,
        ctypes.POINTER(_AttrList),
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_uint32,
    ]
    fn.restype = ctypes.c_int
    attrs = _AttrList(_ATTR_BIT_MAP_COUNT, 0, 0, 0, 0, 0, _ATTR_CMNEXT_CLONEID)
    buf = (ctypes.c_ubyte * 12)()
    rc = fn(
        os.fsencode(str(path)),
        ctypes.byref(attrs),
        buf,
        len(buf),
        _FSOPT_ATTR_CMN_EXTENDED | _FSOPT_NOFOLLOW,
    )
    if rc != 0:
        err = ctypes.get_errno()
        raise V2Error(
            "snapshot_clone_failed",
            f"getattrlist failed for {path.name}: {os.strerror(err)}",
        )
    length, clone_id = struct.unpack("<IQ", bytes(buf))
    if length != 12 or clone_id == 0:
        raise V2Error(
            "snapshot_clone_failed",
            f"invalid APFS clone ID returned for {path.name}",
        )
    return int(clone_id)


def rename_swap_dirs(src: Path, dst: Path) -> None:
    """Atomically swap two directories on Darwin via renamex_np(RENAME_SWAP)."""
    if sys.platform != "darwin":
        raise V2Error("snapshot_clone_failed", "RENAME_SWAP requires macOS")
    libc = _darwin_libc()
    fn = libc.renamex_np
    fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
    fn.restype = ctypes.c_int
    rc = fn(os.fsencode(str(src)), os.fsencode(str(dst)), _RENAME_SWAP)
    if rc != 0:
        err = ctypes.get_errno()
        raise V2Error(
            "snapshot_clone_failed",
            f"atomic snapshot swap failed: {os.strerror(err)}",
        )


def read_wechat_bundle_info(plist_path: Path | None = None) -> dict[str, Any]:
    """Read informational WeChat bundle metadata; never gates reading verified shards."""
    target = _DEFAULT_WECHAT_PLIST if plist_path is None else plist_path
    try:
        if not target.is_file() or target.is_symlink():
            return {"present": False}
        with target.open("rb") as handle:
            info = plistlib.load(handle)
    except Exception:
        return {"present": False}
    if not isinstance(info, dict):
        return {"present": False}
    return {
        "present": True,
        "bundle_id": str(info.get("CFBundleIdentifier") or ""),
        "version": str(info.get("CFBundleShortVersionString") or ""),
        "build": str(info.get("CFBundleVersion") or ""),
    }


@dataclass(frozen=True)
class SourceFileEntry:
    relative: str
    path: Path
    inode: int
    mtime_ns: int
    size: int

    def as_manifest_dict(self) -> dict[str, Any]:
        return {
            "inode": self.inode,
            "mtime_ns": self.mtime_ns,
            "size": self.size,
        }


def _stat_regular(path: Path) -> os.stat_result | None:
    try:
        meta = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise V2Error("snapshot_invalid", f"cannot stat source file {path.name}: {exc}") from exc
    if stat.S_ISLNK(meta.st_mode) or not stat.S_ISREG(meta.st_mode):
        return None
    return meta


def _reject_if_plaintext_sqlite(path: Path, relative: str) -> None:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise V2Error("snapshot_invalid", f"cannot inspect source shard {relative}") from exc
    try:
        header = os.read(fd, 16)
    finally:
        os.close(fd)
    if header.startswith(_PLAINTEXT_SQLITE_MAGIC):
        raise V2Error(
            "plaintext_source_rejected",
            f"plaintext SQLite source rejected: {relative}",
            details={"shard": relative},
        )


def scan_source_files(source_root: Path) -> dict[str, SourceFileEntry]:
    """Scan matched SQLCipher shards and companion -wal files (never -shm)."""
    if not source_root.is_dir() or source_root.is_symlink():
        raise V2Error("snapshot_invalid", "source_root must be a real directory")
    found: dict[str, SourceFileEntry] = {}
    for candidate in sorted(source_root.rglob("*.db")):
        rel = candidate.relative_to(source_root).as_posix().lower()
        if not is_allowed_db_relative(rel):
            continue
        meta = _stat_regular(candidate)
        if meta is None or meta.st_nlink != 1:
            continue
        _reject_if_plaintext_sqlite(candidate, rel)
        found[rel] = SourceFileEntry(
            relative=rel,
            path=candidate,
            inode=int(meta.st_ino),
            mtime_ns=int(meta.st_mtime_ns),
            size=int(meta.st_size),
        )
        wal_path = Path(f"{candidate}-wal")
        wal_meta = _stat_regular(wal_path)
        if wal_meta is not None and wal_meta.st_nlink == 1:
            wal_rel = f"{rel}-wal"
            found[wal_rel] = SourceFileEntry(
                relative=wal_rel,
                path=wal_path,
                inode=int(wal_meta.st_ino),
                mtime_ns=int(wal_meta.st_mtime_ns),
                size=int(wal_meta.st_size),
            )
    return found


def load_manifest(home: V2Home) -> dict[str, Any]:
    path = home.manifest_path
    if not path.is_file() or path.is_symlink():
        raise V2Error("snapshot_missing", "snapshot manifest is missing")
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise V2Error("snapshot_invalid", "snapshot manifest is unreadable") from exc
    if not isinstance(parsed, dict) or parsed.get("schema") != SNAPSHOT_SCHEMA:
        raise V2Error("snapshot_invalid", "snapshot manifest schema mismatch")
    if not isinstance(parsed.get("files"), dict):
        raise V2Error("snapshot_invalid", "snapshot manifest files section invalid")
    return parsed


def _now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _clonefile_in_process(src: Path, dst: Path) -> None:
    """Pure APFS CoW syscall fallback when a parent bookmark does not cross execve."""
    libc = _darwin_libc()
    fn = libc.clonefile
    fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
    fn.restype = ctypes.c_int
    rc = fn(os.fsencode(str(src)), os.fsencode(str(dst)), ctypes.c_uint32(0))
    if rc != 0:
        err = ctypes.get_errno()
        raise V2Error(
            "snapshot_clone_failed",
            f"clonefile failed for {src.name}: {os.strerror(err)}",
        )


def _clone_pairs(pairs: list[tuple[Path, Path]]) -> None:
    if not pairs:
        return
    if sys.platform != "darwin":
        for src, dst in pairs:
            dst.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            shutil.copy2(src, dst)
        return
    for _, dst in pairs:
        dst.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    script = (
        'ulimit -f 0 && while [ "$#" -ge 2 ]; do /bin/cp -c "$1" "$2" || exit $?; shift 2; done'
    )
    argv = ["/bin/sh", "-c", script, "sightglass-clone"]
    for src, dst in pairs:
        argv.extend((str(src), str(dst)))
    proc = subprocess.run(argv, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()[:240]
        if "Operation not permitted" in detail:
            for src, dst in pairs:
                if dst.exists():
                    dst.unlink()
                _clonefile_in_process(src, dst)
            return
        raise V2Error(
            "snapshot_clone_failed",
            f"APFS cp -c failed (exit {proc.returncode}): {detail or 'clone rejected'}",
        )


def _generation_for(files: dict[str, SourceFileEntry]) -> str:
    digest = hashlib.sha256()
    for rel in sorted(files):
        entry = files[rel]
        digest.update(f"{rel}:{entry.inode}:{entry.mtime_ns}:{entry.size}\n".encode())
    return digest.hexdigest()[:24]


def _manifest_matches(manifest: dict[str, Any], current: dict[str, SourceFileEntry]) -> bool:
    existing = manifest.get("files")
    if not isinstance(existing, dict) or set(existing) != set(current):
        return False
    for rel, entry in current.items():
        if existing.get(rel) != entry.as_manifest_dict():
            return False
    return True


def _latest_file_iso(files: dict[str, SourceFileEntry]) -> str | None:
    if not files:
        return None
    latest_ns = max(item.mtime_ns for item in files.values())
    return datetime.fromtimestamp(latest_ns / 1_000_000_000, UTC).isoformat(timespec="seconds")


class SnapshotPublisher:
    """Publish atomic APFS CoW encrypted snapshots into ~/.sightglass/db_snapshot/."""

    def __init__(
        self,
        home: V2Home,
        source_root: Path,
        *,
        wechat_plist: Path | None = None,
        before_swap_hook: Callable[[], None] | None = None,
        swap_context: Callable[[], AbstractContextManager[None]] | None = None,
        verify_clone_id: bool | None = None,
    ) -> None:
        self.home = home
        self.source_root = source_root.resolve()
        self.wechat_plist = wechat_plist
        self.before_swap_hook = before_swap_hook
        self.swap_context = swap_context
        self.verify_clone_id = (
            (sys.platform == "darwin") if verify_clone_id is None else verify_clone_id
        )

    def refresh(self) -> dict[str, Any]:
        self.home.ensure_private_dirs()
        bundle_info = read_wechat_bundle_info(self.wechat_plist)
        for _attempt in range(_MAX_CLONE_RETRIES):
            current = scan_source_files(self.source_root)
            checked_at = _now_iso()
            existing: dict[str, Any] | None = None
            if self.home.manifest_path.exists():
                try:
                    existing = load_manifest(self.home)
                except V2Error:
                    existing = None
            if existing is not None and _manifest_matches(existing, current):
                updated = {
                    **existing,
                    "checked_at": checked_at,
                    "wechat_bundle": bundle_info,
                }
                self._with_exclusive_lock(
                    lambda: atomic_write_private(
                        self.home.manifest_path,
                        json.dumps(updated, ensure_ascii=False, sort_keys=True).encode("utf-8"),
                        0o600,
                    )
                )
                return {**updated, "cloned": False}

            staging = self.home.root / f".db_snapshot.staging.{os.getpid()}.{secrets.token_hex(6)}"
            staging.mkdir(mode=0o700)
            try:
                pairs = [(entry.path, staging / entry.relative) for entry in current.values()]
                _clone_pairs(pairs)
                for entry in current.values():
                    dst = staging / entry.relative
                    if not dst.is_file() or dst.is_symlink():
                        raise V2Error(
                            "snapshot_clone_failed", f"missing cloned shard: {entry.relative}"
                        )
                    if self.verify_clone_id and entry.size > 0:
                        src_cid = get_apfs_clone_id(entry.path)
                        dst_cid = get_apfs_clone_id(dst)
                        if src_cid != dst_cid:
                            raise V2Error(
                                "snapshot_clone_failed",
                                f"clone ID mismatch for {entry.relative}; refusing byte copy",
                                details={"shard": entry.relative},
                            )
                after = scan_source_files(self.source_root)
                if after != current:
                    shutil.rmtree(staging, ignore_errors=True)
                    time.sleep(0.05)
                    continue
                manifest: dict[str, Any] = {
                    "schema": SNAPSHOT_SCHEMA,
                    "generation_id": _generation_for(current),
                    "published_at": checked_at,
                    "checked_at": checked_at,
                    "latest_file_at": _latest_file_iso(current),
                    "files": {
                        rel: entry.as_manifest_dict() for rel, entry in sorted(current.items())
                    },
                    "wechat_bundle": bundle_info,
                }
                atomic_write_private(
                    staging / SNAPSHOT_MANIFEST_NAME,
                    json.dumps(manifest, ensure_ascii=False, sort_keys=True).encode("utf-8"),
                    0o600,
                )
                self._swap_into_place(staging)
                return {**manifest, "cloned": True}
            except BaseException:
                shutil.rmtree(staging, ignore_errors=True)
                raise
        raise V2Error(
            "snapshot_clone_failed",
            "source databases changed repeatedly during snapshot cloning",
        )

    def _with_exclusive_lock(self, action: Callable[[], None]) -> None:
        fd = os.open(self.home.snapshot_lock, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            action()
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _swap_into_place(self, staging: Path) -> None:
        def _commit() -> None:
            ctx = self.swap_context() if self.swap_context is not None else nullcontext()
            with ctx:
                if self.before_swap_hook is not None:
                    self.before_swap_hook()
                if not self.home.snapshot_dir.exists():
                    os.rename(staging, self.home.snapshot_dir)
                else:
                    rename_swap_dirs(staging, self.home.snapshot_dir)
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)

        self._with_exclusive_lock(_commit)
