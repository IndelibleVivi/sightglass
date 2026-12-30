"""Resident Sightglass v2 Steward: APFS snapshot scheduler and keyless query.sock broker."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import json
import os
import signal
import socket
import stat
import struct
import sys
import threading
import time
from pathlib import Path
from typing import Any

from sightglass.runtime.secrets import KeychainSecretStore
from sightglass.runtime.source_access import (
    ReceiverContext,
    SourceAccessError,
    SourceAccessLease,
    account_identity_from_source_root,
    derive_receiver_proof,
    shared_config_identities_from_source_root,
)
from sightglass.source.macos_wechat.keys import read_keychain_secret

from .config import CallerProfile, KeyStore, V2Home, load_v2_config
from .engine import V2Engine
from .errors import V2Error
from .ids import parse_timestamp
from .resources import V2ResourceManager
from .search import V2SearchIndex
from .snapshot import SnapshotPublisher

_MAX_REQUEST_BYTES = 64 * 1024
_DEFAULT_INTERVAL = 300
_MIN_INTERVAL = 30


def _peer_uid(conn: socket.socket) -> int | None:
    if sys.platform == "darwin":
        try:
            libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
            fn = libc.getpeereid
            fn.argtypes = [
                ctypes.c_int,
                ctypes.POINTER(ctypes.c_uint32),
                ctypes.POINTER(ctypes.c_uint32),
            ]
            fn.restype = ctypes.c_int
            uid = ctypes.c_uint32()
            gid = ctypes.c_uint32()
            if fn(conn.fileno(), ctypes.byref(uid), ctypes.byref(gid)) != 0:
                return None
            return int(uid.value)
        except Exception:
            return None
    if hasattr(socket, "SO_PEERCRED"):
        try:
            raw = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
            _pid, uid, _gid = struct.unpack("3i", raw)
            return int(uid)
        except OSError:
            return None
    return None


def _send_frame(conn: socket.socket, payload: dict[str, Any]) -> None:
    data = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    conn.sendall(data)


def _recv_line(conn: socket.socket, max_bytes: int = _MAX_REQUEST_BYTES) -> bytes:
    buf = bytearray()
    while len(buf) <= max_bytes:
        chunk = conn.recv(min(4096, max_bytes + 1 - len(buf)))
        if not chunk:
            break
        nl = chunk.find(b"\n")
        if nl >= 0:
            buf.extend(chunk[:nl])
            return bytes(buf)
        buf.extend(chunk)
    if len(buf) > max_bytes:
        raise V2Error("invalid_argument", "request exceeds maximum size")
    return bytes(buf)


def dispatch_request(
    engine: V2Engine,
    resources: V2ResourceManager,
    config: dict[str, Any],
    request: dict[str, Any],
    *,
    broker_online: bool,
    search_index: V2SearchIndex | None = None,
    last_refresh_error: str | None = None,
    last_embed_error: str | None = None,
    last_index_error: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Execute one structured read-only v2 request against either execution backend."""
    op = str(request.get("op") or "")
    raw_args = request.get("args")
    args: dict[str, Any] = raw_args if isinstance(raw_args, dict) else {}
    profile_name = request.get("profile") if isinstance(request.get("profile"), str) else None
    profile = CallerProfile.from_config(config, profile_name)
    if op == "status":
        row, warnings = engine.status(
            diagnostic=bool(args.get("diagnostic", False)),
            broker_online=broker_online,
            last_refresh_error=last_refresh_error,
            last_embed_error=last_embed_error,
            last_index_error=last_index_error,
        )
        return [row], warnings
    if op == "sessions":
        hours = float(args["hours"]) if args.get("hours") is not None else None
        return engine.sessions(
            profile,
            limit=int(args.get("limit", 20)),
            kind=str(args.get("kind", "all")),
            unread_only=bool(args.get("unread", False)),
            hours=hours,
        )
    if op == "contacts":
        return engine.contacts(
            profile,
            query=str(args["query"]) if args.get("query") is not None else None,
        )
    if op == "groups":
        return engine.groups(
            profile,
            query=str(args["query"]) if args.get("query") is not None else None,
        )
    if op == "read":
        hours = float(args["hours"]) if args.get("hours") is not None else None
        rows, warnings = engine.read(
            str(args.get("chat") or ""),
            profile,
            limit=int(args.get("limit", 100)),
            hours=hours,
            around=str(args["around"]) if args.get("around") is not None else None,
            after=str(args["after"]) if args.get("after") is not None else None,
            before=str(args["before"]) if args.get("before") is not None else None,
            context=int(args.get("context", 20)),
            speaker=str(args["speaker"]) if args.get("speaker") is not None else None,
            raw_urls=bool(args.get("raw_urls", False)),
            time_hints=bool(args.get("time_hints", False)),
        )
        extra_warns = resources.hydrate_voice_rows(
            rows,
            profile,
            transcribe=bool(args.get("transcribe", False)),
        )
        if extra_warns:
            warnings = [*warnings, *extra_warns]
        return rows, warnings
    if op == "resource":
        row, warnings = resources.resource(
            str(args.get("msg_id") or ""),
            profile,
            index=int(args.get("index", 0)),
            view=str(args.get("view", "meta")),
            stage_dir=str(args["stage_dir"]) if args.get("stage_dir") is not None else None,
            inline=bool(args.get("inline", False)),
        )
        return [row], warnings
    if op == "search":
        idx = (
            search_index if search_index is not None else V2SearchIndex(engine.home, config=config)
        )
        chats_raw = args.get("chats")
        chats = [str(c) for c in chats_raw] if isinstance(chats_raw, list) else None
        days = int(args["days"]) if args.get("days") is not None else 30
        return idx.search(
            engine,
            str(args.get("query") or ""),
            profile,
            scope=str(args.get("scope", "all")),
            chats=chats,
            days=days,
            after=str(args["after"]) if args.get("after") is not None else None,
            before=str(args["before"]) if args.get("before") is not None else None,
            mode=str(args.get("mode", "auto")),
            rerank=bool(args.get("rerank", False)),
            window=int(args.get("window", 3)),
            limit=int(args.get("limit", 30)),
            raw_urls=bool(args.get("raw_urls", False)),
            time_hints=bool(args.get("time_hints", False)),
            voice_text_lookup=resources.cached_voice_text,
        )
    if op == "index":
        idx = (
            search_index if search_index is not None else V2SearchIndex(engine.home, config=config)
        )
        chats_raw = args.get("chats")
        chats_set = {str(c) for c in chats_raw if c} if isinstance(chats_raw, list) else None
        days = int(args["days"]) if args.get("days") is not None else 90
        after_ts: int | None = None
        if args.get("after"):
            after_ts = parse_timestamp(str(args["after"]), engine.timezone)
        elif days > 0:
            after_ts = int(time.time() - days * 86400)
        receipt = idx.sync_windows(
            engine,
            after_ts=after_ts,
            chats=chats_set,
            embed=bool(args.get("embed", False)),
            embed_limit=int(args["embed_limit"]) if args.get("embed_limit") is not None else None,
            rebuild=bool(args.get("rebuild", False)),
            voice_text_lookup=resources.cached_voice_text,
        )
        warnings = list(receipt.pop("warnings", []))
        return [receipt], warnings
    if op == "prune":
        if profile.name != "owner":
            raise V2Error("access_denied", "prune requires owner profile", exit_code=2)
        max_mb = float(args.get("max_mb", 512.0))
        max_days = float(args.get("days", 30.0))
        if max_mb < 0 or max_days < 0:
            raise V2Error("invalid_argument", "prune thresholds must be >= 0", exit_code=2)
        max_bytes = int(max_mb * 1024 * 1024)
        return [
            resources.prune_cas(
                max_bytes=max_bytes,
                max_age_days=max_days if max_days > 0 else None,
                dry_run=bool(args.get("dry_run", False)),
            )
        ], []
    raise V2Error("invalid_argument", f"unsupported op: {op}")


def _open_optional_source_access(
    config: dict[str, Any], source_root: Path
) -> SourceAccessLease | None:
    sa = config.get("source_access")
    if not isinstance(sa, dict) or not sa.get("helper_path"):
        return None
    helper_path = Path(str(sa["helper_path"]))
    account_id = str(sa.get("account_id") or source_root.parent.name)
    instance_id = str(sa.get("source_instance_id") or "sightglass-v2")
    try:
        proof = sa.get("receiver_proof")
        if not isinstance(proof, str) or not proof:
            keychain_acct = sa.get("relay_secret_keychain_account")
            if not isinstance(keychain_acct, str) or not keychain_acct:
                raise V2Error(
                    "config_invalid",
                    "source_access requires receiver_proof or relay_secret_keychain_account",
                )
            try:
                secret = KeychainSecretStore().get(keychain_acct)
            except Exception:
                secret = read_keychain_secret(keychain_acct)
            ctx = ReceiverContext(
                source_instance_id=instance_id,
                account_id=account_id,
                account_path=str(source_root.parent.resolve()),
            )
            proof = derive_receiver_proof(secret, ctx)
        account = account_identity_from_source_root(source_root)
        shared = (
            shared_config_identities_from_source_root(source_root)
            if bool(sa.get("include_shared_config", False))
            else None
        )
        return SourceAccessLease(
            helper_path,
            account,
            expected_shared_config=shared,
            receiver_proof=proof,
        )
    except (SourceAccessError, V2Error, RuntimeError):
        # Allow direct read-only access if the current GUI session already holds TCC permission.
        if os.access(source_root, os.R_OK):
            return None
        raise


class StewardService:
    """Owns source access, APFS snapshots, keys in memory, and owner-only query.sock."""

    def __init__(
        self,
        home: V2Home,
        *,
        source_root: Path | None = None,
        keys_file: Path | None = None,
        interval_seconds: int = _DEFAULT_INTERVAL,
        wechat_plist: Path | None = None,
        verify_clone_id: bool | None = None,
        voice_helper_path: Path | None = None,
        voice_locale: str = "en-US",
        config_override: dict[str, Any] | None = None,
        keys_override: KeyStore | None = None,
    ) -> None:
        self.home = home
        self.config = dict(config_override) if config_override is not None else load_v2_config(home)
        cfg_source = self.config.get("source_root")
        resolved_source = (
            source_root
            if source_root is not None
            else (Path(str(cfg_source)) if cfg_source else None)
        )
        self.source_root = (
            resolved_source.expanduser().resolve() if resolved_source is not None else None
        )
        self.keys_file = (
            keys_file.expanduser().resolve() if keys_file is not None else home.keys_path
        )
        self.keys = (
            keys_override
            if keys_override is not None
            else KeyStore.load(self.keys_file, home=home, config=self.config)
        )
        self.interval_seconds = max(_MIN_INTERVAL, int(interval_seconds))
        self.wechat_plist = wechat_plist
        self.voice_locale = str(self.config.get("voice_locale") or voice_locale)
        cfg_helper = self.config.get("voice_helper_path")
        self.voice_helper_path = (
            voice_helper_path
            if voice_helper_path is not None
            else (Path(str(cfg_helper)) if cfg_helper else None)
        )
        self.engine = V2Engine(
            home,
            self.keys,
            timezone=str(self.config.get("timezone") or "Asia/Shanghai"),
            self_wxid=self.config.get("self_wxid")
            if isinstance(self.config.get("self_wxid"), str)
            else None,
            stale_after_seconds=max(self.interval_seconds * 3, 900),
            cache_connections=True,
            wechat_plist=wechat_plist,
            source_root=self.source_root,
        )
        self.resources = V2ResourceManager(
            home,
            self.engine,
            voice_helper_path=self.voice_helper_path,
            voice_locale=self.voice_locale,
        )
        self.search_index = V2SearchIndex(home, config=self.config)
        self.last_refresh_error: str | None = None
        self.last_embed_error: str | None = None
        self.last_index_error: str | None = None
        self._last_refresh_check_mono: float = 0.0
        self._config_override = config_override is not None
        self._config_mtime_ns: int | None = None
        if not self._config_override:
            try:
                self._config_mtime_ns = self.home.config_path.stat().st_mtime_ns
            except OSError:
                self._config_mtime_ns = None
        self.publisher = (
            SnapshotPublisher(
                home,
                self.source_root,
                wechat_plist=wechat_plist,
                swap_context=self.engine.swap_guard,
                verify_clone_id=verify_clone_id,
            )
            if self.source_root is not None
            else None
        )
        self._refresh_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._steward_lock_fd: int | None = None
        self._server_sock: socket.socket | None = None
        self._bound_socket: tuple[Path, os.stat_result] | None = None
        self._source_lease: SourceAccessLease | None = None
        self._threads: list[threading.Thread] = []

    def refresh_snapshot(self) -> dict[str, Any] | None:
        if self.publisher is None:
            return None
        with self._refresh_lock:
            result = self.publisher.refresh()
            self.last_refresh_error = None
            self._last_refresh_check_mono = time.monotonic()
            return result

    def _auto_refresh_seconds(self) -> float:
        raw = self.config.get("auto_refresh_seconds", 15.0)
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 15.0
        return max(0.0, value)

    def _maybe_opportunistic_refresh(self) -> None:
        if (
            self.publisher is None
            or self._stop_event.is_set()
            or not self.home.manifest_path.is_file()
        ):
            return
        cooldown = self._auto_refresh_seconds()
        if cooldown <= 0.0 or (time.monotonic() - self._last_refresh_check_mono) < cooldown:
            return
        if not self._refresh_lock.acquire(blocking=False):
            return
        try:
            if self._source_lease is None and self.source_root is not None:
                self._source_lease = _open_optional_source_access(self.config, self.source_root)
            self.publisher.refresh()
            self.last_refresh_error = None
        except V2Error as exc:
            self.last_refresh_error = exc.code
        except Exception as exc:
            self.last_refresh_error = type(exc).__name__
        finally:
            self._last_refresh_check_mono = time.monotonic()
            self._refresh_lock.release()

    def _acquire_lock(self) -> None:
        self.home.ensure_private_dirs()
        fd = os.open(self.home.steward_lock, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise V2Error("steward_already_running", "another Steward holds steward.lock") from exc
        self._steward_lock_fd = fd

    def _bind_socket(self) -> socket.socket:
        sock_path = self.home.socket_path
        try:
            existing = sock_path.lstat()
        except FileNotFoundError:
            existing = None
        if existing is not None:
            # A socket override can be shared by homes with different Steward locks.
            occupied = V2Error("socket_path_in_use", "query socket path is already in use")
            if not stat.S_ISSOCK(existing.st_mode) or existing.st_uid != os.geteuid():
                raise occupied
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                probe.settimeout(0.25)
                if probe.connect_ex(str(sock_path)) != errno.ECONNREFUSED:
                    raise occupied
            if not os.path.samestat(existing, sock_path.lstat()):
                raise occupied
            sock_path.unlink()
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._server_sock = srv
        srv.bind(str(sock_path))
        self._bound_socket = (sock_path.absolute(), sock_path.lstat())
        os.chmod(sock_path, 0o600)
        srv.listen(32)
        srv.settimeout(0.25)
        return srv

    def _maybe_reload_config(self) -> None:
        if self._config_override:
            return
        try:
            mtime_ns = self.home.config_path.stat().st_mtime_ns
        except OSError:
            return
        if mtime_ns == self._config_mtime_ns:
            return
        try:
            loaded = load_v2_config(self.home)
        except (V2Error, OSError):
            return
        self.config = loaded
        self.search_index.update_config(loaded)
        self._config_mtime_ns = mtime_ns

    def _background_index_once_safe(self) -> None:
        self._maybe_reload_config()
        if self._stop_event.is_set() or not self.home.manifest_path.is_file():
            return
        sem = self.config.get("semantic")
        embed_cfg = sem.get("embed") if isinstance(sem, dict) else None
        raw_days = embed_cfg.get("background_days", 30) if isinstance(embed_cfg, dict) else 30
        bg_days = int(raw_days or 30)
        after_ts = int(time.time() - bg_days * 86400) if bg_days > 0 else None
        try:
            self.search_index.sync_windows(
                self.engine,
                after_ts=after_ts,
                embed=False,
                voice_text_lookup=self.resources.cached_voice_text,
            )
            self.last_index_error = None
        except V2Error as exc:
            self.last_index_error = exc.code
        except Exception as exc:
            self.last_index_error = type(exc).__name__
        if not isinstance(embed_cfg, dict) or not embed_cfg.get("endpoint"):
            return
        bg_batch = int(embed_cfg.get("background_batch", 0) or 0)
        if bg_batch <= 0 or self._stop_event.is_set():
            return
        try:
            self.search_index.embed_missing(
                after_ts=after_ts,
                max_windows=bg_batch,
            )
            self.last_embed_error = None
        except V2Error as exc:
            self.last_embed_error = exc.code
        except Exception as exc:
            self.last_embed_error = type(exc).__name__

    def _background_embed_once_safe(self) -> None:
        self._background_index_once_safe()

    def _dispatch(self, request: dict[str, Any], conn: socket.socket) -> None:
        self._maybe_reload_config()
        if bool(request.get("refresh", False)):
            self.refresh_snapshot()
        elif request.get("op") in {"sessions", "read", "search"}:
            self._maybe_opportunistic_refresh()
        rows, warnings = dispatch_request(
            self.engine,
            self.resources,
            self.config,
            request,
            broker_online=True,
            search_index=self.search_index,
            last_refresh_error=self.last_refresh_error,
            last_embed_error=self.last_embed_error,
            last_index_error=self.last_index_error,
        )
        for warn in warnings:
            _send_frame(conn, {"type": "warning", **warn})
        for row in rows:
            _send_frame(conn, {"type": "row", "data": row})
        _send_frame(conn, {"type": "ok"})

    def _handle_client(self, conn: socket.socket) -> None:
        try:
            conn.settimeout(30.0)
            uid = _peer_uid(conn)
            if uid is not None and uid != os.geteuid():
                return
            raw = _recv_line(conn)
            if not raw:
                return
            try:
                req = json.loads(raw.decode("utf-8"))
            except (UnicodeError, ValueError) as exc:
                raise V2Error("invalid_argument", "malformed JSON request") from exc
            if not isinstance(req, dict):
                raise V2Error("invalid_argument", "request must be a JSON object")
            self._dispatch(req, conn)
        except V2Error as err:
            try:
                _send_frame(
                    conn,
                    {
                        "type": "error",
                        "code": err.code,
                        "message": err.message,
                        "exit_code": err.exit_code,
                        "details": err.details,
                    },
                )
            except OSError:
                pass
        except Exception as exc:
            try:
                _send_frame(
                    conn,
                    {
                        "type": "error",
                        "code": "internal_error",
                        "message": str(exc)[:240] or "steward error",
                        "exit_code": 1,
                        "details": {},
                    },
                )
            except OSError:
                pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _refresh_once_safe(self) -> None:
        try:
            if self._source_lease is None and self.source_root is not None:
                self._source_lease = _open_optional_source_access(self.config, self.source_root)
            self.refresh_snapshot()
        except V2Error as exc:
            self.last_refresh_error = exc.code
        except Exception as exc:
            self.last_refresh_error = type(exc).__name__

    def _refresh_loop(self, *, run_immediately: bool = False) -> None:
        if run_immediately and not self._stop_event.is_set():
            self._refresh_once_safe()
            self._background_index_once_safe()
        while not self._stop_event.wait(self.interval_seconds):
            self._refresh_once_safe()
            self._background_index_once_safe()

    def start(
        self,
        *,
        install_signals: bool = False,
        defer_initial_refresh: bool = False,
    ) -> None:
        self._acquire_lock()
        try:
            if self.source_root is not None and not defer_initial_refresh:
                try:
                    self._source_lease = _open_optional_source_access(self.config, self.source_root)
                    self.refresh_snapshot()
                except (V2Error, OSError) as exc:
                    if not self.home.manifest_path.is_file():
                        raise
                    self.last_refresh_error = (
                        exc.code if isinstance(exc, V2Error) else type(exc).__name__
                    )
            self._bind_socket()
            if install_signals and threading.current_thread() is threading.main_thread():
                for sig in (signal.SIGTERM, signal.SIGINT):
                    signal.signal(sig, lambda _s, _f: self.stop())
            accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
            accept_thread.start()
            self._threads.append(accept_thread)
            if self.publisher is not None:
                refresh_thread = threading.Thread(
                    target=self._refresh_loop,
                    kwargs={"run_immediately": defer_initial_refresh},
                    daemon=True,
                )
                refresh_thread.start()
                self._threads.append(refresh_thread)
        except BaseException:
            self.stop()
            raise

    def _accept_loop(self) -> None:
        srv = self._server_sock
        if srv is None:
            return
        while not self._stop_event.is_set():
            try:
                conn, _ = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue
            worker = threading.Thread(target=self._handle_client, args=(conn,), daemon=True)
            worker.start()

    def serve_forever(self) -> None:
        self.start(
            install_signals=True,
            defer_initial_refresh=self.home.manifest_path.is_file(),
        )
        try:
            while not self._stop_event.wait(0.5):
                pass
        finally:
            self.stop()

    def stop(self) -> None:
        self._stop_event.set()
        srv, self._server_sock = self._server_sock, None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass
        bound, self._bound_socket = self._bound_socket, None
        if bound is not None:
            sock_path, original = bound
            try:
                current = sock_path.lstat()
                if stat.S_ISSOCK(current.st_mode) and os.path.samestat(original, current):
                    sock_path.unlink()
            except OSError:
                pass
        for t in self._threads:
            t.join(timeout=2.0)
        self._threads.clear()
        self.engine.close()
        lease, self._source_lease = self._source_lease, None
        if lease is not None:
            lease.close()
        fd, self._steward_lock_fd = self._steward_lock_fd, None
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
