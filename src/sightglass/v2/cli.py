"""Plain stateless JSONL CLI (`sightglass`) with Mode A broker and Mode B fallback."""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
from pathlib import Path
from typing import Any, TextIO

from . import V2_VERSION
from .compact import compact_rows, query_args
from .config import KeyStore, V2Home, load_v2_config, passwd_socket_path
from .engine import V2Engine
from .errors import V2Error, emit_jsonl, emit_stderr_error, emit_stderr_warning
from .resources import V2ResourceManager
from .search import V2SearchIndex
from .steward import StewardService, dispatch_request


def _try_broker(
    home: V2Home,
    request: dict[str, Any],
    *,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    rows_out: list[dict[str, Any]] | None = None,
    warnings_out: list[dict[str, Any]] | None = None,
    connect_errors_out: list[str] | None = None,
) -> int | None:
    """Return exit code if Steward query.sock handled the call, or None if offline."""
    candidates: list[Path] = [home.socket_path]
    if not home.explicit and not os.environ.get("SIGHTGLASS_SOCKET"):
        pw_sock = passwd_socket_path()
        if pw_sock is not None and pw_sock != home.socket_path:
            candidates.append(pw_sock)
    op = request.get("op")
    timeout = 600.0 if op == "index" else (300.0 if op in {"resource", "search"} else 60.0)
    client: socket.socket | None = None
    for sock_path in candidates:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(timeout)
            sock.connect(str(sock_path))
            client = sock
            break
        except PermissionError:
            sock.close()
            if connect_errors_out is not None:
                connect_errors_out.append("permission_denied")
        except (FileNotFoundError, ConnectionRefusedError, OSError):
            sock.close()
    if client is None:
        return None
    try:
        payload = (json.dumps(request, ensure_ascii=False, separators=(",", ":")) + "\n").encode(
            "utf-8"
        )
        client.sendall(payload)
        stream = client.makefile("r", encoding="utf-8", newline="\n")
        try:
            for line in stream:
                line = line.strip()
                if not line:
                    continue
                frame = json.loads(line)
                ftype = frame.get("type")
                if ftype == "row":
                    if rows_out is not None:
                        rows_out.append(frame["data"])
                    elif stdout is not None:
                        emit_jsonl(frame["data"], stdout)
                elif ftype == "warning":
                    extra = {
                        k: v for k, v in frame.items() if k not in {"type", "warning", "message"}
                    }
                    if warnings_out is not None:
                        warnings_out.append(
                            {
                                "warning": str(frame.get("warning") or "warning"),
                                "message": str(frame.get("message") or ""),
                                **extra,
                            }
                        )
                    elif stderr is not None:
                        emit_stderr_warning(
                            str(frame.get("warning") or "warning"),
                            str(frame.get("message") or ""),
                            stream=stderr,
                            **extra,
                        )
                elif ftype == "error":
                    err = V2Error(
                        str(frame.get("code") or "error"),
                        str(frame.get("message") or "request failed"),
                        exit_code=int(frame.get("exit_code") or 1),
                        details=frame.get("details")
                        if isinstance(frame.get("details"), dict)
                        else None,
                    )
                    if rows_out is not None:
                        raise err
                    if stderr is not None:
                        emit_stderr_error(err, stderr)
                    return err.exit_code
                elif ftype == "ok":
                    return 0
        finally:
            stream.close()
        err = V2Error("steward_unavailable", "Steward connection closed unexpectedly", exit_code=2)
        if rows_out is not None:
            raise err
        if stderr is not None:
            emit_stderr_error(err, stderr)
        return 2
    except OSError as exc:
        err = V2Error("steward_unavailable", f"Steward IPC error: {exc}", exit_code=2)
        if rows_out is not None:
            raise err from exc
        if stderr is not None:
            emit_stderr_error(err, stderr)
        return 2
    finally:
        client.close()


def _execute_mode_b(
    home: V2Home,
    request: dict[str, Any],
    *,
    socket_blocked: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not os.access(home.manifest_path, os.R_OK) or not os.access(home.keys_path, os.R_OK):
        if socket_blocked:
            raise V2Error(
                "steward_unavailable",
                "Steward query.sock connect was blocked by sandbox permissions "
                "(macOS Seatbelt requires network-outbound for AF_UNIX sockets) "
                "and direct snapshot keys are unavailable",
                exit_code=2,
                details={"reason": "socket_connect_blocked"},
            )
        raise V2Error(
            "steward_unavailable",
            "Steward query.sock is offline and direct snapshot keys are unavailable",
            exit_code=2,
        )
    config = load_v2_config(home)
    keys = KeyStore.load(home.keys_path, home=home, config=config)
    source_root = Path(str(config["source_root"])) if config.get("source_root") else None
    engine = V2Engine(
        home,
        keys,
        timezone=str(config.get("timezone") or "Asia/Shanghai"),
        self_wxid=config.get("self_wxid") if isinstance(config.get("self_wxid"), str) else None,
        cache_connections=False,
        source_root=source_root,
    )
    search_index: V2SearchIndex | None = None
    try:
        cfg_helper = config.get("voice_helper_path")
        mgr = V2ResourceManager(
            home,
            engine,
            voice_helper_path=Path(str(cfg_helper)) if cfg_helper else None,
            voice_locale=str(config.get("voice_locale") or "en-US"),
        )
        op = str(request.get("op") or "")
        if op in {"search", "index"}:
            can_write = (
                os.access(home.index_dir, os.W_OK)
                if home.index_dir.exists()
                else os.access(home.root, os.W_OK)
            )
            if (
                op == "search"
                and not can_write
                and not (home.index_dir / "semantic.sqlite").is_file()
            ):
                search_index = V2SearchIndex(home, config=config, ephemeral=True)
            else:
                search_index = V2SearchIndex(home, config=config)
        return dispatch_request(
            engine,
            mgr,
            config,
            request,
            broker_online=False,
            search_index=search_index,
        )
    finally:
        if search_index is not None:
            search_index.close()
        engine.close()


def execute_request(
    home: V2Home,
    request: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Execute one read-only v2 request via Mode A broker or Mode B fallback."""
    rows: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    connect_errors: list[str] = []
    broker_rc = _try_broker(
        home,
        request,
        rows_out=rows,
        warnings_out=warnings,
        connect_errors_out=connect_errors,
    )
    if broker_rc is not None:
        return rows, warnings
    return _execute_mode_b(home, request, socket_blocked="permission_denied" in connect_errors)


def _emit_rows(
    rows: list[dict[str, Any]],
    warnings: list[dict[str, Any]],
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    for warn in warnings:
        extra = {k: v for k, v in warn.items() if k not in {"warning", "message"}}
        emit_stderr_warning(
            str(warn.get("warning") or "warning"),
            str(warn.get("message") or ""),
            stream=stderr,
            **extra,
        )
    for row in rows:
        emit_jsonl(row, stdout)
    return 0


def _build_parser(*, allow_abbrev: bool = True) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sightglass",
        description="Sightglass v2 stateless local-first WeChat reader CLI",
        allow_abbrev=allow_abbrev,
    )
    parser.add_argument(
        "--home", help="Sightglass home directory (default: $SIGHTGLASS_HOME or ~/.sightglass)"
    )
    parser.add_argument(
        "--profile",
        default=None,
        help="Named caller profile (default: $SIGHTGLASS_PROFILE or owner)",
    )
    parser.add_argument("--version", action="version", version=f"sightglass {V2_VERSION}")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_command(name: str, help_text: str) -> argparse.ArgumentParser:
        # Restricted adapters disable prefix matching so filtered flags keep one spelling.
        return sub.add_parser(name, help=help_text, allow_abbrev=allow_abbrev)

    p_status = add_command("status", "Report snapshot, shard, broker, CAS, and index status")
    p_status.add_argument("--diagnostic", action="store_true")

    p_sessions = add_command("sessions", "List recent direct and group conversations")
    p_sessions.add_argument("--limit", type=int, default=None)
    p_sessions.add_argument("--kind", choices=("all", "direct", "group"), default="all")
    p_sessions.add_argument("--unread", action="store_true", help="Show only unread conversations")
    p_sessions.add_argument(
        "--hours", type=float, default=None, help="Filter to conversations active in last N hours"
    )
    p_sessions.add_argument("--refresh", action="store_true")
    p_sessions.add_argument(
        "--compact", action="store_true", help="Omit raw IDs and default to 8 chats"
    )

    p_contacts = add_command("contacts", "Search contacts without merging homonyms")
    p_contacts.add_argument("--query", default=None)

    p_groups = add_command("groups", "Search group chats")
    p_groups.add_argument("--query", default=None)

    p_read = add_command("read", "Read messages chronologically from one conversation")
    p_read.add_argument("chat")
    p_read.add_argument("--limit", type=int, default=None)
    p_read.add_argument("--hours", type=float, default=None)
    p_read.add_argument("--around", default=None)
    p_read.add_argument("--after", default=None)
    p_read.add_argument("--before", default=None)
    p_read.add_argument("--context", type=int, default=None)
    p_read.add_argument("--speaker", default=None)
    p_read.add_argument(
        "--transcribe",
        action="store_true",
        help="Transcribe uncached voice messages in the returned page",
    )
    p_read.add_argument("--raw-urls", action="store_true")
    p_read.add_argument("--refresh", action="store_true")
    p_read.add_argument(
        "--compact",
        action="store_true",
        help="Group messages in one JSONL row with previews (default 20, context 3)",
    )

    p_res = add_command("resource", "Resolve, decode, transcribe, or stage a message attachment")
    p_res.add_argument("msg_id")
    p_res.add_argument("--index", type=int, default=0)
    p_res.add_argument("--view", choices=("meta", "path", "text", "preview"), default="meta")
    p_res.add_argument("--stage-dir", default=None)
    p_res.add_argument(
        "--inline",
        action="store_true",
        help="With --view preview, return the preview bytes as base64 instead of a local path",
    )

    p_search = add_command("search", "Search dialogue windows across direct and group chats")
    p_search.add_argument("query", nargs="+")
    p_search.add_argument("--scope", choices=("all", "groups", "direct"), default="all")
    p_search.add_argument("--chats", default=None, help="Comma-separated chat IDs or usernames")
    p_search.add_argument("--days", type=int, default=30, help="default: 30; 0 for all history")
    p_search.add_argument("--after", default=None)
    p_search.add_argument("--before", default=None)
    p_search.add_argument(
        "--mode", choices=("auto", "lexical", "hybrid", "semantic"), default="auto"
    )
    p_search.add_argument("--rerank", action="store_true")
    p_search.add_argument("--window", type=int, default=None)
    p_search.add_argument("--limit", type=int, default=None)
    p_search.add_argument("--raw-urls", action="store_true")
    p_search.add_argument("--refresh", action="store_true")
    p_search.add_argument(
        "--compact",
        action="store_true",
        help="Show short hits with focus IDs (default 5, window 1)",
    )

    p_index = add_command("index", "Build or update local dialogue-window search index")
    p_index.add_argument("--days", type=int, default=90, help="default: 90; 0 for all history")
    p_index.add_argument("--after", default=None)
    p_index.add_argument("--chats", default=None, help="Comma-separated chat IDs or usernames")
    p_index.add_argument("--embed", action="store_true")
    p_index.add_argument("--embed-limit", type=int, default=None)
    p_index.add_argument("--rebuild", action="store_true")

    p_prune = add_command(
        "prune", "Evict old or oversized CAS blobs while keeping voice transcripts (owner only)"
    )
    p_prune.add_argument(
        "--max-mb", type=float, default=512.0, help="Max retained CAS blob size in MiB (0 = none)"
    )
    p_prune.add_argument(
        "--days", type=float, default=30.0, help="Evict blobs older than N days (0 = disable age)"
    )
    p_prune.add_argument("--dry-run", action="store_true", help="Report evictions without deleting")

    p_steward = add_command("steward", "Run the resident snapshot Steward and query.sock broker")
    p_steward.add_argument("--source-root", default=None)
    p_steward.add_argument("--keys-file", default=None)
    p_steward.add_argument("--interval", type=int, default=300)
    p_steward.add_argument("--once", action="store_true")
    return parser


def _request_from_args(args: argparse.Namespace) -> dict[str, Any]:
    profile = args.profile or os.environ.get("SIGHTGLASS_PROFILE") or None
    cmd = args.command
    req_args: dict[str, Any] = {}
    refresh = bool(getattr(args, "refresh", False))
    if cmd == "status":
        req_args = {"diagnostic": bool(args.diagnostic)}
    elif cmd == "sessions":
        req_args = {"limit": args.limit, "kind": args.kind}
        if args.unread:
            req_args["unread"] = True
        if args.hours is not None:
            req_args["hours"] = args.hours
    elif cmd == "contacts":
        req_args = {"query": args.query}
    elif cmd == "groups":
        req_args = {"query": args.query}
    elif cmd == "read":
        req_args = {
            "chat": args.chat,
            "limit": args.limit,
            "hours": args.hours,
            "around": args.around,
            "after": args.after,
            "before": args.before,
            "context": args.context,
            "speaker": args.speaker,
            "raw_urls": bool(args.raw_urls),
        }
        if args.transcribe:
            req_args["transcribe"] = True
    elif cmd == "resource":
        req_args = {
            "msg_id": args.msg_id,
            "index": args.index,
            "view": args.view,
            "stage_dir": args.stage_dir,
            "inline": bool(args.inline),
        }
    elif cmd == "search":
        chats = [x.strip() for x in args.chats.split(",") if x.strip()] if args.chats else None
        req_args = {
            "query": " ".join(args.query),
            "scope": args.scope,
            "chats": chats,
            "days": args.days,
            "after": args.after,
            "before": args.before,
            "mode": args.mode,
            "rerank": bool(args.rerank),
            "window": args.window,
            "limit": args.limit,
            "raw_urls": bool(args.raw_urls),
        }
    elif cmd == "index":
        chats = [x.strip() for x in args.chats.split(",") if x.strip()] if args.chats else None
        req_args = {
            "days": args.days,
            "after": args.after,
            "chats": chats,
            "embed": bool(args.embed),
            "embed_limit": args.embed_limit,
            "rebuild": bool(args.rebuild),
        }
    elif cmd == "prune":
        req_args = {
            "max_mb": args.max_mb,
            "days": args.days,
            "dry_run": bool(args.dry_run),
        }
    if hasattr(args, "compact"):
        req_args = query_args(cmd, compact=args.compact, **req_args)
    return {"op": cmd, "refresh": refresh, "profile": profile, "args": req_args}


def run_cli(
    argv: list[str] | None = None,
    *,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    allow_abbrev: bool = True,
) -> int:
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    parser = _build_parser(allow_abbrev=allow_abbrev)
    args = parser.parse_args(argv)
    home = V2Home.resolve(args.home)
    try:
        if args.command == "steward":
            svc = StewardService(
                home,
                source_root=Path(args.source_root) if args.source_root else None,
                keys_file=Path(args.keys_file) if args.keys_file else None,
                interval_seconds=args.interval,
            )
            if args.once:
                result = svc.refresh_snapshot()
                svc.engine.close()
                if result is not None:
                    emit_jsonl(result, out)
                return 0
            svc.serve_forever()
            return 0
        request = _request_from_args(args)
        if getattr(args, "compact", False):
            rows, warnings = execute_request(home, request)
            rows = compact_rows(args.command, rows, request["args"])
            return _emit_rows(rows, warnings, stdout=out, stderr=err)
        connect_errors: list[str] = []
        broker_rc = _try_broker(
            home,
            request,
            stdout=out,
            stderr=err,
            connect_errors_out=connect_errors,
        )
        if broker_rc is not None:
            return broker_rc
        rows, warnings = _execute_mode_b(
            home, request, socket_blocked="permission_denied" in connect_errors
        )
        return _emit_rows(rows, warnings, stdout=out, stderr=err)
    except V2Error as exc:
        emit_stderr_error(exc, err)
        return exc.exit_code


def main(argv: list[str] | None = None) -> None:
    raise SystemExit(run_cli(argv))


if __name__ == "__main__":
    main()
