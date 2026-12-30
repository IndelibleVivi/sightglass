"""Optional stateless 5-tool stdio MCP bridge (`sightglass-mcp`) for Sightglass v2."""

from __future__ import annotations

import argparse
import json
import os
from typing import Annotated, Any, Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import CallToolResult, TextContent

from .cli import execute_request
from .compact import compact_rows, query_args
from .config import V2Home
from .errors import V2Error

# Keep FastMCP's object schema while controlling the text rendering ourselves.
_Result = Annotated[CallToolResult, dict[str, Any]]


def build_mcp_server(*, home: V2Home | None = None, profile: str | None = None) -> FastMCP:
    """Build a stateless FastMCP stdio server pinned to one home and caller profile."""
    resolved_home = home if home is not None else V2Home.resolve()
    pinned_profile = profile or os.environ.get("SIGHTGLASS_PROFILE") or None
    server = FastMCP("sightglass")

    def _call(op: str, *, compact: bool = False, refresh: bool = False, **kwargs: Any) -> _Result:
        args = query_args(op, compact=compact, **kwargs)
        req = {"op": op, "refresh": refresh, "profile": pinned_profile, "args": args}
        try:
            rows, warnings = execute_request(resolved_home, req)
        except V2Error as exc:
            payload = {"error": exc.code, "message": exc.message, "details": exc.details}
            raise RuntimeError(json.dumps(payload, ensure_ascii=False)) from exc
        if compact:
            rows = compact_rows(op, rows, args)
        payload = {"items": rows, "warnings": warnings}
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        return CallToolResult(
            content=[TextContent(type="text", text=text)], structuredContent=payload
        )

    @server.tool(
        name="wechat_status",
        description="Report snapshot freshness, shard status, broker state, and index coverage.",
    )
    def wechat_status(diagnostic: bool = False) -> _Result:
        return _call("status", diagnostic=diagnostic)

    @server.tool(
        name="wechat_sessions",
        description="List 8 recent chats. Read by chat_id. compact=false for full rows (20).",
    )
    def wechat_sessions(
        limit: int | None = None,
        kind: Literal["all", "direct", "group"] = "all",
        unread: bool = False,
        hours: float | None = None,
        refresh: bool = False,
        compact: bool = True,
    ) -> _Result:
        extra: dict[str, Any] = {}
        if unread:
            extra["unread"] = True
        if hours is not None:
            extra["hours"] = hours
        return _call("sessions", compact=compact, refresh=refresh, limit=limit, kind=kind, **extra)

    @server.tool(
        name="wechat_read",
        description=(
            "Read 20 messages (up to 4096 chars each) or 3 each side of around. "
            "Missing sender_id repeats the previous ID on this page; use time as around "
            "for omitted msg_id. Truncated previews carry an inline tail; expand one message "
            "with around=msg_id and context=0. transcribe=true transcribes uncached voice."
        ),
    )
    def wechat_read(
        chat: str,
        limit: int | None = None,
        hours: float | None = None,
        around: str | None = None,
        after: str | None = None,
        before: str | None = None,
        context: int | None = None,
        speaker: str | None = None,
        transcribe: bool = False,
        raw_urls: bool = False,
        refresh: bool = False,
        compact: bool = True,
    ) -> _Result:
        extra: dict[str, Any] = {"transcribe": True} if transcribe else {}
        return _call(
            "read",
            compact=compact,
            refresh=refresh,
            chat=chat,
            limit=limit,
            hours=hours,
            around=around,
            after=after,
            before=before,
            context=context,
            speaker=speaker,
            raw_urls=raw_urls,
            **extra,
        )

    @server.tool(
        name="wechat_search",
        description=(
            "Search direct and group chats (5 hits, 1 neighbor each side). Use chat_id "
            "and focus_msg_id as chat and around in wechat_read. Within each hit, "
            "an omitted sender_id repeats the previous one. Use time for a missing msg_id. "
            "compact=false for "
            "full hits (30, window 3)."
        ),
    )
    def wechat_search(
        query: str,
        scope: Literal["all", "groups", "direct"] = "all",
        chats: list[str] | None = None,
        days: int = 30,
        after: str | None = None,
        before: str | None = None,
        mode: Literal["auto", "lexical", "hybrid", "semantic"] = "auto",
        rerank: bool = False,
        window: int | None = None,
        limit: int | None = None,
        raw_urls: bool = False,
        refresh: bool = False,
        compact: bool = True,
    ) -> _Result:
        return _call(
            "search",
            compact=compact,
            refresh=refresh,
            query=query,
            scope=scope,
            chats=chats,
            days=days,
            after=after,
            before=before,
            mode=mode,
            rerank=rerank,
            window=window,
            limit=limit,
            raw_urls=raw_urls,
        )

    @server.tool(
        name="wechat_resource",
        description="Resolve, decode, transcribe, or stage one message attachment.",
    )
    def wechat_resource(
        msg_id: str,
        index: int = 0,
        view: Literal["meta", "path", "text", "preview"] = "meta",
        stage_dir: str | None = None,
    ) -> _Result:
        return _call("resource", msg_id=msg_id, index=index, view=view, stage_dir=stage_dir)

    return server


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="sightglass-mcp",
        description="Stateless 5-tool stdio MCP bridge for Sightglass v2",
    )
    parser.add_argument("--home", default=None)
    parser.add_argument("--profile", default=None)
    args = parser.parse_args(argv)
    home = V2Home.resolve(args.home)
    server = build_mcp_server(home=home, profile=args.profile)
    server.run("stdio")


if __name__ == "__main__":
    main()
