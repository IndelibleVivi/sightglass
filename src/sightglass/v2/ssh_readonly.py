"""Restricted SSH ForceCommand wrapper (`sightglass-ssh-readonly`) for Sightglass v2."""

from __future__ import annotations

import argparse
import os
import shlex
import sys
from collections.abc import Mapping
from typing import TextIO

from .cli import run_cli
from .errors import V2Error, emit_stderr_error

_ALLOWED_COMMANDS = frozenset(
    {"status", "sessions", "contacts", "groups", "read", "search", "resource"}
)
_BLOCKED_FLAGS = frozenset({"--home", "--profile", "--stage-dir", "-h", "--help", "--version"})
_BLOCKED_PREFIXES = ("--home=", "--profile=", "--stage-dir=")
# Remote peers cannot open Mac paths, so previews always return inline bytes.
_ALLOWED_REMOTE_VIEWS = frozenset({"meta", "text", "preview"})


def _checked_view(value: str) -> str:
    if value not in _ALLOWED_REMOTE_VIEWS:
        raise V2Error(
            "access_denied",
            "remote SSH resource view only permits meta, text or preview",
            exit_code=2,
        )
    return value


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sightglass-ssh-readonly",
        description="Restricted SSH ForceCommand entrypoint pinned to a Sightglass caller profile",
    )
    parser.add_argument("--profile", required=True, help="Pinned caller profile name")
    parser.add_argument("--home", default=None, help="Optional Sightglass home directory")
    parser.add_argument(
        "--allow-owner",
        action="store_true",
        help="Explicitly permit binding ForceCommand to the owner profile",
    )
    return parser


def _validate_tokens(tokens: list[str]) -> list[str]:
    if tokens and tokens[0] == "sightglass":
        tokens = tokens[1:]
    if not tokens:
        raise V2Error("access_denied", "empty SSH command is not permitted", exit_code=2)
    cmd = tokens[0]
    if cmd not in _ALLOWED_COMMANDS:
        raise V2Error(
            "access_denied",
            f"command '{cmd}' is not permitted over SSH ForceCommand",
            exit_code=2,
        )
    view = "meta"
    idx = 1
    while idx < len(tokens):
        tok = tokens[idx]
        if tok == "--":
            break
        if tok in _BLOCKED_FLAGS or tok.startswith(_BLOCKED_PREFIXES):
            raise V2Error(
                "access_denied",
                f"flag '{tok.split('=', 1)[0]}' is not permitted over SSH ForceCommand",
                exit_code=2,
            )
        if cmd == "resource":
            if tok == "--view":
                if idx + 1 >= len(tokens):
                    raise V2Error("invalid_argument", "--view requires a value", exit_code=2)
                view = _checked_view(tokens[idx + 1])
                idx += 2
                continue
            if tok.startswith("--view="):
                view = _checked_view(tok.split("=", 1)[1])
        idx += 1
    if cmd == "resource" and view == "preview":
        return [cmd, "--inline", *tokens[1:]]
    return tokens


def run_ssh_readonly(
    argv: list[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    parser = _build_parser()
    args = parser.parse_args(argv)
    environment = os.environ if env is None else env
    try:
        if args.profile == "owner" and not args.allow_owner:
            raise V2Error(
                "access_denied",
                "SSH ForceCommand requires a named non-owner profile (or --allow-owner)",
                exit_code=2,
            )
        raw_cmd = str(environment.get("SSH_ORIGINAL_COMMAND") or "").strip()
        if not raw_cmd:
            raise V2Error(
                "ssh_command_missing",
                "SSH_ORIGINAL_COMMAND is required",
                exit_code=2,
            )
        if any(ch in raw_cmd for ch in ("\x00", "\n", "\r")):
            raise V2Error(
                "invalid_argument",
                "SSH_ORIGINAL_COMMAND must be a single line without NUL bytes",
                exit_code=2,
            )
        try:
            tokens = shlex.split(raw_cmd, comments=False, posix=True)
        except ValueError as exc:
            raise V2Error(
                "invalid_argument",
                f"malformed SSH_ORIGINAL_COMMAND: {exc}",
                exit_code=2,
            ) from exc
        checked = _validate_tokens(tokens)
        cli_args: list[str] = []
        if args.home:
            cli_args.extend(("--home", args.home))
        cli_args.extend(("--profile", args.profile, *checked))
        # Exact option spellings keep abbreviations such as `--stage` out of the CLI.
        return run_cli(cli_args, stdout=out, stderr=err, allow_abbrev=False)
    except V2Error as exc:
        emit_stderr_error(exc, err)
        return exc.exit_code


def main(argv: list[str] | None = None) -> None:
    raise SystemExit(run_ssh_readonly(argv))


if __name__ == "__main__":
    main()
