"""Regression tests for the v2 CLI ``--compact`` display mode."""

from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stderr
from typing import Any
from unittest import mock

from sightglass.v2.cli import _build_parser, _request_from_args, run_cli
from sightglass.v2.errors import V2Error
from sightglass.v2.ssh_readonly import run_ssh_readonly


class CompactCliArgumentTests(unittest.TestCase):
    def _request(self, argv: list[str]) -> dict[str, Any]:
        return _request_from_args(_build_parser().parse_args(argv))

    def test_compact_flag_is_rejected_by_other_subcommands(self) -> None:
        cases = (
            ["status", "--compact"],
            ["contacts", "--compact"],
            ["groups", "--compact"],
            ["resource", "sgmsg_demo", "--compact"],
            ["index", "--compact"],
            ["prune", "--compact"],
            ["steward", "--compact"],
        )
        for argv in cases:
            with self.subTest(argv=argv), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    _build_parser().parse_args(argv)
                self.assertEqual(raised.exception.code, 2)

    def test_unset_limits_follow_the_selected_view(self) -> None:
        for options, (sessions, read, context, search, window) in [
            ([], (20, 100, 20, 30, 3)),
            (["--compact"], (8, 20, 3, 5, 1)),
        ]:
            with self.subTest(options=options):
                self.assertEqual(self._request(["sessions", *options])["args"]["limit"], sessions)
                read_args = self._request(["read", "synthetic-chat", *options])["args"]
                self.assertEqual((read_args["limit"], read_args["context"]), (read, context))
                search_args = self._request(["search", "synthetic", *options])["args"]
                self.assertEqual((search_args["limit"], search_args["window"]), (search, window))

    def test_explicit_arguments_override_compact_defaults(self) -> None:
        request = self._request(
            [
                "--profile",
                "friend",
                "search",
                "synthetic",
                "needle",
                "--compact",
                "--refresh",
                "--window",
                "0",
                "--limit",
                "2",
                "--days",
                "7",
                "--chats",
                "sgchat_a,sgchat_b",
                "--raw-urls",
            ]
        )
        self.assertEqual(request["profile"], "friend")
        self.assertTrue(request["refresh"])
        args = request["args"]
        self.assertEqual(args["query"], "synthetic needle")
        self.assertEqual(args["window"], 0)
        self.assertEqual(args["limit"], 2)
        self.assertEqual(args["days"], 7)
        self.assertEqual(args["chats"], ["sgchat_a", "sgchat_b"])
        self.assertTrue(args["raw_urls"])
        self.assertNotIn("compact", request)
        self.assertNotIn("compact", args)


class CompactCliExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.out = io.StringIO()
        self.err = io.StringIO()

    def test_non_compact_path_keeps_streaming_broker_contract(self) -> None:
        with mock.patch("sightglass.v2.cli._try_broker", return_value=0) as broker:
            rc = run_cli(["sessions"], stdout=self.out, stderr=self.err)
        self.assertEqual(rc, 0)
        self.assertIs(broker.call_args.kwargs["stdout"], self.out)
        self.assertIs(broker.call_args.kwargs["stderr"], self.err)

    def test_filtered_messages_keep_ids_and_warnings_stay_on_stderr(self) -> None:
        rows = [
            {
                "chat_id": "sgchat_demo",
                "chat": "Synthetic group",
                "sender": "Example",
                "sender_id": "fixture_a",
                "kind": "text",
                "time": f"2025-01-02T00:00:0{i}+08:00",
                "msg_id": f"sgmsg_fixture_{i}",
                "text": "第一行\n第二行",
            }
            for i in (1, 2, 3)
        ]
        warn = {"warning": "unreadable_shards", "message": "synthetic", "count": 1}
        with mock.patch("sightglass.v2.cli.execute_request", return_value=(rows, [warn])) as call:
            rc = run_cli(
                ["read", "sgchat_demo", "--speaker", "fixture_a", "--compact"],
                stdout=self.out,
                stderr=self.err,
            )
        self.assertEqual(rc, 0)
        self.assertNotIn("compact", call.call_args.args[1]["args"])
        self.assertEqual(len(self.out.getvalue().splitlines()), 1)
        messages = json.loads(self.out.getvalue())["messages"]
        self.assertEqual([m["msg_id"] for m in messages], [m["msg_id"] for m in rows])
        self.assertEqual(json.loads(self.err.getvalue()), warn)

    def test_zero_hits_emit_no_stdout_and_keep_warnings(self) -> None:
        warning = {"warning": "index_missing", "message": "synthetic index unavailable"}
        with mock.patch("sightglass.v2.cli.execute_request", return_value=([], [warning])):
            rc = run_cli(["search", "missing", "--compact"], stdout=self.out, stderr=self.err)
        self.assertEqual(rc, 0)
        self.assertEqual(self.out.getvalue(), "")
        self.assertEqual(json.loads(self.err.getvalue()), warning)

    def test_structured_error_and_exit_code(self) -> None:
        error = V2Error("invalid_argument", "bad request", exit_code=2, details={"field": "window"})
        with mock.patch("sightglass.v2.cli.execute_request", side_effect=error):
            rc = run_cli(["search", "synthetic", "--compact"], stdout=self.out, stderr=self.err)
        self.assertEqual(rc, 2)
        self.assertEqual(self.out.getvalue(), "")
        self.assertEqual(json.loads(self.err.getvalue()), error.as_payload())

    def test_ssh_uses_pinned_profile_and_compact_cli_output(self) -> None:
        row = {"chat_id": "sgchat_demo", "name": "Synthetic Friend"}
        rows = [{**row, "raw_id": "synthetic_name"}]
        with mock.patch("sightglass.v2.cli.execute_request", return_value=(rows, [])) as call:
            rc = run_ssh_readonly(
                ["--profile", "friend"],
                env={"SSH_ORIGINAL_COMMAND": "sightglass sessions --compact"},
                stdout=self.out,
                stderr=self.err,
            )
        self.assertEqual(rc, 0, self.err.getvalue())
        requested = call.call_args.args[1]
        self.assertEqual(requested["profile"], "friend")
        self.assertEqual(requested["args"], {"limit": 8, "kind": "all"})
        self.assertNotIn("compact", requested)
        self.assertEqual(json.loads(self.out.getvalue()), row)

    def test_sessions_filters_and_read_transcribe_flags(self) -> None:
        sess_req = _request_from_args(
            _build_parser().parse_args(["sessions", "--unread", "--hours", "6", "--compact"])
        )
        self.assertTrue(sess_req["args"]["unread"])
        self.assertEqual(sess_req["args"]["hours"], 6.0)

        read_req = _request_from_args(
            _build_parser().parse_args(["read", "sgchat_demo", "--transcribe"])
        )
        self.assertTrue(read_req["args"]["transcribe"])

        prune_req = _request_from_args(
            _build_parser().parse_args(["prune", "--max-mb", "128", "--days", "14", "--dry-run"])
        )
        self.assertEqual(prune_req["args"], {"max_mb": 128.0, "days": 14.0, "dry_run": True})
