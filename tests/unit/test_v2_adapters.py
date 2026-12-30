"""Unit tests for Sightglass v2 V2-M4 adapters (`sightglass-ssh-readonly` and `sightglass-mcp`)."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

import anyio
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from sightglass.v2.config import KeyStore, V2Home
from sightglass.v2.ids import chat_id_for
from sightglass.v2.mcp import build_mcp_server
from sightglass.v2.ssh_readonly import run_ssh_readonly
from sightglass.v2.steward import StewardService

EXPECTED_TOOLS = {
    "wechat_status",
    "wechat_sessions",
    "wechat_read",
    "wechat_search",
    "wechat_resource",
}


class SshReadonlyAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(prefix="sg-ssh-")
        self.addCleanup(self.temp.cleanup)
        self.steward_home = V2Home(Path(self.temp.name) / "steward")
        self.steward_home.ensure_private_dirs()
        self.client_home = Path(self.temp.name) / "cli"
        self.client_home.mkdir(mode=0o700)
        self.cfg = {
            "timezone": "Asia/Shanghai",
            "profiles": {
                "peer": {
                    "mode": "allowlist",
                    "allow_chats": ["wxid_allowed"],
                    "allow_raw_urls": False,
                    "max_limit": 20,
                }
            },
        }
        self.svc = StewardService(
            self.steward_home,
            keys_override=KeyStore(db_keys={}),
            config_override=self.cfg,
        )
        self.svc.start()
        self.addCleanup(self.svc.stop)
        os.symlink(self.steward_home.socket_path, self.client_home / "query.sock")

    def _run(self, args: list[str], orig_cmd: str | None) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        env = {} if orig_cmd is None else {"SSH_ORIGINAL_COMMAND": orig_cmd}
        rc = run_ssh_readonly(args, env=env, stdout=out, stderr=err)
        return rc, out.getvalue(), err.getvalue()

    def test_requires_non_owner_profile_unless_explicit(self) -> None:
        rc, _, err = self._run(
            ["--home", str(self.client_home), "--profile", "owner"],
            "status",
        )
        self.assertEqual(rc, 2)
        self.assertEqual(json.loads(err)["error"], "access_denied")

        rc, out, _ = self._run(
            ["--home", str(self.client_home), "--profile", "owner", "--allow-owner"],
            "sightglass status",
        )
        # Missing snapshot manifest returns error frame from Steward rather than access_denied.
        self.assertNotIn("access_denied", out)
        self.assertIn(rc, (0, 1))

    def test_blocks_missing_multiline_and_disallowed_commands_or_flags(self) -> None:
        base = ["--home", str(self.client_home), "--profile", "peer"]
        rc, _, err = self._run(base, None)
        self.assertEqual(rc, 2)
        self.assertEqual(json.loads(err)["error"], "ssh_command_missing")

        for bad in (
            "status\nread foo",
            "steward --once",
            "index --days 30",
            "prune --dry-run",
            "read wxid_allowed --profile owner",
            "read wxid_allowed --home=/tmp/other",
            "resource sgmsg_abc --stage-dir /tmp",
            "resource sgmsg_abc --view path",
            "resource sgmsg_abc --view=path",
            "resource sgmsg_abc --view text --view path",
            "status --help",
        ):
            with self.subTest(bad=bad):
                rc, _, err = self._run(base, bad)
                self.assertEqual(rc, 2)
                self.assertIn(json.loads(err)["error"], {"access_denied", "invalid_argument"})

    def test_rejects_abbreviated_flags_before_they_reach_the_engine(self) -> None:
        base = ["--home", str(self.client_home), "--profile", "peer"]
        with mock.patch.object(
            self.svc.resources, "resource", return_value=({"view": "meta"}, [])
        ) as m_res:
            for bad in (
                "resource sgmsg_abc --stage /tmp",
                "resource sgmsg_abc --stage-d=/tmp",
                "resource sgmsg_abc --vi path",
                "resource sgmsg_abc --vie=path",
                "status --he",
            ):
                with self.subTest(bad=bad):
                    usage = io.StringIO()
                    with redirect_stderr(usage), self.assertRaises(SystemExit) as ctx:
                        self._run(base, bad)
                    self.assertEqual(ctx.exception.code, 2)
                    self.assertIn("unrecognized arguments", usage.getvalue())
            m_res.assert_not_called()

    def test_remote_preview_is_always_returned_inline(self) -> None:
        base = ["--home", str(self.client_home), "--profile", "peer"]
        payload = {"view": "preview", "mime": "image/png", "data_base64": "iVBORw0KGgo="}
        for command in (
            "resource sgmsg_abc --view preview",
            "resource --view=preview -- sgmsg_abc",
            "resource sgmsg_abc --view meta --view preview --inline",
        ):
            with self.subTest(command=command):
                with mock.patch.object(
                    self.svc.resources, "resource", return_value=(payload, [])
                ) as m_res:
                    rc, out, err = self._run(base, command)
                    self.assertEqual(rc, 0, err)
                    self.assertEqual(json.loads(out.strip())["data_base64"], "iVBORw0KGgo=")
                    self.assertEqual(m_res.call_args.args[0], "sgmsg_abc")
                    self.assertEqual(m_res.call_args.kwargs["view"], "preview")
                    self.assertTrue(m_res.call_args.kwargs["inline"])
                    self.assertIsNone(m_res.call_args.kwargs["stage_dir"])

    def test_strips_leading_sightglass_and_enforces_pinned_profile_acl(self) -> None:
        base = ["--home", str(self.client_home), "--profile", "peer"]
        fake_rows = [
            {
                "chat_id": chat_id_for("wxid_allowed"),
                "raw_id": "wxid_allowed",
                "kind": "direct",
                "name": "友人甲",
            }
        ]
        with mock.patch.object(self.svc.engine, "sessions", return_value=(fake_rows, [])) as m_sess:
            rc, out, err = self._run(base, "sightglass sessions --limit 5")
            self.assertEqual(rc, 0, err)
            self.assertEqual(json.loads(out.strip())["raw_id"], "wxid_allowed")
            used_profile = m_sess.call_args.args[0]
            self.assertEqual(used_profile.name, "peer")
            self.assertFalse(used_profile.allow_raw_urls)

        # Shell metacharacters stay literal argv tokens (no shell invocation).
        with mock.patch.object(self.svc.engine, "contacts", return_value=([], [])) as m_contacts:
            rc, _, err = self._run(base, 'contacts --query "; echo $(whoami) | cat"')
            self.assertEqual(rc, 0, err)
            self.assertEqual(m_contacts.call_args.kwargs["query"], "; echo $(whoami) | cat")

        # resource --view meta and --view=text pass validation.
        with mock.patch.object(
            self.svc.resources,
            "resource",
            return_value=({"view": "text", "text": "ok"}, []),
        ):
            rc, out, err = self._run(base, "resource sgmsg_abc --view=text")
            self.assertEqual(rc, 0, err)
            self.assertEqual(json.loads(out.strip())["text"], "ok")


class ThinMcpBridgeTests(unittest.TestCase):
    def test_mcp_module_is_under_200_lines(self) -> None:
        mcp_path = Path(__file__).resolve().parents[2] / "src/sightglass/v2/mcp.py"
        line_count = len(mcp_path.read_text(encoding="utf-8").splitlines())
        self.assertLess(line_count, 200, f"mcp.py grew to {line_count} lines")

    def test_mcp_exposes_exact_five_stateless_tools_without_profile_or_home_args(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sg-mcp-") as tmp:
            steward_home = V2Home(Path(tmp) / "steward")
            steward_home.ensure_private_dirs()
            client_home = V2Home(Path(tmp) / "cli")
            client_home.root.mkdir(mode=0o700)
            svc = StewardService(
                steward_home,
                keys_override=KeyStore(db_keys={}),
                config_override={"timezone": "Asia/Shanghai"},
            )
            svc.start()
            self.addCleanup(svc.stop)
            os.symlink(steward_home.socket_path, client_home.socket_path)

            server = build_mcp_server(home=client_home, profile="owner")

            async def check_tools() -> None:
                tools = await server.list_tools()
                names = {t.name for t in tools}
                self.assertEqual(names, EXPECTED_TOOLS)
                for tool in tools:
                    props = set((tool.inputSchema or {}).get("properties", {}).keys())
                    self.assertNotIn("profile", props)
                    self.assertNotIn("home", props)

            anyio.run(check_tools)

            # Verify live stdio handshake & tool call against Steward query.sock.
            fake_rows = [{"chat_id": "sgchat_demo", "name": "友人甲", "kind": "direct"}]
            with mock.patch.object(svc.engine, "sessions", return_value=(fake_rows, [])):

                async def stdio_roundtrip() -> tuple[set[str], dict]:
                    params = StdioServerParameters(
                        command=sys.executable,
                        args=[
                            "-m",
                            "sightglass.v2.mcp",
                            "--home",
                            str(client_home.root),
                        ],
                    )
                    with anyio.fail_after(20):
                        async with stdio_client(params) as streams:
                            async with ClientSession(*streams) as session:
                                await session.initialize()
                                listed = await session.list_tools()
                                call = await session.call_tool("wechat_sessions", {"limit": 5})
                                text = call.content[0].text  # type: ignore[union-attr]
                                return {t.name for t in listed.tools}, json.loads(text)

                names, payload = anyio.run(stdio_roundtrip)
                self.assertEqual(names, EXPECTED_TOOLS)
                self.assertEqual(payload["items"][0]["chat_id"], "sgchat_demo")


if __name__ == "__main__":
    unittest.main()
