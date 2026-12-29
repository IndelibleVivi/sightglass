"""Portable Sightglass v2 smoke example (no WeChat, Keychain, or sqlcipher3 needed)."""

from __future__ import annotations

import io
import json
import os
import struct
import tempfile
import zlib
from collections.abc import Sequence
from pathlib import Path
from unittest import mock

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

from sightglass.resources.processors import sniff_mime
from sightglass.resources.v2 import decode_wechat_v2_image
from sightglass.v2.cli import run_cli
from sightglass.v2.config import CallerProfile, KeyStore, V2Home
from sightglass.v2.engine import ConversationEntry, RawMessageRecord
from sightglass.v2.ids import chat_id_for, encode_msg_id
from sightglass.v2.search import V2SearchIndex
from sightglass.v2.steward import StewardService

_SYNTHETIC_KEY = bytes.fromhex("00112233445566778899aabbccddeeff")


def _sample_png() -> bytes:
    def chunk(kind: bytes, data: bytes) -> bytes:
        return (
            struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
        )

    rows = b"".join(b"\x00" + bytes((240, 120 + r * 40, 160)) * 2 for r in range(2))
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", 2, 2, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(rows))
        + chunk(b"IEND", b"")
    )


def _sample_v2_dat(image: bytes) -> bytes:
    aes_size = min(32, len(image))
    pad = 16 - (aes_size % 16)
    enc = Cipher(algorithms.AES(_SYNTHETIC_KEY), modes.ECB()).encryptor()
    ct = enc.update(image[:aes_size] + bytes([pad]) * pad) + enc.finalize()
    xor_size = min(16, len(image) - aes_size)
    raw_end = len(image) - xor_size
    return (
        b"\x07\x08V2\x08\x07"
        + struct.pack("<II", aes_size, xor_size)
        + b"\x00"
        + ct
        + image[aes_size:raw_end]
        + bytes(b ^ 0x88 for b in image[raw_end:])
    )


def _fake_embed(texts: Sequence[str]) -> list[list[float]]:
    out: list[list[float]] = []
    for text in texts:
        t = str(text).casefold()
        vec = [0.05] * 8
        if any(k in t for k in ("房租", "合租", "rent", "lease")):
            vec[0] = 1.0
        if any(k in t for k in ("读书", "book", "章节")):
            vec[1] = 1.0
        out.append(vec)
    return out


@mock.patch.dict(os.environ, SIGHTGLASS_SOCKET="", SIGHTGLASS_PROFILE="")
def main() -> None:
    decoded_img = decode_wechat_v2_image(
        _sample_v2_dat(_sample_png()), _SYNTHETIC_KEY, xor_key=0x88
    )
    decoded_mime = sniff_mime(decoded_img)
    assert decoded_mime == "image/png", decoded_mime

    direct_user = "wxid_demo_peer"
    group_user = "20001@chatroom"
    direct_cid = chat_id_for(direct_user)
    group_cid = chat_id_for(group_user)
    direct_entry = ConversationEntry(
        direct_user,
        direct_cid,
        "direct",
        "友人甲",
        "友人甲",
        "",
        1_735_000_200,
        0,
        ("message_0.db",),
    )
    group_entry = ConversationEntry(
        group_user, group_cid, "group", "读书群", "读书群", "", 1_735_000_300, 0, ("message_0.db",)
    )
    direct_msg = RawMessageRecord(
        shard="message/message_0.db",
        chat_username=direct_user,
        chat_id=direct_cid,
        chat_name="友人甲",
        is_group=False,
        rowid=1,
        local_id=1,
        server_id=101,
        local_type=1,
        sort_seq=1,
        create_time=1_735_000_200,
        status=0,
        raw_content="周末去聊合租和押金细节",
        content_type=0,
        packed_info_data=None,
        real_sender_id=1,
        mapped_sender=direct_user,
        msg_id=encode_msg_id(direct_user, "s", (101,)),
        sender_id=direct_user,
        sender_name="友人甲",
    )
    group_msg = RawMessageRecord(
        shard="message/message_0.db",
        chat_username=group_user,
        chat_id=group_cid,
        chat_name="读书群",
        is_group=True,
        rowid=1,
        local_id=1,
        server_id=201,
        local_type=1,
        sort_seq=1,
        create_time=1_735_000_300,
        status=0,
        raw_content="下周读第三章节",
        content_type=0,
        packed_info_data=None,
        real_sender_id=2,
        mapped_sender="wxid_member",
        msg_id=encode_msg_id(group_user, "s", (201,)),
        sender_id="wxid_member",
        sender_name="示例乙",
    )

    with tempfile.TemporaryDirectory(prefix="sg-v2-demo-") as directory:
        root = Path(directory)
        steward_home = V2Home(root / "steward")
        steward_home.ensure_private_dirs()
        cli_home = root / "keyless-cli"
        cli_home.mkdir(mode=0o700)

        svc = StewardService(
            steward_home,
            keys_override=KeyStore(db_keys={}),
            config_override={"timezone": "Asia/Shanghai"},
        )
        svc.search_index = V2SearchIndex(
            steward_home,
            config={"semantic": {"embed": {"tier": "tier1", "model": "synthetic-8d"}}},
            embed_fn=_fake_embed,
        )

        def fake_range(entry: ConversationEntry, **_kw: object) -> list[RawMessageRecord]:
            return [direct_msg] if entry.username == direct_user else [group_msg]

        def fake_read(chat: str, _profile: CallerProfile, **_kw: object):
            row = svc.engine.project_record(
                direct_msg if chat in {direct_user, direct_cid} else group_msg,
                raw_urls=False,
            )
            return [row], []

        fake_sessions = (
            [
                {"chat_id": group_cid, "raw_id": group_user, "kind": "group", "name": "读书群"},
                {"chat_id": direct_cid, "raw_id": direct_user, "kind": "direct", "name": "友人甲"},
            ],
            [],
        )

        with (
            mock.patch.object(
                svc.engine, "catalog_entries", return_value=([direct_entry, group_entry], [])
            ),
            mock.patch.object(svc.engine, "snapshot_generation_id", return_value="gen-synthetic"),
            mock.patch.object(
                svc.engine,
                "chat_tail_signature",
                side_effect=lambda e: f"v2tail:{e.username}",
            ),
            mock.patch.object(svc.engine, "read_records_range", side_effect=fake_range),
            mock.patch.object(svc.engine, "sessions", return_value=fake_sessions),
            mock.patch.object(svc.engine, "read", side_effect=fake_read),
        ):
            svc.search_index.sync_windows(svc.engine, embed=True)
            svc.start()
            try:
                os.symlink(steward_home.socket_path, cli_home / "query.sock")
                s_out, s_err = io.StringIO(), io.StringIO()
                rc = run_cli(["--home", str(cli_home), "sessions"], stdout=s_out, stderr=s_err)
                assert rc == 0, s_err.getvalue()
                sessions = [
                    json.loads(line) for line in s_out.getvalue().splitlines() if line.strip()
                ]

                query = "房租"
                q_out, q_err = io.StringIO(), io.StringIO()
                rc = run_cli(
                    [
                        "--home",
                        str(cli_home),
                        "search",
                        query,
                        "--days",
                        "0",
                        "--mode",
                        "hybrid",
                        "--limit",
                        "1",
                    ],
                    stdout=q_out,
                    stderr=q_err,
                )
                assert rc == 0, q_err.getvalue()
                hits = [json.loads(line) for line in q_out.getvalue().splitlines() if line.strip()]
                hit = hits[0]
                focus = next(m for m in hit["messages"] if m["msg_id"] == hit["focus_msg_id"])
                assert focus["msg_id"] == direct_msg.msg_id
                assert focus["text"] == direct_msg.raw_content
            finally:
                svc.stop()

        print(
            json.dumps(
                {
                    "schema": "sightglass.v2.synthetic-smoke.v1",
                    "broker_mode": "keyless_query_sock",
                    "sessions": len(sessions),
                    "search_hits": len(hits),
                    "retrieval_mode": hit["retrieval_mode"],
                    "query": query,
                    "match": {"sender": focus["sender"], "text": focus["text"]},
                    "decoded_image_mime": decoded_mime,
                },
                ensure_ascii=False,
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
