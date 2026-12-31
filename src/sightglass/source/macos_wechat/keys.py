from __future__ import annotations

import hashlib
import hmac
import importlib
import json
import re
import struct
from typing import Any

PAGE_SIZE = 4096
IMAGE_DECODER_KEY_BYTES = 16
REQUIRED_DATABASE = re.compile(
    r"^(?:contact/contact\.db|session/session\.db|message/(?:biz_)?message_\d+\.db)$"
)
# Optional auxiliary databases carry resource mapping or payload evidence. They are
# not required for a complete message source and are enrolled only when the operator
# supplies a key that verifies against the current page 1 of that exact database.
AUXILIARY_DATABASE = re.compile(
    r"^(?:message/message_resource\.db|hardlink/hardlink\.db|"
    r"message/media_\d+\.db)$"
)


def verify_page1(key: bytes, page: bytes) -> bool:
    if len(key) != 32 or len(page) != PAGE_SIZE:
        return False
    salt = page[:16]
    mac_salt = bytes(value ^ 0x3A for value in salt)
    mac_key = hashlib.pbkdf2_hmac("sha512", key, mac_salt, 2, dklen=32)
    verifier = hmac.new(mac_key, page[16 : PAGE_SIZE - 80 + 16], hashlib.sha512)
    verifier.update(struct.pack("<I", 1))
    return hmac.compare_digest(verifier.digest(), page[PAGE_SIZE - 64 :])


def parse_image_decoder_key(value: bytes | str) -> bytes:
    """Strict V2 image decoder key: exactly 32 hexadecimal characters (16 bytes).

    The transient hexadecimal text and the intermediate buffer are overwritten once
    the sixteen retained key bytes are derived.
    """
    if isinstance(value, bytes):
        try:
            text = value.decode("ascii")
        except UnicodeDecodeError as exc:
            raise RuntimeError("image decoder key must be ASCII hexadecimal") from exc
    else:
        text = value
    text = text.strip()
    if text.startswith("{"):
        try:
            material = json.loads(text)
            text = material["aes_key"]
            if not isinstance(text, str):
                raise ValueError
        except (ValueError, KeyError, TypeError) as exc:
            raise RuntimeError("invalid image decoder material") from exc
    if len(text) != IMAGE_DECODER_KEY_BYTES * 2 or re.fullmatch(r"[0-9a-fA-F]+", text) is None:
        raise RuntimeError("image decoder key must be exactly 32 hexadecimal characters")
    raw = bytearray(bytes.fromhex(text))
    try:
        return bytes(raw)
    finally:
        for index in range(len(raw)):
            raw[index] = 0


def parse_image_xor_key(value: str) -> int | None:
    if not value.strip().startswith("{"):
        return None
    try:
        material = json.loads(value)
        encoded = material.get("xor_key")
        if not isinstance(encoded, str) or re.fullmatch(r"[0-9a-fA-F]{2}", encoded) is None:
            raise ValueError
        return int(encoded, 16)
    except (ValueError, TypeError, AttributeError) as exc:
        raise RuntimeError("invalid image decoder material") from exc


def read_keychain_secret(account: str) -> str:
    Security: Any = importlib.import_module("Security")

    status, data = Security.SecItemCopyMatching(
        {
            Security.kSecClass: Security.kSecClassGenericPassword,
            Security.kSecAttrService: "com.indeliblevivi.sightglass",
            Security.kSecAttrAccount: account,
            Security.kSecReturnData: True,
            Security.kSecMatchLimit: Security.kSecMatchLimitOne,
        },
        None,
    )
    if int(status) != int(Security.errSecSuccess) or data is None:
        raise RuntimeError("native source keys are unavailable in Keychain")
    return bytes(data).decode("utf-8")
