"""Configuration, private directory layout, caller ACL profiles, and key store for v2."""

from __future__ import annotations

import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from sightglass.source.macos_wechat.keys import (
    AUXILIARY_DATABASE,
    REQUIRED_DATABASE,
    parse_image_decoder_key,
    parse_image_xor_key,
    read_keychain_secret,
)

from . import SNAPSHOT_MANIFEST_NAME
from .errors import V2Error

_HEX64 = re.compile(r"^[0-9a-fA-F]{64}$")
_FTS_DB = re.compile(r"^message/message_fts\.db$")
_DEFAULT_TIMEZONE = "Asia/Shanghai"


def is_allowed_db_relative(relative: str) -> bool:
    return bool(
        REQUIRED_DATABASE.fullmatch(relative)
        or AUXILIARY_DATABASE.fullmatch(relative)
        or _FTS_DB.fullmatch(relative)
    )


def _read_private_regular(
    path: Path, *, max_bytes: int = 4 * 1024 * 1024, strict_mode: bool
) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except PermissionError as exc:
        raise V2Error(
            "access_denied", f"permission denied reading {path.name}", exit_code=2
        ) from exc
    except OSError as exc:
        raise V2Error("config_missing", f"cannot read {path.name}") from exc
    try:
        meta = os.fstat(fd)
        if not stat.S_ISREG(meta.st_mode) or meta.st_nlink != 1:
            raise V2Error("config_invalid", f"{path.name} must be a single-link regular file")
        if meta.st_uid != os.geteuid():
            raise V2Error("access_denied", f"{path.name} must be owned by current user")
        if strict_mode and (stat.S_IMODE(meta.st_mode) & 0o077):
            raise V2Error("config_invalid", f"{path.name} must not be group or world accessible")
        if meta.st_size > max_bytes:
            raise V2Error("config_invalid", f"{path.name} exceeds maximum size")
        chunks: list[bytes] = []
        remaining = max_bytes + 1
        while remaining > 0:
            chunk = os.read(fd, min(65_536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
    finally:
        os.close(fd)
    data = b"".join(chunks)
    if len(data) > max_bytes:
        raise V2Error("config_invalid", f"{path.name} exceeds maximum size")
    return data


def atomic_write_private(path: Path, payload: bytes, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(tmp, flags, mode)
    try:
        view = memoryview(payload)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.fchmod(fd, mode)
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    os.close(fd)
    os.replace(tmp, path)


def passwd_socket_path() -> Path | None:
    """Return the current UID account's default query.sock without calling stat/resolve."""
    try:
        import pwd

        pw_dir = pwd.getpwuid(os.geteuid()).pw_dir
    except (ImportError, KeyError, AttributeError, OSError):
        return None
    if not pw_dir:
        return None
    return Path(pw_dir) / ".sightglass" / "query.sock"


@dataclass(frozen=True)
class V2Home:
    root: Path
    explicit: bool = False

    @classmethod
    def resolve(cls, explicit: str | os.PathLike[str] | None = None) -> V2Home:
        if explicit is not None:
            return cls(Path(explicit).expanduser().resolve(), explicit=True)
        env = os.environ.get("SIGHTGLASS_HOME")
        if env:
            return cls(Path(env).expanduser().resolve(), explicit=True)
        return cls((Path.home() / ".sightglass").resolve(), explicit=False)

    @property
    def config_path(self) -> Path:
        return self.root / "config.json"

    @property
    def keys_path(self) -> Path:
        return self.root / "keys.json"

    @property
    def snapshot_dir(self) -> Path:
        return self.root / "db_snapshot"

    @property
    def manifest_path(self) -> Path:
        return self.snapshot_dir / SNAPSHOT_MANIFEST_NAME

    @property
    def snapshot_lock(self) -> Path:
        return self.root / "snapshot.lock"

    @property
    def steward_lock(self) -> Path:
        return self.root / "steward.lock"

    @property
    def socket_path(self) -> Path:
        env_sock = os.environ.get("SIGHTGLASS_SOCKET")
        if env_sock:
            return Path(env_sock).expanduser()
        return self.root / "query.sock"

    @property
    def cas_dir(self) -> Path:
        return self.root / "cas"

    @property
    def index_dir(self) -> Path:
        return self.root / "index"

    def ensure_private_dirs(self) -> None:
        for path in (self.root, self.cas_dir, self.index_dir):
            path.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.chmod(path, 0o700)


@dataclass(frozen=True)
class CallerProfile:
    name: str
    mode: Literal["allowlist", "all_except_denylist"] = "all_except_denylist"
    allow_chats: frozenset[str] = frozenset()
    deny_chats: frozenset[str] = frozenset()
    max_limit: int = 500
    allow_raw_urls: bool = True

    def permits_chat(self, username: str, chat_id: str) -> bool:
        identifiers = {username, chat_id}
        if identifiers & self.deny_chats:
            return False
        if self.mode == "allowlist":
            return bool(identifiers & self.allow_chats)
        return True

    def clamp_limit(self, requested: int) -> int:
        if requested < 1:
            raise V2Error("invalid_argument", "limit must be >= 1")
        return min(int(requested), max(1, self.max_limit))

    def require_raw_urls(self, requested: bool) -> bool:
        if requested and not self.allow_raw_urls:
            raise V2Error(
                "access_denied",
                f"caller profile '{self.name}' is not authorized for --raw-urls",
            )
        return bool(requested)

    @classmethod
    def owner_default(cls) -> CallerProfile:
        return cls(name="owner")

    @classmethod
    def from_config(cls, config: dict[str, Any], name: str | None) -> CallerProfile:
        if not name or name == "owner":
            raw_owner = (
                config.get("profiles", {}).get("owner")
                if isinstance(config.get("profiles"), dict)
                else None
            )
            if not isinstance(raw_owner, dict):
                return cls.owner_default()
            return cls._parse(
                "owner",
                raw_owner,
                default_mode="all_except_denylist",
                default_raw=True,
                default_max=500,
            )
        profiles = config.get("profiles")
        if (
            not isinstance(profiles, dict)
            or name not in profiles
            or not isinstance(profiles[name], dict)
        ):
            raise V2Error("access_denied", f"unknown caller profile: {name}")
        # Named non-owner profiles default to least privilege.
        return cls._parse(
            name, profiles[name], default_mode="allowlist", default_raw=False, default_max=200
        )

    @classmethod
    def _parse(
        cls,
        name: str,
        raw: dict[str, Any],
        *,
        default_mode: Literal["allowlist", "all_except_denylist"],
        default_raw: bool,
        default_max: int,
    ) -> CallerProfile:
        raw_mode = str(raw.get("mode", default_mode))
        if raw_mode not in {"allowlist", "all_except_denylist"}:
            raise V2Error("config_invalid", f"invalid mode in profile '{name}'")
        mode: Literal["allowlist", "all_except_denylist"] = (
            "allowlist" if raw_mode == "allowlist" else "all_except_denylist"
        )
        allow_raw = raw.get("allow_chats", [])
        deny_raw = raw.get("deny_chats", [])
        if not isinstance(allow_raw, list) or not isinstance(deny_raw, list):
            raise V2Error("config_invalid", f"chat lists must be arrays in profile '{name}'")
        max_limit = raw.get("max_limit", default_max)
        if type(max_limit) is not int or max_limit < 1:
            raise V2Error("config_invalid", f"invalid max_limit in profile '{name}'")
        allow_raw_urls = raw.get("allow_raw_urls", default_raw)
        if type(allow_raw_urls) is not bool:
            raise V2Error("config_invalid", f"invalid allow_raw_urls in profile '{name}'")
        return cls(
            name=name,
            mode=mode,
            allow_chats=frozenset(str(x) for x in allow_raw if x),
            deny_chats=frozenset(str(x) for x in deny_raw if x),
            max_limit=max_limit,
            allow_raw_urls=allow_raw_urls,
        )


def load_v2_config(home: V2Home) -> dict[str, Any]:
    if not home.config_path.exists():
        return {"timezone": _DEFAULT_TIMEZONE}
    data = _read_private_regular(home.config_path, max_bytes=1024 * 1024, strict_mode=False)
    try:
        parsed = json.loads(data.decode("utf-8"))
    except (UnicodeError, ValueError) as exc:
        raise V2Error("config_invalid", "config.json is not valid JSON") from exc
    if not isinstance(parsed, dict):
        raise V2Error("config_invalid", "config.json must be a JSON object")
    parsed.setdefault("timezone", _DEFAULT_TIMEZONE)
    return parsed


@dataclass(frozen=True)
class KeyStore:
    db_keys: dict[str, str]
    image_aes_key: bytes | None = None
    image_xor_key: int | None = None
    sticker_key: bytes | None = None

    def key_for(self, relative: str) -> bytes | None:
        raw = self.db_keys.get(relative)
        return bytes.fromhex(raw) if raw else None

    def key_hex_for(self, relative: str) -> str | None:
        return self.db_keys.get(relative)

    def __repr__(self) -> str:
        return (
            f"KeyStore(shards={len(self.db_keys)}, "
            f"image_aes_key={'set' if self.image_aes_key else 'none'})"
        )

    @classmethod
    def load(
        cls,
        keys_path: Path,
        *,
        home: V2Home | None = None,
        config: dict[str, Any] | None = None,
        strict_mode: bool = True,
    ) -> KeyStore:
        raw = _read_private_regular(keys_path, strict_mode=strict_mode)
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeError, ValueError) as exc:
            raise V2Error("config_invalid", "keys.json is not valid JSON") from exc
        if not isinstance(parsed, dict):
            raise V2Error("config_invalid", "keys.json must be a JSON object")

        if isinstance(parsed.get("databases"), dict):
            db_section: dict[str, Any] = parsed["databases"]
            meta_section: dict[str, Any] = parsed
        else:
            db_section = parsed
            meta_section = {}

        db_keys: dict[str, str] = {}
        for name, item in db_section.items():
            normalized = str(name).replace("\\", "/").lower()
            if not is_allowed_db_relative(normalized):
                continue
            enc_key = str(item.get("enc_key") or "") if isinstance(item, dict) else str(item or "")
            if _HEX64.fullmatch(enc_key):
                db_keys[normalized] = enc_key.lower()

        image_aes_key: bytes | None = None
        image_xor_key: int | None = None
        sticker_key: bytes | None = None

        raw_img_key = meta_section.get("image_aes_key")
        if isinstance(raw_img_key, str) and raw_img_key.strip():
            try:
                image_aes_key = parse_image_decoder_key(raw_img_key.strip().encode("utf-8"))
            except RuntimeError as exc:
                raise V2Error("config_invalid", "invalid image_aes_key in keys.json") from exc
        elif home is not None and (home.root / "image_aes_key").exists():
            data = _read_private_regular(
                home.root / "image_aes_key", max_bytes=4096, strict_mode=True
            )
            try:
                image_aes_key = parse_image_decoder_key(data)
            except RuntimeError as exc:
                raise V2Error("config_invalid", "invalid image_aes_key file") from exc
        elif isinstance(config, dict) and isinstance(config.get("image_keychain_account"), str):
            try:
                secret = read_keychain_secret(config["image_keychain_account"])
                image_aes_key = parse_image_decoder_key(secret.encode("utf-8"))
            except Exception:
                image_aes_key = None

        raw_xor = meta_section.get("image_xor_key")
        if type(raw_xor) is int and 0 <= raw_xor <= 255:
            image_xor_key = raw_xor
        elif isinstance(raw_xor, str) and raw_xor.strip():
            try:
                image_xor_key = parse_image_xor_key(raw_xor.strip())
            except RuntimeError as exc:
                raise V2Error("config_invalid", "invalid image_xor_key in keys.json") from exc

        raw_sticker = meta_section.get("sticker_key")
        if isinstance(raw_sticker, str) and raw_sticker.strip():
            cleaned = raw_sticker.strip()
            if re.fullmatch(r"[0-9a-fA-F]{32}", cleaned):
                sticker_key = bytes.fromhex(cleaned)
            else:
                sticker_key = (
                    cleaned.encode("utf-8")[:16] if len(cleaned.encode("utf-8")) == 16 else None
                )

        return cls(
            db_keys=db_keys,
            image_aes_key=image_aes_key,
            image_xor_key=image_xor_key,
            sticker_key=sticker_key,
        )
