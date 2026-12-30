"""Private SHA-256 CAS, cold attachment decoding, voice transcription, and sandbox staging."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import zlib
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from sightglass.contracts.errors import SightglassError
from sightglass.resources.processors import (
    DOCX_MIME,
    MAX_SOURCE_BYTES,
    OOXML_MIMES,
    PPTX_MIME,
    WXGF_MIME,
    XLSX_MIME,
    decode_text_with_encoding,
    extract_ooxml_text,
    sniff_mime,
)
from sightglass.resources.v2 import V2_MAGIC, decode_wechat_v2_image
from sightglass.source.macos_wechat.image_index import NativeImageIndex
from sightglass.source.macos_wechat.media_index import NativeVoiceIndex
from sightglass.voice.apple import AppleSpeechHelper, probe_helper
from sightglass.voice.decoder import SilkDecoder

from .config import CallerProfile, V2Home, atomic_write_private
from .engine import RawMessageRecord, V2Engine
from .errors import V2Error
from .parser import ResourceSpec, parse_v2_message

_DEFAULT_VOICE_HELPER = (
    Path.home()
    / "Library"
    / "Application Support"
    / "Sightglass"
    / "voice"
    / "sightglass-transcribe"
)
_PREVIEW_MAX_EDGE = 1280
# Inline previews travel as one JSONL row, so cap the decoded bytes per response.
_INLINE_PREVIEW_MAX_BYTES = 12 * 1024 * 1024
_TEXT_PREVIEW_CHARS = 2000
_SAFE_STAGE_RE = re.compile(r"[^A-Za-z0-9._\-\u4e00-\u9fff]+")


def _safe_stage_name(name: str) -> str:
    cleaned = _SAFE_STAGE_RE.sub("_", name.replace("/", "_").replace("\\", "_")).strip("._")
    # Leave room for the digest prefix and atomic writer's temporary suffix.
    suffix = Path(cleaned).suffix
    if len(suffix) > 16:
        suffix = ""
    stem = cleaned.removesuffix(suffix)[: 100 - len(suffix)]
    stem = stem.encode("utf-8")[: 220 - len(suffix.encode("utf-8"))].decode("utf-8", "ignore")
    return stem + suffix or "resource.bin"


def _ext_for_mime(mime: str, fallback: str | None = None) -> str:
    mapping = {
        "image/png": "png",
        "image/jpeg": "jpg",
        "image/gif": "gif",
        "image/webp": "webp",
        "image/heic": "heic",
        "image/tiff": "tiff",
        "image/bmp": "bmp",
        WXGF_MIME: "wxgf",
        "application/pdf": "pdf",
        DOCX_MIME: "docx",
        XLSX_MIME: "xlsx",
        PPTX_MIME: "pptx",
        "text/plain": "txt",
        "audio/silk": "silk",
    }
    return mapping.get(mime, fallback or "bin")


def _read_regular_nofollow(
    path: Path, max_bytes: int = MAX_SOURCE_BYTES, *, allow_hardlinks: bool = False
) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError as exc:
        raise V2Error("resource_unavailable", "resource file missing on disk") from exc
    except OSError as exc:
        raise V2Error("resource_blocked", f"cannot open resource file: {exc}") from exc
    try:
        meta = os.fstat(fd)
        if not stat.S_ISREG(meta.st_mode) or (meta.st_nlink != 1 and not allow_hardlinks):
            raise V2Error("resource_blocked", "resource must be a single-link regular file")
        if meta.st_size > max_bytes:
            raise V2Error("resource_blocked", "resource exceeds size limit")
        chunks: list[bytes] = []
        total = 0
        while total <= max_bytes:
            chunk = os.read(fd, min(1024 * 1024, max_bytes + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
    finally:
        os.close(fd)
    data = b"".join(chunks)
    if len(data) > max_bytes:
        raise V2Error("resource_blocked", "resource exceeds size limit")
    return data


def _extract_pdf_text_fallback(data: bytes) -> str:
    """Minimal uncompressed PDF text-stream fallback when pdftotext is absent."""
    texts: list[str] = []
    for match in re.finditer(rb"stream\r?\n(.*?)\r?\nendstream", data, re.DOTALL):
        chunk = match.group(1)
        try:
            chunk = zlib.decompress(chunk)
        except zlib.error:
            pass
        for literal in re.findall(rb"\(([^()]*)\)\s*Tj", chunk):
            texts.append(literal.decode("latin-1", errors="replace"))
    return "\n".join(texts).strip()


def _month_for(epoch_seconds: int, tz_name: str) -> str:
    from datetime import UTC, datetime

    return (
        datetime.fromtimestamp(int(epoch_seconds), UTC)
        .astimezone(ZoneInfo(tz_name))
        .strftime("%Y-%m")
    )


class V2ResourceManager:
    """Content-addressed resource store, cold native decoders, and sandbox staging."""

    def __init__(
        self,
        home: V2Home,
        engine: V2Engine,
        *,
        voice_helper_path: Path | None = None,
        voice_locale: str = "en-US",
    ) -> None:
        self.home = home
        self.engine = engine
        env_helper = os.environ.get("SIGHTGLASS_VOICE_HELPER")
        self.voice_helper_path = (
            voice_helper_path
            if voice_helper_path is not None
            else (Path(env_helper) if env_helper else _DEFAULT_VOICE_HELPER)
        )
        self.voice_locale = voice_locale

    @property
    def _account_dir(self) -> Path | None:
        if self.engine.source_root is None:
            return None
        return self.engine.source_root.parent

    def _cas_object_path(self, sha256: str) -> Path:
        return self.home.cas_dir / "sha256" / sha256[:2] / sha256

    def _cas_binding_path(self, key: str) -> Path:
        return self.home.cas_dir / "bindings" / f"{key}.json"

    def _cas_transcript_path(self, key: str) -> Path:
        return self.home.cas_dir / "transcripts" / f"{key}.json"

    def _cas_msg_transcript_path(self, msg_id: str, index: int = 0) -> Path:
        key = hashlib.sha256(f"{msg_id}:{index}:{self.voice_locale}".encode()).hexdigest()
        return self.home.cas_dir / "transcripts" / "by_msg" / f"{key}.json"

    def _dirty_chats_path(self) -> Path:
        return self.home.cas_dir / "transcripts" / ".dirty_chats.json"

    def _mark_chat_dirty(self, chat_id: str) -> None:
        if not chat_id:
            return
        path = self._dirty_chats_path()
        existing: list[str] = []
        if path.is_file() and not path.is_symlink():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    existing = [str(x) for x in loaded if isinstance(x, str) and x]
            except (OSError, ValueError):
                existing = []
        if chat_id not in existing:
            existing.append(chat_id)
            atomic_write_private(
                path,
                json.dumps(existing, ensure_ascii=False).encode("utf-8"),
                0o600,
            )

    def _save_msg_transcript(self, msg_id: str, index: int, transcript: dict[str, Any]) -> None:
        payload = {
            "text": str(transcript.get("text") or ""),
            "locale": str(transcript.get("locale") or self.voice_locale),
            "duration_ms": transcript.get("duration_ms"),
        }
        atomic_write_private(
            self._cas_msg_transcript_path(msg_id, index),
            json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8"),
            0o600,
        )

    def cached_voice_text(self, msg_id: str, index: int = 0) -> str | None:
        """Fast lookup for an already-cached voice transcript without hashing SILK bytes."""
        by_msg = self._cas_msg_transcript_path(msg_id, index)
        if by_msg.is_file() and not by_msg.is_symlink():
            try:
                obj = json.loads(by_msg.read_text(encoding="utf-8"))
                if isinstance(obj, dict) and isinstance(obj.get("text"), str):
                    return obj["text"]
            except (OSError, ValueError):
                pass
        key = hashlib.sha256(f"{msg_id}:{index}".encode()).hexdigest()
        binding_path = self._cas_binding_path(key)
        if not binding_path.is_file() or binding_path.is_symlink():
            return None
        try:
            binding = json.loads(binding_path.read_text(encoding="utf-8"))
            sha = str(binding.get("sha256") or "")
        except (OSError, ValueError):
            return None
        if len(sha) != 64:
            return None
        recipe_key = hashlib.sha256(f"v2.voice.v1:{sha}:{self.voice_locale}".encode()).hexdigest()
        cache_path = self._cas_transcript_path(recipe_key)
        if not cache_path.is_file() or cache_path.is_symlink():
            return None
        try:
            transcript = json.loads(cache_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if not isinstance(transcript, dict) or not isinstance(transcript.get("text"), str):
            return None
        try:
            self._save_msg_transcript(msg_id, index, transcript)
        except OSError:
            pass
        return transcript["text"]

    def hydrate_voice_rows(
        self,
        rows: list[dict[str, Any]],
        profile: CallerProfile,
        *,
        transcribe: bool = False,
        max_transcribe: int = 10,
    ) -> list[dict[str, Any]]:
        """Attach cached voice transcripts onto read rows, optionally transcribing uncached ones."""
        warnings: list[dict[str, Any]] = []
        transcribed_now = 0
        limit_warned = False
        for row in rows:
            if row.get("kind") != "voice":
                continue
            msg_id = str(row.get("msg_id") or "")
            if not msg_id:
                continue
            cached = self.cached_voice_text(msg_id, 0)
            if cached is not None:
                row["text"] = cached
                row["derived"] = True
                continue
            if not transcribe:
                continue
            if transcribed_now >= max_transcribe:
                if not limit_warned:
                    warnings.append(
                        {
                            "warning": "voice_transcribe_limit_reached",
                            "message": (
                                f"transcribed first {max_transcribe} voice messages; "
                                "pass around/limit for remaining"
                            ),
                        }
                    )
                    limit_warned = True
                continue
            transcribed_now += 1
            try:
                res, _ = self.resource(msg_id, profile, index=0, view="text")
                row["text"] = str(res.get("text") or "")
                row["derived"] = True
            except V2Error as exc:
                warnings.append(
                    {
                        "warning": "voice_transcribe_failed",
                        "message": exc.message,
                        "msg_id": msg_id,
                        "code": exc.code,
                    }
                )
        return warnings

    def prune_cas(
        self,
        *,
        max_bytes: int | None = 512 * 1024 * 1024,
        max_age_days: float | None = 30.0,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Evict old/oversized CAS blobs and orphan bindings while preserving voice transcripts."""
        sha_dir = self.home.cas_dir / "sha256"
        bindings_dir = self.home.cas_dir / "bindings"
        transcripts_dir = self.home.cas_dir / "transcripts"
        now = time.time()
        age_cutoff = (
            now - float(max_age_days) * 86400.0
            if max_age_days is not None and max_age_days > 0
            else None
        )

        objects: list[tuple[float, int, str, Path]] = []
        if sha_dir.is_dir():
            for item in sha_dir.rglob("*"):
                if item.is_symlink() or not item.is_file():
                    continue
                try:
                    meta = item.lstat()
                except OSError:
                    continue
                objects.append((meta.st_mtime, int(meta.st_size), item.name, item))

        to_remove: list[tuple[float, int, str, Path]] = []
        keep: list[tuple[float, int, str, Path]] = []
        for entry in objects:
            mtime = entry[0]
            if age_cutoff is not None and mtime < age_cutoff:
                to_remove.append(entry)
            else:
                keep.append(entry)

        keep.sort(key=lambda item: (item[0], item[2]))
        remaining_bytes = sum(item[1] for item in keep)
        if max_bytes is not None and max_bytes >= 0:
            still_keep: list[tuple[float, int, str, Path]] = []
            for entry in keep:
                if remaining_bytes > max_bytes:
                    to_remove.append(entry)
                    remaining_bytes -= entry[1]
                else:
                    still_keep.append(entry)
            keep = still_keep

        removed_shas = {item[2] for item in to_remove}
        freed_bytes = sum(item[1] for item in to_remove)
        if not dry_run:
            for _, _, _, path in to_remove:
                try:
                    path.unlink()
                except OSError:
                    pass

        removed_bindings = 0
        if bindings_dir.is_dir():
            for bpath in bindings_dir.glob("*.json"):
                if bpath.is_symlink() or not bpath.is_file():
                    continue
                orphan = False
                try:
                    meta_obj = json.loads(bpath.read_text(encoding="utf-8"))
                    sha = str(meta_obj.get("sha256") or "") if isinstance(meta_obj, dict) else ""
                except (OSError, ValueError):
                    sha = ""
                    orphan = True
                if not orphan:
                    if len(sha) != 64:
                        orphan = True
                    elif dry_run:
                        orphan = sha in removed_shas or not self._cas_object_path(sha).is_file()
                    else:
                        orphan = not self._cas_object_path(sha).is_file()
                if orphan:
                    removed_bindings += 1
                    if not dry_run:
                        try:
                            bpath.unlink()
                        except OSError:
                            pass

        transcripts_preserved = 0
        if transcripts_dir.is_dir():
            for tpath in transcripts_dir.rglob("*.json"):
                if tpath.is_symlink() or not tpath.is_file() or tpath.name.startswith("."):
                    continue
                transcripts_preserved += 1

        return {
            "removed_objects": len(to_remove),
            "removed_bindings": removed_bindings,
            "freed_bytes": freed_bytes,
            "remaining_objects": len(keep),
            "remaining_bytes": remaining_bytes,
            "transcripts_preserved": transcripts_preserved,
            "dry_run": dry_run,
        }

    def _store_cas(self, data: bytes) -> tuple[str, Path, bool]:
        digest = hashlib.sha256(data).hexdigest()
        obj_path = self._cas_object_path(digest)
        if obj_path.is_file() and not obj_path.is_symlink():
            if hashlib.sha256(obj_path.read_bytes()).hexdigest() == digest:
                return digest, obj_path, True
        obj_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(obj_path.parent, 0o700)
        atomic_write_private(obj_path, data, 0o600)
        return digest, obj_path, False

    def _read_binding(self, msg_id: str, index: int) -> dict[str, Any] | None:
        key = hashlib.sha256(f"{msg_id}:{index}".encode()).hexdigest()
        path = self._cas_binding_path(key)
        if not path.is_file() or path.is_symlink():
            return None
        try:
            binding = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        sha = str(binding.get("sha256") or "")
        obj = self._cas_object_path(sha)
        if len(sha) == 64 and obj.is_file() and not obj.is_symlink():
            if hashlib.sha256(obj.read_bytes()).hexdigest() == sha:
                return binding
        return None

    def _write_binding(self, msg_id: str, index: int, record: dict[str, Any]) -> None:
        key = hashlib.sha256(f"{msg_id}:{index}".encode()).hexdigest()
        atomic_write_private(
            self._cas_binding_path(key),
            json.dumps(record, ensure_ascii=False, sort_keys=True).encode("utf-8"),
            0o600,
        )

    def _validate_stage_dir(self, stage_dir: str) -> Path:
        raw = Path(stage_dir).expanduser()
        if not raw.is_absolute():
            raise V2Error("stage_dir_invalid", "--stage-dir must be an absolute path")
        try:
            meta = raw.lstat()
            resolved = raw.resolve(strict=True)
        except OSError as exc:
            raise V2Error("stage_dir_invalid", f"stage directory unavailable: {stage_dir}") from exc
        if stat.S_ISLNK(meta.st_mode) or not stat.S_ISDIR(meta.st_mode):
            raise V2Error("stage_dir_invalid", "--stage-dir must be a real directory")
        if meta.st_uid != os.geteuid():
            raise V2Error("stage_dir_invalid", "--stage-dir must be owned by current user")
        forbidden: list[Path] = [self.home.root.resolve()]
        if self.engine.source_root is not None:
            forbidden.append(self.engine.source_root.resolve())
            forbidden.append(self.engine.source_root.parent.resolve())
        for root in forbidden:
            if resolved == root or root in resolved.parents:
                raise V2Error(
                    "stage_dir_invalid",
                    "--stage-dir cannot be inside ~/.sightglass or the WeChat account directory",
                )
        return resolved

    def _stage_file(self, src_path: Path, stage_dir: Path, filename: str, sha256: str) -> Path:
        target = stage_dir / f"{sha256[:12]}_{_safe_stage_name(filename)}"
        if target.exists() and not target.is_symlink():
            if hashlib.sha256(target.read_bytes()).hexdigest() == sha256:
                return target
        if sys.platform == "darwin":
            tmp = stage_dir / f".stage.{os.getpid()}.{sha256[:8]}"
            proc = subprocess.run(
                ["/bin/cp", "-c", str(src_path), str(tmp)], capture_output=True, check=False
            )
            if proc.returncode == 0 and tmp.is_file():
                os.chmod(tmp, 0o400)
                os.replace(tmp, target)
                return target
            try:
                tmp.unlink()
            except OSError:
                pass
        atomic_write_private(target, src_path.read_bytes(), 0o400)
        return target

    @contextmanager
    def _open_aux(self, relative: str):
        with self.engine.open_shard(relative) as conn:
            yield conn

    def _resolve_file_bytes(self, rec: RawMessageRecord, spec: ResourceSpec) -> tuple[bytes, str]:
        if self._account_dir is None or not spec.filename:
            raise V2Error(
                "resource_unavailable", "file resource unavailable (no source_root or filename)"
            )
        month = _month_for(rec.create_time, self.engine.timezone)
        folder = self._account_dir / "msg" / "file" / month
        if not folder.is_dir() or folder.is_symlink():
            raise V2Error("resource_unavailable", f"file store missing for {month}")
        suffix = Path(spec.filename).suffix
        stem = spec.filename[: -len(suffix)] if suffix else spec.filename
        # WeChat 4.x stores duplicates as `name(1).pdf`; older builds used `name (1).pdf`.
        numbered = re.compile(rf"^{re.escape(stem)} ?\(([1-9]\d*)\){re.escape(suffix)}$")
        candidates: list[Path] = []
        for entry in sorted(folder.iterdir()):
            if entry.name == spec.filename or numbered.fullmatch(entry.name):
                candidates.append(entry)
        if not candidates:
            raise V2Error("resource_unavailable", f"file not found on disk: {spec.filename}")
        for cand in candidates:
            # WeChat 4.x hard-links repeated downloads; the declared size and MD5 still apply.
            data = _read_regular_nofollow(cand, allow_hardlinks=True)
            if spec.declared_size is not None and len(data) != spec.declared_size:
                continue
            if spec.declared_hash is not None:
                algo = hashlib.md5 if len(spec.declared_hash) == 32 else hashlib.sha256
                if algo(data).hexdigest() != spec.declared_hash:
                    continue
            return data, spec.filename
        raise V2Error("resource_blocked", "candidate file failed declared size/hash verification")

    def _decode_image_payload(self, raw: bytes) -> bytes:
        if not raw.startswith(V2_MAGIC):
            return raw
        key = self.engine.keys.image_aes_key
        if key is None:
            raise V2Error(
                "resource_unavailable",
                "image_aes_key missing for V2 .dat payload",
                details={"reason": "image_key_missing"},
            )
        try:
            return decode_wechat_v2_image(raw, key, xor_key=self.engine.keys.image_xor_key)
        except SightglassError as exc:
            raise V2Error(
                "resource_decode_failed",
                f"V2 image decode failed: {exc.code.value}",
                details=exc.details,
            ) from exc

    def _resolve_image_bytes(
        self, rec: RawMessageRecord, spec: ResourceSpec
    ) -> tuple[bytes, str, bool]:
        """Return decoded image bytes, a filename, and whether only a thumbnail was on disk."""
        if self._account_dir is None:
            raise V2Error("resource_unavailable", "image resource unavailable (no source_root)")
        month = _month_for(rec.create_time, self.engine.timezone)
        aux = set(self.engine.auxiliary_shards())
        entry = None
        if {"message/message_resource.db", "hardlink/hardlink.db"} & aux:
            index = NativeImageIndex(self._open_aux)
            entry = index.entry_for(
                conversation_source_id=rec.chat_username,
                local_id=rec.local_id,
                month=month,
                xml_digest=spec.declared_hash,
            )
        # (path, is_thumbnail). WeChat keeps only `_t.dat` until an image is opened.
        candidates: list[tuple[Path, bool]] = []
        if entry is not None:
            base_dir = self._account_dir.joinpath(*entry.directory)
            for ext in ("_h.dat", ".dat", "_t.dat", "_M.dat"):
                candidates.append((base_dir / f"{entry.stem}{ext}", ext == "_t.dat"))
        if spec.declared_hash:
            chat_md5 = hashlib.md5(rec.chat_username.encode("utf-8")).hexdigest()
            base_dir = self._account_dir / "msg" / "attach" / chat_md5 / month / "Img"
            for ext in ("_h.dat", ".dat", "_t.dat"):
                candidates.append((base_dir / f"{spec.declared_hash}{ext}", ext == "_t.dat"))
        if rec.local_id > 0:
            chat_md5 = hashlib.md5(rec.chat_username.encode("utf-8")).hexdigest()
            candidates.append(
                (
                    self._account_dir
                    / "cache"
                    / month
                    / "Message"
                    / chat_md5
                    / "Thumb"
                    / f"{rec.local_id}_{rec.create_time}_thumb.jpg",
                    True,
                )
            )
        # Prefer any full-size copy over a thumbnail; the sort keeps native order otherwise.
        candidates.sort(key=lambda item: item[1])
        last_err: V2Error | None = None
        for path, thumbnail in candidates:
            if not path.is_file() or path.is_symlink():
                continue
            try:
                # WeChat deduplicates identical images with hard links (`hardlink.db`).
                raw = _read_regular_nofollow(path, allow_hardlinks=True)
                decoded = self._decode_image_payload(raw)
                mime = sniff_mime(decoded)
                ext = _ext_for_mime(mime, "img")
                return decoded, f"image_{rec.local_id or rec.rowid}.{ext}", thumbnail
            except V2Error as exc:
                last_err = exc
        if last_err is not None:
            raise last_err
        raise V2Error("resource_unavailable", "image payload not found on disk")

    def _resolve_voice_bytes(self, rec: RawMessageRecord) -> tuple[bytes, str]:
        if self._account_dir is None:
            raise V2Error("resource_unavailable", "voice source unavailable (no source_root)")
        media_dbs = tuple(
            sorted(s for s in self.engine.auxiliary_shards() if s.startswith("message/media_"))
        )
        index = NativeVoiceIndex(
            self._account_dir / "db_storage",
            databases=media_dbs,
            open_database=self._open_aux,
        )
        resolution = index.resolve(
            conversation_source_id=rec.chat_username,
            local_id=rec.local_id,
            server_id=rec.server_id,
            create_time=rec.create_time,
        )
        if resolution.entry is None:
            raise V2Error(
                "resource_unavailable",
                f"voice payload unavailable ({resolution.availability})",
                details={"availability": resolution.availability},
            )
        try:
            data = index.read(resolution.entry, max_bytes=4 * 1024 * 1024)
        except SightglassError as exc:
            raise V2Error("resource_unavailable", f"voice read failed: {exc.code.value}") from exc
        return data, f"voice_{rec.local_id or rec.rowid}.silk"

    def _materialize(self, rec: RawMessageRecord, spec: ResourceSpec) -> dict[str, Any]:
        warm = self._read_binding(rec.msg_id, spec.index)
        # Cached thumbnails are rechecked, so a full image downloaded later replaces them.
        if warm is not None and (spec.kind != "image" or warm.get("variant") == "full"):
            return {**warm, "cached": True}
        variant: str | None = None
        if spec.kind == "file":
            data, filename = self._resolve_file_bytes(rec, spec)
        elif spec.kind == "image":
            try:
                data, filename, thumbnail = self._resolve_image_bytes(rec, spec)
            except V2Error:
                if warm is None:
                    raise
                return {**warm, "cached": True}
            variant = "thumbnail" if thumbnail else "full"
        elif spec.kind == "voice":
            data, filename = self._resolve_voice_bytes(rec)
        else:
            raise V2Error("resource_unavailable", f"unsupported cold resource kind: {spec.kind}")
        sha, obj_path, obj_existed = self._store_cas(data)
        mime = sniff_mime(data)
        record = {
            "msg_id": rec.msg_id,
            "index": spec.index,
            "kind": spec.kind,
            "sha256": sha,
            "mime": mime,
            "byte_size": len(data),
            "filename": filename,
            "cas_path": str(obj_path),
            "cached": obj_existed,
        }
        if variant is not None:
            record["variant"] = variant
        self._write_binding(
            rec.msg_id, spec.index, {k: v for k, v in record.items() if k != "cached"}
        )
        return record

    def _transcribe_voice(self, silk_bytes: bytes, silk_sha: str) -> dict[str, Any]:
        recipe_key = hashlib.sha256(
            f"v2.voice.v1:{silk_sha}:{self.voice_locale}".encode()
        ).hexdigest()
        cache_path = self._cas_transcript_path(recipe_key)
        if cache_path.is_file() and not cache_path.is_symlink():
            try:
                cached = json.loads(cache_path.read_text(encoding="utf-8"))
                return {**cached, "cached": True}
            except (OSError, ValueError):
                pass
        decoder = SilkDecoder()
        if not decoder.available():
            raise V2Error("resource_unavailable", "SILK decoder (pysilk) is not installed")
        readiness = probe_helper(self.voice_helper_path)
        if readiness.blocked_reason is not None:
            raise V2Error(
                "resource_unavailable",
                f"SpeechAnalyzer helper unavailable: {readiness.blocked_reason}",
                details={"reason": readiness.blocked_reason},
            )
        with tempfile.TemporaryDirectory(prefix="sightglass-v2-voice-") as work:
            work_dir = Path(work)
            os.chmod(work_dir, 0o700)
            silk_path = work_dir / "input.silk"
            pcm_path = work_dir / "output.pcm"
            silk_path.write_bytes(silk_bytes)
            os.chmod(silk_path, 0o600)
            try:
                decoded = decoder.decode(silk_path, pcm_path)
                helper = AppleSpeechHelper(self.voice_helper_path, locale=self.voice_locale)
                transcript = helper.transcribe_pcm(pcm_path)
            except SightglassError as exc:
                raise V2Error(
                    "resource_decode_failed",
                    f"voice transcription failed: {exc.details.get('reason') or exc.code.value}",
                    details=exc.details,
                ) from exc
        payload = {
            "text": transcript.text,
            "locale": transcript.locale,
            "duration_ms": decoded.duration_ms,
            "derived": True,
            "provenance": transcript.provenance(),
        }
        atomic_write_private(
            cache_path,
            json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8"),
            0o600,
        )
        return {**payload, "cached": False}

    def _build_image_preview(self, src_path: Path, sha: str, mime: str) -> tuple[Path, str, str]:
        preview_key = hashlib.sha256(f"preview:img:{sha}:{_PREVIEW_MAX_EDGE}".encode()).hexdigest()
        binding = self._cas_binding_path(preview_key)
        if binding.is_file():
            try:
                meta = json.loads(binding.read_text(encoding="utf-8"))
                p = self._cas_object_path(str(meta["sha256"]))
                if p.is_file():
                    return p, str(meta["sha256"]), str(meta["mime"])
            except (OSError, ValueError, KeyError):
                pass
        with tempfile.TemporaryDirectory(prefix="sightglass-v2-prev-") as work:
            work_dir = Path(work)
            os.chmod(work_dir, 0o700)
            if sys.platform == "darwin" and shutil.which("sips"):
                out_path = work_dir / "preview.png"
                proc = subprocess.run(
                    ["sips", "-g", "pixelWidth", "-g", "pixelHeight", str(src_path)],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                widths = re.findall(r"pixelWidth:\s*(\d+)", proc.stdout)
                heights = re.findall(r"pixelHeight:\s*(\d+)", proc.stdout)
                max_dim = max(int(widths[0]), int(heights[0])) if widths and heights else 0
                if max_dim and max_dim <= _PREVIEW_MAX_EDGE:
                    return src_path, sha, mime
                res = subprocess.run(
                    [
                        "sips",
                        "-s",
                        "format",
                        "png",
                        "-Z",
                        str(_PREVIEW_MAX_EDGE),
                        str(src_path),
                        "--out",
                        str(out_path),
                    ],
                    capture_output=True,
                    check=False,
                )
                if res.returncode == 0 and out_path.is_file():
                    p_sha, p_obj, _ = self._store_cas(out_path.read_bytes())
                    atomic_write_private(
                        binding,
                        json.dumps({"sha256": p_sha, "mime": "image/png"}).encode("utf-8"),
                        0o600,
                    )
                    return p_obj, p_sha, "image/png"
        return src_path, sha, mime

    def _build_pdf_preview(self, src_path: Path, sha: str) -> tuple[Path, str, str]:
        preview_key = hashlib.sha256(f"preview:pdf:{sha}:{_PREVIEW_MAX_EDGE}".encode()).hexdigest()
        binding = self._cas_binding_path(preview_key)
        if binding.is_file():
            try:
                meta = json.loads(binding.read_text(encoding="utf-8"))
                p = self._cas_object_path(str(meta["sha256"]))
                if p.is_file():
                    return p, str(meta["sha256"]), "image/png"
            except (OSError, ValueError, KeyError):
                pass
        with tempfile.TemporaryDirectory(prefix="sightglass-v2-pdfprev-") as work:
            work_dir = Path(work)
            os.chmod(work_dir, 0o700)
            out_prefix = work_dir / "page"
            if shutil.which("pdftoppm"):
                res = subprocess.run(
                    [
                        "pdftoppm",
                        "-png",
                        "-f",
                        "1",
                        "-l",
                        "1",
                        "-scale-to",
                        str(_PREVIEW_MAX_EDGE),
                        str(src_path),
                        str(out_prefix),
                    ],
                    capture_output=True,
                    check=False,
                )
                rendered = sorted(work_dir.glob("page*.png"))
                if res.returncode == 0 and rendered:
                    p_sha, p_obj, _ = self._store_cas(rendered[0].read_bytes())
                    atomic_write_private(
                        binding,
                        json.dumps({"sha256": p_sha, "mime": "image/png"}).encode("utf-8"),
                        0o600,
                    )
                    return p_obj, p_sha, "image/png"
            if sys.platform == "darwin" and shutil.which("sips"):
                out_path = work_dir / "page.png"
                res = subprocess.run(
                    [
                        "sips",
                        "-s",
                        "format",
                        "png",
                        "-Z",
                        str(_PREVIEW_MAX_EDGE),
                        str(src_path),
                        "--out",
                        str(out_path),
                    ],
                    capture_output=True,
                    check=False,
                )
                if res.returncode == 0 and out_path.is_file():
                    p_sha, p_obj, _ = self._store_cas(out_path.read_bytes())
                    atomic_write_private(
                        binding,
                        json.dumps({"sha256": p_sha, "mime": "image/png"}).encode("utf-8"),
                        0o600,
                    )
                    return p_obj, p_sha, "image/png"
        raise V2Error("resource_unavailable", "no PDF preview renderer available")

    def _deliver_preview(
        self,
        payload: dict[str, Any],
        src_path: Path,
        *,
        filename: str,
        sha256: str,
        stage_dir: Path | None,
        inline: bool,
    ) -> dict[str, Any]:
        if inline:
            data = _read_regular_nofollow(src_path, max_bytes=_INLINE_PREVIEW_MAX_BYTES)
            return {
                **payload,
                "byte_size": len(data),
                "data_base64": base64.b64encode(data).decode("ascii"),
            }
        delivered = (
            self._stage_file(src_path, stage_dir, filename, sha256)
            if stage_dir is not None
            else src_path
        )
        return {**payload, "path": str(delivered)}

    def resource(
        self,
        msg_id: str,
        profile: CallerProfile,
        *,
        index: int = 0,
        view: str = "meta",
        stage_dir: str | None = None,
        inline: bool = False,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if view not in {"meta", "path", "text", "preview"}:
            raise V2Error("invalid_argument", f"invalid resource view: {view}")
        if index < 0:
            raise V2Error("invalid_argument", "resource index must be >= 0")
        if inline and view != "preview":
            raise V2Error("invalid_argument", "--inline requires --view preview")
        if inline and stage_dir:
            raise V2Error("invalid_argument", "--inline cannot be combined with --stage-dir")
        validated_stage = self._validate_stage_dir(stage_dir) if stage_dir else None
        rec, warnings = self.engine.locate_message_raw(msg_id, profile)
        parsed = parse_v2_message(
            chat_username=rec.chat_username,
            is_group=rec.is_group,
            sender_id=rec.sender_id,
            local_type=rec.local_type,
            raw_content=rec.raw_content,
            content_type=rec.content_type,
            raw_urls=False,
        )
        matching = [r for r in parsed.resources if r.index == index]
        if not matching:
            raise V2Error("resource_not_found", f"resource index {index} not found on {msg_id}")
        spec = matching[0]

        if view == "meta":
            warm = self._read_binding(rec.msg_id, spec.index)
            payload: dict[str, Any] = {
                "msg_id": rec.msg_id,
                **spec.as_public_dict(),
                "view": "meta",
                "cached": warm is not None,
            }
            if warm is not None:
                payload["sha256"] = warm["sha256"]
                payload["mime"] = warm["mime"]
                payload["byte_size"] = warm["byte_size"]
                if "variant" in warm:
                    payload["variant"] = warm["variant"]
            return payload, warnings

        mat = self._materialize(rec, spec)
        cas_path = Path(str(mat["cas_path"]))
        sha = str(mat["sha256"])
        mime = str(mat["mime"])
        filename = str(mat["filename"])
        variant = {"variant": mat["variant"]} if "variant" in mat else {}

        if view == "path":
            if spec.kind == "image" and filename.endswith(".img"):
                filename = f"{Path(filename).stem}.{_ext_for_mime(mime, 'img')}"
            delivered = (
                self._stage_file(cas_path, validated_stage, filename, sha)
                if validated_stage is not None
                else cas_path
            )
            return {
                "msg_id": rec.msg_id,
                "index": spec.index,
                "kind": spec.kind,
                "view": "path",
                "sha256": sha,
                "mime": mime,
                "byte_size": mat["byte_size"],
                "cached": mat["cached"],
                **variant,
                "path": str(delivered),
            }, warnings

        if view == "text":
            if spec.kind == "voice":
                transcript = self._transcribe_voice(cas_path.read_bytes(), sha)
                self._save_msg_transcript(rec.msg_id, spec.index, transcript)
                if not transcript["cached"]:
                    self._mark_chat_dirty(rec.chat_id)
                out: dict[str, Any] = {
                    "msg_id": rec.msg_id,
                    "index": spec.index,
                    "kind": "voice",
                    "view": "text",
                    "derived": True,
                    "text": transcript["text"],
                    "locale": transcript["locale"],
                    "duration_ms": transcript["duration_ms"],
                    "cached": transcript["cached"],
                    "provenance": transcript["provenance"],
                }
                if validated_stage is not None:
                    text_bytes = (str(transcript["text"]) + "\n").encode("utf-8")
                    t_sha, t_obj, _ = self._store_cas(text_bytes)
                    staged = self._stage_file(
                        t_obj,
                        validated_stage,
                        f"voice_{rec.local_id or rec.rowid}_transcript.txt",
                        t_sha,
                    )
                    out["path"] = str(staged)
                return out, warnings
            if mime == "application/pdf":
                text = ""
                if shutil.which("pdftotext"):
                    proc = subprocess.run(
                        ["pdftotext", "-q", "-enc", "UTF-8", str(cas_path), "-"],
                        capture_output=True,
                        check=False,
                    )
                    if proc.returncode == 0:
                        text = proc.stdout.decode("utf-8", errors="replace").strip()
                if not text:
                    text = _extract_pdf_text_fallback(cas_path.read_bytes())
                return {
                    "msg_id": rec.msg_id,
                    "index": spec.index,
                    "kind": spec.kind,
                    "view": "text",
                    "mime": mime,
                    "sha256": sha,
                    "cached": mat["cached"],
                    "text": text,
                }, warnings
            if mime in OOXML_MIMES:
                try:
                    text = extract_ooxml_text(cas_path.read_bytes(), mime)
                except SightglassError as exc:
                    raise V2Error(
                        "resource_decode_failed", "Office document text extraction failed"
                    ) from exc
                return {
                    "msg_id": rec.msg_id,
                    "index": spec.index,
                    "kind": spec.kind,
                    "view": "text",
                    "mime": mime,
                    "sha256": sha,
                    "cached": mat["cached"],
                    "text": text,
                }, warnings
            if mime.startswith("text/") or mime in {"application/json", "application/xml"}:
                try:
                    text, encoding = decode_text_with_encoding(cas_path.read_bytes())
                except SightglassError as exc:
                    raise V2Error("resource_decode_failed", "text decode failed") from exc
                return {
                    "msg_id": rec.msg_id,
                    "index": spec.index,
                    "kind": spec.kind,
                    "view": "text",
                    "mime": mime,
                    "encoding": encoding,
                    "sha256": sha,
                    "cached": mat["cached"],
                    "text": text,
                }, warnings
            raise V2Error("resource_view_unsupported", f"text view unsupported for mime {mime}")

        # view == "preview"
        if mime.startswith("image/"):
            p_path, p_sha, p_mime = self._build_image_preview(cas_path, sha, mime)
            return self._deliver_preview(
                {
                    "msg_id": rec.msg_id,
                    "index": spec.index,
                    "kind": spec.kind,
                    "view": "preview",
                    "sha256": p_sha,
                    "mime": p_mime,
                    "cached": mat["cached"],
                    **variant,
                },
                p_path,
                filename=f"preview_{Path(filename).stem}.{_ext_for_mime(p_mime, 'img')}",
                sha256=p_sha,
                stage_dir=validated_stage,
                inline=inline,
            ), warnings
        if mime == "application/pdf":
            p_path, p_sha, p_mime = self._build_pdf_preview(cas_path, sha)
            return self._deliver_preview(
                {
                    "msg_id": rec.msg_id,
                    "index": spec.index,
                    "kind": spec.kind,
                    "view": "preview",
                    "sha256": p_sha,
                    "mime": p_mime,
                    "cached": mat["cached"],
                },
                p_path,
                filename=f"preview_{Path(filename).stem}.png",
                sha256=p_sha,
                stage_dir=validated_stage,
                inline=inline,
            ), warnings
        if mime.startswith("text/") or mime in OOXML_MIMES or spec.kind == "voice":
            if spec.kind == "voice":
                transcript = self._transcribe_voice(cas_path.read_bytes(), sha)
                self._save_msg_transcript(rec.msg_id, spec.index, transcript)
                if not transcript["cached"]:
                    self._mark_chat_dirty(rec.chat_id)
                full_text = str(transcript["text"])
            elif mime in OOXML_MIMES:
                try:
                    full_text = extract_ooxml_text(cas_path.read_bytes(), mime)
                except SightglassError as exc:
                    raise V2Error(
                        "resource_decode_failed", "Office document text extraction failed"
                    ) from exc
            else:
                try:
                    full_text, _ = decode_text_with_encoding(cas_path.read_bytes())
                except SightglassError as exc:
                    raise V2Error("resource_decode_failed", "text decode failed") from exc
            return {
                "msg_id": rec.msg_id,
                "index": spec.index,
                "kind": spec.kind,
                "view": "preview",
                "mime": "text/plain",
                "sha256": sha,
                "cached": mat["cached"],
                "text": full_text[:_TEXT_PREVIEW_CHARS],
                "truncated": len(full_text) > _TEXT_PREVIEW_CHARS,
            }, warnings
        raise V2Error("resource_view_unsupported", f"preview view unsupported for mime {mime}")
