"""Minimal MIME sniffing and strict text decoding helpers for Sightglass v2."""

from __future__ import annotations

from sightglass.contracts.errors import ErrorCode, SightglassError

MAX_SOURCE_BYTES = 32 * 1024 * 1024
MAX_IMAGE_PIXELS = 40_000_000
MAX_IMAGE_DIMENSION = 16_384
WXGF_MAGIC = b"wxgf"
WXGF_MIME = "image/x-wechat-wxgf"

_HEIF_BRANDS = {b"heic", b"heix", b"hevc", b"hevx", b"heim", b"heis", b"mif1"}
_MP4_VIDEO_BRANDS = {b"isom", b"iso2", b"mp41", b"mp42", b"avc1", b"dash", b"M4V "}
_MP4_AUDIO_BRANDS = {b"M4A ", b"M4B ", b"M4P "}


def sniff_mime(data: bytes) -> str:
    if data.startswith((b"#!SILK_V3", b"\x02#!SILK_V3")):
        return "audio/silk"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data.startswith((b"II*\x00", b"MM\x00*")):
        return "image/tiff"
    if data.startswith(b"BM"):
        return "image/bmp"
    if len(data) >= 12 and data[4:8] == b"ftyp":
        compatible = [data[i : i + 4] for i in range(16, min(len(data), 64), 4)]
        brands = {data[8:12], *compatible}
        if brands & _HEIF_BRANDS:
            return "image/heic"
        if b"qt  " in brands:
            return "video/quicktime"
        if brands & _MP4_AUDIO_BRANDS:
            return "audio/mp4"
        if brands & _MP4_VIDEO_BRANDS:
            return "video/mp4"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return "audio/wav"
    if data.startswith(b"fLaC"):
        return "audio/flac"
    if data.startswith(b"OggS"):
        return "audio/ogg"
    if data.startswith((b"\xef\xbb\xbf", b"\xff\xfe", b"\xfe\xff")):
        try:
            decode_text(data)
        except SightglassError:
            pass
        else:
            return "text/plain"
    mp3_frame = bool(
        len(data) >= 4
        and data[0] == 0xFF
        and data[1] & 0xE0 == 0xE0
        and (data[1] >> 3) & 0x03 != 0x01
        and (data[1] >> 1) & 0x03 != 0x03
        and (data[2] >> 4) & 0x0F not in {0, 0x0F}
        and (data[2] >> 2) & 0x03 != 0x03
    )
    if data.startswith(b"ID3") or mp3_frame:
        return "audio/mpeg"
    if data.startswith(WXGF_MAGIC):
        return WXGF_MIME
    if data.startswith(b"%PDF-"):
        return "application/pdf"
    if data.startswith(b"PK\x03\x04"):
        return "application/zip"
    try:
        decode_text(data)
    except SightglassError:
        return "application/octet-stream"
    return "text/plain"


def decode_text(data: bytes) -> str:
    text, _encoding = decode_text_with_encoding(data)
    return text


def decode_text_with_encoding(data: bytes) -> tuple[str, str]:
    """Decode accepted local text encodings in deterministic strict order."""
    if data.startswith(b"\xef\xbb\xbf"):
        candidates = [("utf-8-sig", data)]
    elif data.startswith((b"\xff\xfe", b"\xfe\xff")):
        candidates = [("utf-16", data)]
    else:
        candidates = [("utf-8", data), ("gb18030", data)]
    text: str | None = None
    encoding = ""
    for candidate, value in candidates:
        try:
            text = value.decode(candidate)
            encoding = candidate
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED)
    controls = sum(ord(value) < 32 and value not in "\n\r\t\f" for value in text)
    if text and controls / len(text) > 0.01:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED)
    return text.replace("\r\n", "\n").replace("\r", "\n"), encoding
