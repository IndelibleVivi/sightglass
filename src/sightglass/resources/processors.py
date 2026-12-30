"""Minimal MIME sniffing and strict text decoding helpers for Sightglass v2."""

from __future__ import annotations

import io
import re
import xml.etree.ElementTree as ET
import zipfile

from sightglass.contracts.errors import ErrorCode, SightglassError

MAX_SOURCE_BYTES = 32 * 1024 * 1024
MAX_IMAGE_PIXELS = 40_000_000
MAX_IMAGE_DIMENSION = 16_384
WXGF_MAGIC = b"wxgf"
WXGF_MIME = "image/x-wechat-wxgf"
DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
PPTX_MIME = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
OOXML_MIMES = frozenset({DOCX_MIME, XLSX_MIME, PPTX_MIME})

_MAX_ZIP_ENTRIES = 2048
_MAX_ZIP_MEMBER_BYTES = 8 * 1024 * 1024
_MAX_ZIP_TOTAL_BYTES = 16 * 1024 * 1024
_MAX_XLSX_COL_GAP = 64
_SLIDE_RE = re.compile(r"^ppt/slides/slide(\d+)\.xml$")
_SHEET_RE = re.compile(r"^xl/worksheets/sheet(\d+)\.xml$")
_CELL_COL_RE = re.compile(r"^([A-Za-z]+)")

_HEIF_BRANDS = {b"heic", b"heix", b"hevc", b"hevx", b"heim", b"heis", b"mif1"}
_MP4_VIDEO_BRANDS = {b"isom", b"iso2", b"mp41", b"mp42", b"avc1", b"dash", b"M4V "}
_MP4_AUDIO_BRANDS = {b"M4A ", b"M4B ", b"M4P "}


def _sniff_zip_mime(data: bytes) -> str:
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            infos = archive.infolist()
            if len(infos) > _MAX_ZIP_ENTRIES:
                return "application/zip"
            names = {info.filename for info in infos}
    except (zipfile.BadZipFile, OSError, ValueError):
        return "application/zip"
    if "word/document.xml" in names:
        return DOCX_MIME
    if "xl/workbook.xml" in names:
        return XLSX_MIME
    if "ppt/presentation.xml" in names:
        return PPTX_MIME
    return "application/zip"


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _read_zip_xml(archive: zipfile.ZipFile, member: str, budget: list[int]) -> ET.Element:
    try:
        info = archive.getinfo(member)
    except KeyError as exc:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED) from exc
    if info.file_size > _MAX_ZIP_MEMBER_BYTES or info.file_size > budget[0]:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED)
    try:
        with archive.open(info, "r") as handle:
            raw = handle.read(min(_MAX_ZIP_MEMBER_BYTES, budget[0]) + 1)
    except (zipfile.BadZipFile, RuntimeError, OSError, ValueError) as exc:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED) from exc
    if len(raw) > _MAX_ZIP_MEMBER_BYTES or len(raw) > budget[0]:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED)
    budget[0] -= len(raw)
    upper = raw.upper()
    if b"<!DOCTYPE" in upper or b"<!ENTITY" in upper:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED)
    try:
        return ET.fromstring(raw)
    except ET.ParseError as exc:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED) from exc


def _extract_docx_paragraph(para: ET.Element) -> str:
    parts: list[str] = []
    for elem in para.iter():
        tag = _local_tag(elem.tag)
        if tag == "t" and elem.text:
            parts.append(elem.text)
        elif tag == "tab":
            parts.append("\t")
        elif tag in {"br", "cr"}:
            parts.append("\n")
    return "".join(parts)


def _extract_docx_text(archive: zipfile.ZipFile, budget: list[int]) -> str:
    root = _read_zip_xml(archive, "word/document.xml", budget)
    body = next((el for el in root if _local_tag(el.tag) == "body"), root)
    lines: list[str] = []
    for child in body:
        tag = _local_tag(child.tag)
        if tag == "p":
            text = _extract_docx_paragraph(child)
            if text.strip():
                lines.append(text)
        elif tag == "tbl":
            for row in child:
                if _local_tag(row.tag) != "tr":
                    continue
                cells: list[str] = []
                for cell in row:
                    if _local_tag(cell.tag) != "tc":
                        continue
                    cell_lines = [
                        _extract_docx_paragraph(p).strip() for p in cell if _local_tag(p.tag) == "p"
                    ]
                    cells.append(" ".join(x for x in cell_lines if x))
                if any(cells):
                    lines.append("\t".join(cells))
    return "\n".join(lines).strip()


def _col_index(ref: str) -> int | None:
    match = _CELL_COL_RE.match(ref)
    if not match:
        return None
    idx = 0
    for ch in match.group(1).upper():
        idx = idx * 26 + (ord(ch) - 64)
    return idx - 1 if idx > 0 else None


def _resolve_xlsx_target(target: str) -> str:
    cleaned = target.replace("\\", "/").lstrip("/")
    if not cleaned.startswith("xl/"):
        cleaned = f"xl/{cleaned}"
    parts: list[str] = []
    for part in cleaned.split("/"):
        if part in {"", "."}:
            continue
        if part == "..":
            if parts:
                parts.pop()
        else:
            parts.append(part)
    return "/".join(parts)


def _extract_xlsx_text(archive: zipfile.ZipFile, names: set[str], budget: list[int]) -> str:
    shared_strings: list[str] = []
    if "xl/sharedStrings.xml" in names:
        ss_root = _read_zip_xml(archive, "xl/sharedStrings.xml", budget)
        for si in ss_root:
            if _local_tag(si.tag) != "si":
                continue
            shared_strings.append(
                "".join(el.text for el in si.iter() if _local_tag(el.tag) == "t" and el.text)
            )
    sheets: list[tuple[str, str]] = []
    rels_map: dict[str, str] = {}
    if "xl/_rels/workbook.xml.rels" in names:
        rels_root = _read_zip_xml(archive, "xl/_rels/workbook.xml.rels", budget)
        for rel in rels_root:
            if _local_tag(rel.tag) == "Relationship":
                rid = rel.attrib.get("Id")
                target = rel.attrib.get("Target")
                if rid and target:
                    resolved = _resolve_xlsx_target(target)
                    if resolved in names:
                        rels_map[rid] = resolved
    wb_root = _read_zip_xml(archive, "xl/workbook.xml", budget)
    for elem in wb_root.iter():
        if _local_tag(elem.tag) != "sheet":
            continue
        name = elem.attrib.get("name") or ""
        rid = next((v for k, v in elem.attrib.items() if _local_tag(k) == "id"), None)
        if rid and rid in rels_map:
            sheets.append((name, rels_map[rid]))
    if not sheets:
        sheet_paths = sorted(
            (n for n in names if _SHEET_RE.fullmatch(n)),
            key=lambda n: int(_SHEET_RE.fullmatch(n).group(1)),  # type: ignore[union-attr]
        )
        sheets = [(n.rsplit("/", 1)[-1].removesuffix(".xml"), n) for n in sheet_paths]

    blocks: list[str] = []
    for sheet_name, sheet_path in sheets:
        sheet_root = _read_zip_xml(archive, sheet_path, budget)
        rows_out: list[str] = []
        for row_el in sheet_root.iter():
            if _local_tag(row_el.tag) != "row":
                continue
            vals: list[str] = []
            for cell in row_el:
                if _local_tag(cell.tag) != "c":
                    continue
                ctype = cell.attrib.get("t", "")
                text = ""
                if ctype == "s":
                    v_el = next((c for c in cell if _local_tag(c.tag) == "v"), None)
                    if v_el is not None and v_el.text:
                        try:
                            s_idx = int(v_el.text.strip())
                            if 0 <= s_idx < len(shared_strings):
                                text = shared_strings[s_idx]
                        except ValueError:
                            text = ""
                elif ctype == "inlineStr":
                    is_el = next((c for c in cell if _local_tag(c.tag) == "is"), None)
                    if is_el is not None:
                        text = "".join(
                            el.text for el in is_el.iter() if _local_tag(el.tag) == "t" and el.text
                        )
                else:
                    v_el = next((c for c in cell if _local_tag(c.tag) == "v"), None)
                    if v_el is not None and v_el.text:
                        text = v_el.text
                col = _col_index(cell.attrib.get("r", ""))
                if col is not None and col > len(vals):
                    vals.extend([""] * min(col - len(vals), _MAX_XLSX_COL_GAP))
                vals.append(text.replace("\r\n", " ").replace("\n", " ").strip())
            if any(vals):
                rows_out.append("\t".join(vals).rstrip("\t"))
        if rows_out:
            if sheet_name:
                blocks.append(f"[Sheet: {sheet_name}]\n" + "\n".join(rows_out))
            else:
                blocks.append("\n".join(rows_out))
    return "\n\n".join(blocks).strip()


def _extract_pptx_text(archive: zipfile.ZipFile, names: set[str], budget: list[int]) -> str:
    slide_paths = sorted(
        (n for n in names if _SLIDE_RE.fullmatch(n)),
        key=lambda n: int(_SLIDE_RE.fullmatch(n).group(1)),  # type: ignore[union-attr]
    )
    blocks: list[str] = []
    for slide_path in slide_paths:
        match = _SLIDE_RE.fullmatch(slide_path)
        assert match is not None
        slide_num = int(match.group(1))
        root = _read_zip_xml(archive, slide_path, budget)
        paras: list[str] = []
        for elem in root.iter():
            if _local_tag(elem.tag) != "p":
                continue
            line = "".join(
                child.text for child in elem.iter() if _local_tag(child.tag) == "t" and child.text
            ).strip()
            if line:
                paras.append(line)
        if paras:
            blocks.append(f"[Slide {slide_num}]\n" + "\n".join(paras))
    return "\n\n".join(blocks).strip()


def extract_ooxml_text(data: bytes, mime: str) -> str:
    """Extract text from .docx/.xlsx/.pptx archives using stdlib only with bounded inflation."""
    if mime not in OOXML_MIMES:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED)
    budget = [_MAX_ZIP_TOTAL_BYTES]
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            infos = archive.infolist()
            if len(infos) > _MAX_ZIP_ENTRIES:
                raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED)
            names = {info.filename for info in infos}
            if mime == DOCX_MIME:
                return _extract_docx_text(archive, budget)
            if mime == XLSX_MIME:
                return _extract_xlsx_text(archive, names, budget)
            return _extract_pptx_text(archive, names, budget)
    except SightglassError:
        raise
    except (zipfile.BadZipFile, OSError, ValueError) as exc:
        raise SightglassError(ErrorCode.RESOURCE_DECODE_FAILED) from exc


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
        return _sniff_zip_mime(data)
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
