"""Message content, reply, forwarded record, link, and resource descriptor parser for v2."""

from __future__ import annotations

import hashlib
import html
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from typing import Any

import zstandard

from .ids import encode_msg_id
from .url_redaction import redact_text_urls, redact_url

_MAX_XML_BYTES = 512 * 1024
_MAX_RECORDITEM_BYTES = 256 * 1024
_MAX_FORWARDED_ITEMS = 8
_MAX_FULL_FORWARDED_ITEMS = 64
_MAX_LABEL_CHARS = 120
_MAX_TEXT_CHARS = 240
_MAX_LINK_CHARS = 300
_HEX_DIGEST_RE = re.compile(r"^[0-9a-fA-F]{32}(?:[0-9a-fA-F]{32})?$")
_MEDIA_LABELS = {
    "img": "[image]",
    "videomsg": "[video]",
    "voicemsg": "[voice]",
    "emoji": "[sticker]",
    "location": "[location]",
    "voipmsg": "[call]",
    "voipinvitemsg": "[call]",
}
_NATIVE_ROOT = re.compile(
    r"<(msg|appmsg|sysmsg|sysmsgtemplate|revokemsg|img|videomsg|voicemsg|emoji|location"
    r"|voipmsg|voipinvitemsg)\b",
    re.I,
)
_NATIVE_PREFIX = re.compile(r"[\s\ufeff]*(?:[^\s:<>]+:\s*)?(?:<\?xml[^>]*>\s*)?", re.I)
_MEDIA_ATTRIBUTE = re.compile(r"\b(?:\w*aeskey|cdn\w*url)\s*=", re.I)
_SIMPLE_KINDS = {
    1: "text",
    3: "image",
    34: "voice",
    42: "contact_card",
    43: "video",
    47: "sticker",
    48: "location",
    10000: "system",
    10002: "recalled",
}


def decode_message_content(raw_content: Any, content_type: Any) -> str:
    if int(content_type or 0) == 4 and isinstance(raw_content, (bytes, memoryview)):
        data = bytes(raw_content)
        try:
            # Fresh decompressor per call avoids thread-safety races inside libzstd.
            return zstandard.ZstdDecompressor().decompress(data).decode("utf-8", errors="replace")
        except zstandard.ZstdError:
            return "[消息解压失败]"
    if isinstance(raw_content, memoryview):
        return bytes(raw_content).decode("utf-8", errors="replace")
    if isinstance(raw_content, bytes):
        return raw_content.decode("utf-8", errors="replace")
    return str(raw_content or "")


def base_message_type(local_type: Any) -> int:
    return int(local_type or 0) & 0xFFFFFFFF


def _safe_basename(value: str | None) -> str | None:
    if not value:
        return None
    name = value.replace("\\", "/").rsplit("/", 1)[-1].replace("\x00", "").strip()
    if not name or name in {".", ".."} or len(name.encode("utf-8")) > 255:
        return None
    return name


def _bounded(value: str | None, limit: int) -> str | None:
    if value is None:
        return None
    text = " ".join(str(value).split())
    return text[:limit] if text else None


def _norm_digest(value: str | None) -> str | None:
    text = str(value or "").strip()
    return text.casefold() if _HEX_DIGEST_RE.fullmatch(text) else None


def _parse_int(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        parsed = int(str(value).strip())
    except ValueError:
        return None
    return parsed if 0 <= parsed <= (1 << 63) - 1 else None


def _parse_xml_safe(content: str) -> ET.Element | None:
    encoded = content.encode("utf-8", errors="ignore")
    upper = content.upper()
    if len(encoded) > _MAX_XML_BYTES or "<!DOCTYPE" in upper or "<!ENTITY" in upper:
        return None
    start = _NATIVE_ROOT.search(content)
    if not start:
        return None
    try:
        return ET.fromstring(content[start.start() :])
    except ET.ParseError:
        return None


def _notice_text(root: ET.Element) -> str:
    revoke = root if root.tag == "revokemsg" else root.find(".//revokemsg")
    if revoke is not None or root.get("type") == "revokemsg":
        node = revoke if revoke is not None else root
        return node.findtext("replacemsg") or node.findtext("content") or "[撤回消息]"
    plain = root.findtext(".//plain")
    if plain and plain.strip():
        return plain
    template = root.findtext(".//template")
    if not template:
        return "[系统消息]"
    names = {}
    for link in root.findall(".//link_list/link"):
        nicknames = [n.text for n in link.iter("nickname") if n.text]
        if nicknames:
            names[link.get("name")] = "、".join(nicknames)[:512]
    # Bound substitution even when a template repeats the same long member list.
    return re.sub(r"\$([^$\s]+)\$", lambda m: names.get(m[1], "[成员]"), template, count=64)


def _location_text(root: ET.Element) -> str:
    node = root if root.tag == "location" else root.find(".//location")
    if node is None:
        return ""
    parts: list[str] = []
    for attr in ("poiname", "label"):
        val = _bounded(node.attrib.get(attr), _MAX_LINK_CHARS)
        if val and val != "[位置]" and val not in parts:
            parts.append(val)
    return " · ".join(parts)


def _finder_fields(root: ET.Element) -> tuple[str | None, str | None]:
    nick = _bounded(root.findtext(".//finderFeed/nickname"), _MAX_LABEL_CHARS)
    desc = _bounded(root.findtext(".//finderFeed/desc"), _MAX_LINK_CHARS)
    return nick, desc


def _native_text(content: str, *, system: bool = False, child: ET.Element | None = None) -> str:
    """Read display fields only. A broken native envelope must never fall back to its XML."""
    if child is None:
        decoded = html.unescape(content) if "&lt;" in content and "<" not in content else content
        start = _NATIVE_ROOT.search(decoded)
        if not start:
            return content
        # Ordinary prose can mention a tag such as <img>. Native envelopes may
        # have a sender prefix or XML declaration, including in old index lines.
        if not _NATIVE_PREFIX.fullmatch(decoded, 0, start.start()) and not _MEDIA_ATTRIBUTE.search(
            decoded
        ):
            return content
        content = decoded
        child = _parse_xml_safe(content)
    if child is None:
        if "revokemsg" in content:
            return "[撤回消息]"
        for tag, label in _MEDIA_LABELS.items():
            if f"<{tag}" in content:
                return label
        return "[系统消息]" if system else "[引用消息]"

    fallback = "[系统消息]" if system else "[引用消息]"
    if child.tag in {"sysmsg", "sysmsgtemplate", "revokemsg"}:
        text = _notice_text(child)
    else:
        if child.tag == "msg":
            for element in child:
                if element.tag in _MEDIA_LABELS or element.tag == "appmsg":
                    child = element
                    break
        if child.tag == "location":
            return _location_text(child) or "[location]"
        if child.tag != "appmsg":
            return _MEDIA_LABELS.get(child.tag, fallback)
        text = child.findtext("title") or ""
        if not text.strip():
            nick, desc = _finder_fields(child)
            if nick and desc:
                text = f"{nick}: {desc}"
            else:
                text = desc or nick or fallback
    return fallback if _NATIVE_ROOT.search(text) else text.strip() or fallback


def clean_index_text(rendered: str) -> str:
    """Older dialogue windows can contain raw notices and 120-character quote fragments."""
    if "<" not in rendered and "&lt;" not in rendered:
        return rendered
    lines = []
    for line in rendered.split("\n"):
        prefix, separator, body = line.partition(": ")
        if not separator:
            prefix, body = "", line
        message, arrow, quote = body.partition("↪ ")
        if arrow and not _NATIVE_ROOT.search(message):
            display = message + arrow + _native_text(quote)
        else:
            display = _native_text(body, system=True)
        if display != body:
            line = prefix + separator + redact_text_urls(display)
        lines.append(line)
    return "\n".join(lines)


def _recordinfo_element(root: ET.Element) -> ET.Element | None:
    nested = root.find(".//appmsg//recordinfo")
    if nested is not None:
        if len(ET.tostring(nested, encoding="utf-8")) > _MAX_RECORDITEM_BYTES:
            return None
        return nested
    for elem in root.findall(".//appmsg//recorditem"):
        text = "".join(elem.itertext())
        candidates = [text]
        if "<recordinfo" not in text:
            unescaped = html.unescape(text)
            if unescaped != text:
                candidates.append(unescaped)
        for cand in candidates:
            if "<recordinfo" not in cand:
                continue
            if len(cand.encode("utf-8", errors="ignore")) > _MAX_RECORDITEM_BYTES:
                return None
            upper = cand.upper()
            if "<!DOCTYPE" in upper or "<!ENTITY" in upper:
                return None
            start = cand.find("<recordinfo")
            end = cand.rfind("</recordinfo>")
            snippet = cand[start : end + len("</recordinfo>")] if end >= start else cand[start:]
            try:
                return ET.fromstring(snippet)
            except ET.ParseError:
                continue
    return None


def _forwarded_items(
    root: ET.Element,
    *,
    title: str | None,
    raw_urls: bool,
    max_items: int = _MAX_FORWARDED_ITEMS,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    record = _recordinfo_element(root)
    if record is None:
        return [], {
            "title": _bounded(title, _MAX_LINK_CHARS),
            "total_count": 0,
            "returned_count": 0,
            "truncated": True,
            "parse_state": "unreadable",
        }
    datalist = record.find(".//datalist")
    total_count = _parse_int(datalist.attrib.get("count") if datalist is not None else None) or 0
    cap = max(1, int(max_items))
    items: list[dict[str, Any]] = []
    for dataitem in record.findall(".//dataitem"):
        if len(items) >= cap:
            break
        sender = _bounded(dataitem.findtext("sourcename"), _MAX_LABEL_CHARS)
        sent_at = _bounded(dataitem.findtext("sourcetime"), _MAX_LABEL_CHARS)
        item_title = _bounded(dataitem.findtext("datatitle"), _MAX_TEXT_CHARS)
        item_desc = _bounded(_native_text(dataitem.findtext("datadesc") or ""), _MAX_TEXT_CHARS)
        datafmt = _bounded(dataitem.findtext("datafmt"), 32)
        item_url = (
            dataitem.findtext("dataurl") or dataitem.findtext("weburl") or ""
        ).strip() or None
        datatype = (dataitem.attrib.get("datatype") or "").strip()
        if not any((sender, sent_at, item_title, item_desc, datafmt, item_url)):
            continue
        if item_url:
            kind = "link"
        elif datafmt or datatype == "8":
            kind = "file"
        elif item_title or item_desc:
            kind = "text"
        else:
            kind = "unknown"
        text = item_desc or item_title or ""
        if not raw_urls:
            text = redact_text_urls(text)
        entry: dict[str, Any] = {
            "sender": sender,
            "sent_at_text": sent_at,
            "kind": kind,
            "text": text,
        }
        if item_url:
            info = redact_url(item_url)
            link_obj: dict[str, Any] = {
                "title": _bounded(
                    item_title if raw_urls or not item_title else redact_text_urls(item_title),
                    _MAX_TEXT_CHARS,
                ),
                "host": info["host"],
                "path": info["path"],
                "display_url": info["display_url"],
            }
            if raw_urls:
                link_obj["url"] = item_url
            entry["link"] = link_obj
        items.append(entry)
    return items, {
        "title": _bounded(title, _MAX_LINK_CHARS),
        "total_count": total_count,
        "returned_count": len(items),
        "truncated": len(items) < total_count or total_count == 0,
        "parse_state": "parsed",
    }


def _strip_group_prefix(content: str, sender_id: str | None, is_group: bool) -> str:
    if not is_group or not sender_id or sender_id in {"self", "system", "unresolved"}:
        return content
    prefix = f"{sender_id}:\n"
    if content.startswith(prefix):
        return content[len(prefix) :]
    return content


def _xml_md5(root: ET.Element | None) -> str | None:
    if root is None:
        return None
    for elem in root.iter():
        for name, val in elem.attrib.items():
            if "md5" in name.casefold() or "hash" in name.casefold():
                digest = _norm_digest(val)
                if digest is not None:
                    return digest
        if "md5" in elem.tag.casefold() or "hash" in elem.tag.casefold():
            digest = _norm_digest(elem.text)
            if digest is not None:
                return digest
    return None


@dataclass(frozen=True)
class ResourceSpec:
    index: int
    kind: str
    filename: str | None = None
    ext: str | None = None
    declared_size: int | None = None
    declared_hash: str | None = None
    duration_ms: int | None = None

    def as_public_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"index": self.index, "kind": self.kind}
        if self.filename is not None:
            out["filename"] = self.filename
        if self.ext is not None:
            out["ext"] = self.ext
        if self.declared_size is not None:
            out["size"] = self.declared_size
        if self.duration_ms is not None:
            out["duration_ms"] = self.duration_ms
        return out


@dataclass
class ParsedV2Message:
    kind: str
    text: str
    reply_to: dict[str, Any] | None = None
    link: dict[str, Any] | None = None
    forwarded_items: list[dict[str, Any]] = field(default_factory=list)
    forwarded_meta: dict[str, Any] | None = None
    resources: list[ResourceSpec] = field(default_factory=list)


def parse_v2_message(
    *,
    chat_username: str,
    is_group: bool,
    sender_id: str | None,
    local_type: int,
    raw_content: Any,
    content_type: Any,
    raw_urls: bool,
    max_forwarded_items: int = _MAX_FORWARDED_ITEMS,
) -> ParsedV2Message:
    decoded = decode_message_content(raw_content, content_type)
    content = _strip_group_prefix(decoded, sender_id, is_group)
    msg_type = base_message_type(local_type)

    if msg_type == 1:
        text = content if raw_urls else redact_text_urls(content)
        return ParsedV2Message(kind="text", text=text)

    if msg_type == 3:
        root = _parse_xml_safe(content)
        img_node = root.find(".//img") if root is not None else None
        size = _parse_int(img_node.attrib.get("hdlength")) if img_node is not None else None
        if size is None and img_node is not None:
            size = _parse_int(img_node.attrib.get("length"))
        return ParsedV2Message(
            kind="image",
            text="",
            resources=[
                ResourceSpec(
                    index=0,
                    kind="image",
                    declared_size=size,
                    declared_hash=_xml_md5(root),
                )
            ],
        )

    if msg_type == 34:
        root = _parse_xml_safe(content)
        voice_node = root.find(".//voicemsg") if root is not None else None
        duration_ms = (
            _parse_int(voice_node.attrib.get("voicelength")) if voice_node is not None else None
        )
        return ParsedV2Message(
            kind="voice",
            text="",
            resources=[ResourceSpec(index=0, kind="voice", duration_ms=duration_ms)],
        )

    if msg_type == 43:
        root = _parse_xml_safe(content)
        return ParsedV2Message(
            kind="video",
            text="",
            resources=[ResourceSpec(index=0, kind="video", declared_hash=_xml_md5(root))],
        )

    if msg_type == 47:
        root = _parse_xml_safe(content)
        return ParsedV2Message(
            kind="sticker",
            text="",
            resources=[ResourceSpec(index=0, kind="sticker", declared_hash=_xml_md5(root))],
        )

    if msg_type == 48:
        root = _parse_xml_safe(content)
        loc = _location_text(root) if root is not None else ""
        if not raw_urls and loc:
            loc = redact_text_urls(loc)
        return ParsedV2Message(kind="location", text=loc)

    if msg_type in {42, 66}:
        root = _parse_xml_safe(content)
        card_node = root if (root is not None and root.tag == "msg") else None
        if card_node is None and root is not None:
            card_node = root.find(".//msg") or root
        nick = (
            _bounded(card_node.attrib.get("nickname"), _MAX_LABEL_CHARS)
            if card_node is not None
            else None
        )
        alias = (
            _bounded(card_node.attrib.get("alias"), _MAX_LABEL_CHARS)
            if card_node is not None
            else None
        )
        if nick and alias and nick != alias:
            card_text = f"{nick} ({alias})"
        else:
            card_text = nick or alias or ""
        return ParsedV2Message(kind="contact_card", text=card_text)

    if msg_type == 50:
        # Call records. The bubble text is WeChat's own outcome line, such as a duration,
        # a cancellation or a decline; the message sender is the caller.
        root = _parse_xml_safe(content)
        outcome = None
        if root is not None:
            outcome = root.findtext(".//VoIPBubbleMsg/msg") or root.findtext(".//display_content")
        return ParsedV2Message(kind="call", text=_bounded(outcome, _MAX_LABEL_CHARS) or "")

    if msg_type == 49:
        root = _parse_xml_safe(content)
        if root is None:
            return ParsedV2Message(kind="unknown", text="[暂不支持的消息类型]")
        app_type = _parse_int(root.findtext(".//appmsg/type")) or 0
        title = root.findtext(".//appmsg/title")
        description = root.findtext(".//appmsg/des")
        source_name = root.findtext(".//appmsg/sourcedisplayname")
        url = (root.findtext(".//appmsg/url") or "").strip() or None
        if app_type == 57:
            svrid = (root.findtext(".//refermsg/svrid") or "").strip()
            ref_id = (
                encode_msg_id(chat_username, "s", (int(svrid),))
                if re.fullmatch(r"[1-9][0-9]{0,18}", svrid) and int(svrid) < (1 << 63)
                else None
            )
            quote = root.find(".//refermsg/content")
            quoted_text = ""
            if quote is not None:
                quoted_text = _native_text(quote.text or "", child=quote[0] if len(quote) else None)
            if not raw_urls:
                quoted_text = redact_text_urls(quoted_text)
            text = title or ""
            if not raw_urls:
                text = redact_text_urls(text)
            return ParsedV2Message(
                kind="reply",
                text=text,
                reply_to={
                    "msg_id": ref_id,
                    "sender": _bounded(root.findtext(".//refermsg/displayname"), _MAX_LABEL_CHARS)
                    or "",
                    "text": quoted_text,
                },
            )
        if app_type == 19:
            items, meta = _forwarded_items(
                root, title=title, raw_urls=raw_urls, max_items=max_forwarded_items
            )
            text = _bounded(title, _MAX_LINK_CHARS) or ""
            if not raw_urls:
                text = redact_text_urls(text)
            return ParsedV2Message(
                kind="forwarded_chat",
                text=text,
                forwarded_items=items,
                forwarded_meta=meta,
            )
        if app_type == 24 and _recordinfo_element(root) is not None:
            items, meta = _forwarded_items(
                root, title=title, raw_urls=raw_urls, max_items=max_forwarded_items
            )
            note_title = _bounded(title, _MAX_LINK_CHARS)
            if not note_title:
                joined = " / ".join(str(item.get("text") or "") for item in items[:3])
                note_title = _bounded(joined, _MAX_LINK_CHARS) or ""
            if not raw_urls:
                note_title = redact_text_urls(note_title)
            return ParsedV2Message(
                kind="note",
                text=note_title,
                forwarded_items=items,
                forwarded_meta=meta,
            )
        if app_type in {3, 4, 5, 33, 36, 51, 76, 92}:
            kind = "mini_program" if app_type in {33, 36} else "link"
            finder_nick, finder_desc = (
                _finder_fields(root)
                if (app_type == 51 or root.find(".//finderFeed") is not None)
                else (None, None)
            )
            resolved_title = _bounded(title, _MAX_LINK_CHARS)
            if not resolved_title:
                if finder_nick and finder_desc:
                    resolved_title = f"{finder_nick}: {finder_desc}"
                else:
                    resolved_title = finder_desc or finder_nick
            resolved_desc = _bounded(description, _MAX_LINK_CHARS) or finder_desc
            resolved_source = _bounded(source_name, _MAX_LABEL_CHARS) or finder_nick
            info = redact_url(url or "")
            link_obj: dict[str, Any] = {
                "title": resolved_title,
                "description": (
                    resolved_desc
                    if raw_urls or not resolved_desc
                    else redact_text_urls(resolved_desc)
                ),
                "source_name": resolved_source,
                "scheme": info["scheme"],
                "host": info["host"],
                "path": info["path"],
                "display_url": info["display_url"],
            }
            if raw_urls and url:
                link_obj["url"] = url
            text = resolved_title or ""
            if not raw_urls:
                text = redact_text_urls(text)
            return ParsedV2Message(kind=kind, text=text, link=link_obj)
        if app_type in {6, 74}:
            filename = _safe_basename(title)
            ext = (root.findtext(".//appmsg/appattach/fileext") or "").strip().lstrip(
                "."
            ).casefold() or None
            size = _parse_int(root.findtext(".//appmsg/appattach/totallen"))
            md5 = _norm_digest(root.findtext(".//appmsg/md5")) or _xml_md5(root)
            return ParsedV2Message(
                kind="file",
                text=filename or (title or ""),
                resources=[
                    ResourceSpec(
                        index=0,
                        kind="file",
                        filename=filename,
                        ext=ext,
                        declared_size=size,
                        declared_hash=md5,
                    )
                ],
            )
        if app_type == 2000:
            parts: list[str] = []
            for raw_part in (
                root.findtext(".//wcpayinfo/feedesc"),
                root.findtext(".//wcpayinfo/pay_memo"),
                title,
            ):
                val = _bounded(raw_part, _MAX_LABEL_CHARS)
                if val and val not in parts:
                    parts.append(val)
            text = " · ".join(parts)
            if not raw_urls and text:
                text = redact_text_urls(text)
            return ParsedV2Message(kind="transfer", text=text)
        if app_type in {2001, 2002}:
            text = ""
            for raw_part in (
                root.findtext(".//wcpayinfo/sendertitle"),
                root.findtext(".//wcpayinfo/receivertitle"),
                title,
            ):
                val = _bounded(raw_part, _MAX_LABEL_CHARS)
                if val:
                    text = val
                    break
            if not raw_urls and text:
                text = redact_text_urls(text)
            return ParsedV2Message(kind="red_packet", text=text)
        if app_type == 62:
            raw_pat = (
                root.findtext(".//patmsg/records/record/templatestr")
                or root.findtext(".//patmsg/template")
                or title
            )
            text = _bounded(raw_pat, _MAX_TEXT_CHARS) or "[拍一拍]"
            if _NATIVE_ROOT.search(text):
                text = "[拍一拍]"
            if not raw_urls:
                text = redact_text_urls(text)
            return ParsedV2Message(kind="system", text=text)
        safe_title = _bounded(title, _MAX_LINK_CHARS)
        if safe_title and _NATIVE_ROOT.search(safe_title):
            safe_title = None
        safe_desc = _bounded(description, _MAX_LINK_CHARS)
        if safe_desc and _NATIVE_ROOT.search(safe_desc):
            safe_desc = None
        if safe_title or safe_desc:
            if safe_title and safe_desc and safe_desc != safe_title:
                fallback_text = f"{safe_title} — {safe_desc}"
            else:
                fallback_text = safe_title or safe_desc or ""
            if not raw_urls:
                fallback_text = redact_text_urls(fallback_text)
            return ParsedV2Message(kind="app", text=fallback_text)
        return ParsedV2Message(kind="unknown", text="[暂不支持的消息类型]")

    simple = _SIMPLE_KINDS.get(msg_type)
    if simple is None:
        return ParsedV2Message(kind="unknown", text="[暂不支持的消息类型]")
    if simple in {"system", "recalled"}:
        text = _native_text(content, system=True)
        return ParsedV2Message(kind=simple, text=text if raw_urls else redact_text_urls(text))
    return ParsedV2Message(kind=simple, text="")


def msg_table_name(username: str) -> str:
    return "Msg_" + hashlib.md5(username.encode("utf-8")).hexdigest()
