"""Local URL redaction helpers; Sightglass never fetches any observed URL."""

from __future__ import annotations

import re
from urllib.parse import urlsplit

_SCHEME_RE = re.compile(r"^[a-z][a-z0-9+.\-]{0,31}$")
_URL_RE = re.compile(r"https?://[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+", re.IGNORECASE)
_TRAILING_PUNCT = ".,;:!?)]}>，。；：！？）》】"


def redact_url(raw_url: str) -> dict[str, str | None]:
    """Strip credentials, port, query, and fragment from one observed URL."""
    text = str(raw_url or "").strip()
    if not text:
        return {
            "scheme": None,
            "host": None,
            "path": None,
            "display_url": None,
            "redacted_url": None,
        }
    try:
        parsed = urlsplit(text)
    except ValueError:
        return {
            "scheme": None,
            "host": None,
            "path": None,
            "display_url": None,
            "redacted_url": None,
        }
    raw_scheme = parsed.scheme.casefold()
    scheme = raw_scheme if _SCHEME_RE.fullmatch(raw_scheme) else None
    host = parsed.hostname.casefold() if parsed.hostname else None
    path = parsed.path or None
    display_url = f"{host}{path or ''}" if host else None
    redacted_url = f"{scheme}://{host}{path or ''}" if scheme and host else display_url
    return {
        "scheme": scheme,
        "host": host,
        "path": path,
        "display_url": display_url,
        "redacted_url": redacted_url,
    }


def _replace_url(match: re.Match[str]) -> str:
    raw = match.group(0)
    suffix = ""
    while raw and raw[-1] in _TRAILING_PUNCT:
        suffix = raw[-1] + suffix
        raw = raw[:-1]
    redacted = redact_url(raw)["redacted_url"]
    if redacted is None:
        return match.group(0)
    return redacted + suffix


def redact_text_urls(text: str) -> str:
    """Replace inline HTTP(S) URLs with credential/port/query/fragment-stripped forms."""
    if "://" not in text:
        return text
    return _URL_RE.sub(_replace_url, text)
