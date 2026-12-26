# Sightglass visual sources

Sightglass v2 retains the original two-leaf pearl-glass aperture icon (`mark.svg`) unchanged as its visual anchor, moving both the cover banner and the architecture diagram to a daytime porcelain-paper editorial style (`#FFFDF8` canvas, `#F6F2EA` Steward surface, `#E8F0F3` mist-blue broker surface, `#172334` serif display ink).

- `mark.svg` — Original master artwork (`128 × 128`). Do not alter geometry or enclose in a tile unless a host requires one.
- `banner.svg` / `banner.png` — Editable vector cover (`2172 × 724`, `3:1`) and rendered PNG fallback used by `README.md` and `README.zh-CN.md`.
- `architecture.mmd` / `architecture.svg` — Paired Mermaid topology and hand-authored standalone SVG (`1280 × 860`) showing the single-machine macOS Steward, `query.sock`, private stores, optional source-access lease, Mode B fallback, and four stateless consumers. All connectors stay in dedicated gutters with zero text crossings.
- `visual-tokens.json` — Palette, typography stacks, and asset references.

SVGs contain zero embedded fonts, scripts, raster images, or external fetches. Validate and inspect previews with `validate_svg.py`, `check_readability.py --embed-width 900`, and `render_preview.py` (keep temporary QA PNGs outside Git).

Project-original independent artwork follows [CC BY-NC-SA 4.0](../../LICENSE-DOCUMENTATION.md), subject to [LICENSING.md](../../LICENSING.md) and [NOTICE.md](../../NOTICE.md).
