"""Generate the compact README architecture diagrams as static SVG files.

Each ``*.json`` spec in this directory produces four files in ``docs/images/architecture``:
``<name>-<it|en>-<light|dark>.svg``. The output is deterministic, uses only the Python standard
library and contains no scripts, external fonts or external references.

Usage (from the repository root)::

    python docs/diagrams/generate_architecture_svg.py
"""

from __future__ import annotations

import html
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT_DIR = HERE.parent / "images" / "architecture"
LANGS = ("it", "en")
FONT = "-apple-system,BlinkMacSystemFont,'Segoe UI','Noto Sans',Helvetica,Arial,sans-serif"

# Palettes aligned with GitHub's default light and dark themes.
THEMES = {
    "light": {
        "text": "#1f2328", "sub": "#59636e", "stroke": "#818b98", "node": "#f6f8fa",
        "nodeb": "#d1d9e0", "panel": "#ffffff", "panelb": "#d1d9e0", "ptext": "#59636e",
        "badge": "#0969da", "badget": "#ffffff",
    },
    "dark": {
        "text": "#f0f6fc", "sub": "#9198a1", "stroke": "#7d8590", "node": "#151b23",
        "nodeb": "#3d444d", "panel": "#0d1117", "panelb": "#3d444d", "ptext": "#9198a1",
        "badge": "#4493f8", "badget": "#0d1117",
    },
}


def esc(value: str) -> str:
    return html.escape(value, quote=True)


def localize(value, lang: str) -> str:
    return value[lang] if isinstance(value, dict) else value


def badge(x: float, y: float, label: str, t: dict) -> str:
    return (
        f'<circle cx="{x}" cy="{y}" r="9" fill="{t["badge"]}"/>'
        f'<text x="{x}" y="{y + 4}" text-anchor="middle" font-size="11.5" font-weight="700" '
        f'fill="{t["badget"]}">{esc(label)}</text>'
    )


def render(spec: dict, theme: str, lang: str) -> str:
    t = THEMES[theme]
    width, height = spec["size"]
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img" aria-labelledby="t d" '
        f'font-family="{esc(FONT)}">',
        f'<title id="t">{esc(localize(spec["title"], lang))}</title>'
        f'<desc id="d">{esc(localize(spec["desc"], lang))}</desc>',
        '<defs><marker id="a" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" '
        f'markerHeight="7" orient="auto-start-reverse"><path d="M0,1 L9,5 L0,9 z" '
        f'fill="{t["stroke"]}"/></marker></defs>',
    ]
    for panel in spec["panels"]:
        x, y, w, h = panel["box"]
        label = localize(panel["label"], lang).upper()
        out.append(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="{t["panel"]}" '
            f'stroke="{t["panelb"]}" stroke-width="1.2"/>'
            f'<text x="{x + 10}" y="{y + 16}" font-size="11.5" font-weight="600" '
            f'letter-spacing=".4" fill="{t["ptext"]}">{esc(label)}</text>'
        )
    for edge in spec["edges"]:
        points = " ".join(f"{px},{py}" for px, py in edge["pts"])
        dash = ' stroke-dasharray="5 4"' if edge.get("dashed") else ""
        out.append(
            f'<polyline points="{points}" fill="none" stroke="{t["stroke"]}" stroke-width="1.5"'
            f'{dash} stroke-linejoin="round" marker-end="url(#a)"/>'
        )
    for node in spec["nodes"]:
        x, y, w, h = node["box"]
        dash = ' stroke-dasharray="5 4"' if node.get("dashed") else ""
        out.append(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="7" fill="{t["node"]}" '
            f'stroke="{t["nodeb"]}" stroke-width="1.2"{dash}/>'
        )
        lines = [(localize(node["title"], lang), 16, 600, t["text"])]
        lines += [(localize(s, lang), 13, 400, t["sub"]) for s in node.get("sub", [])]
        first = y + (h - (18 + 16 * (len(lines) - 1))) / 2 + 14
        for i, (text, size, weight, colour) in enumerate(lines):
            ty = first + (0 if i == 0 else 2 + 16 * i)
            out.append(
                f'<text x="{x + w / 2}" y="{ty}" text-anchor="middle" font-size="{size}" '
                f'font-weight="{weight}" fill="{colour}">{esc(text)}</text>'
            )
    for item in spec.get("badges", []):
        out.append(badge(*item["at"], item["n"], t))
    for label in spec.get("labels", []):
        x, y = label["at"]
        out.append(
            f'<text x="{x}" y="{y}" text-anchor="{label.get("anchor", "middle")}" '
            f'font-size="12" font-style="{label.get("style", "normal")}" '
            f'fill="{t["sub"]}">{esc(localize(label["text"], lang))}</text>'
        )
    x, y = spec["legend_at"]
    for item in spec["legend"]:
        if item.get("n"):
            out.append(badge(x + 9, y - 4, item["n"], t))
            x += 24
        else:
            out.append(
                f'<line x1="{x}" y1="{y - 4}" x2="{x + 22}" y2="{y - 4}" '
                f'stroke="{t["stroke"]}" stroke-width="1.5" stroke-dasharray="5 4"/>'
            )
            x += 28
        text = localize(item["text"], lang)
        out.append(f'<text x="{x}" y="{y}" font-size="12" fill="{t["sub"]}">{esc(text)}</text>')
        x += round(len(text) * 6.3) + 20
    out.append("</svg>")
    return "\n".join(out) + "\n"


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for spec_path in sorted(HERE.glob("*.json")):
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        for lang in LANGS:
            for theme in THEMES:
                target = OUT_DIR / f'{spec["name"]}-{lang}-{theme}.svg'
                target.write_text(render(spec, theme, lang), encoding="utf-8", newline="\n")
                print(target.relative_to(HERE.parent.parent))


if __name__ == "__main__":
    main()
