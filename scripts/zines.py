"""Render assets/zines/src/*.svg to assets/zines/*.svg with every text element drawn as paths."""

import sys
from dataclasses import dataclass
from pathlib import Path
from xml.etree import ElementTree

from fontTools.pens.recordingPen import DecomposingRecordingPen
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen
from fontTools.ttLib import TTFont

SVG = "http://www.w3.org/2000/svg"
ROOT = Path(__file__).resolve().parent.parent / "assets" / "zines"
BODY = "PatrickHand-Regular.ttf"
TITLE = "GochiHand-Regular.ttf"
BOLD_STROKE = 0.045


@dataclass(frozen=True)
class Run:
    text: str
    size: float
    fill: str
    bold: bool
    face: str


@dataclass(frozen=True)
class Style:
    size: float
    fill: str
    bold: bool
    face: str

    def merged(self, element: ElementTree.Element) -> "Style":
        return Style(
            size=float(element.get("font-size", self.size)),
            fill=element.get("fill", self.fill),
            bold=self.bold or element.get("font-weight") == "bold",
            face=TITLE if element.get("class") == "t" else self.face,
        )


def tag(name: str) -> str:
    return f"{{{SVG}}}{name}"


def runs(element: ElementTree.Element, style: Style) -> list[Run]:
    own = style.merged(element)
    found = [Run(element.text, own.size, own.fill, own.bold, own.face)] if element.text else []
    for child in element:
        found.extend(runs(child, own))
        if child.tail:
            found.append(Run(child.tail, own.size, own.fill, own.bold, own.face))
    return found


def face_with(char: str, face: str, fonts: dict[str, TTFont]) -> str:
    if ord(char) in fonts[face].getBestCmap():
        return face
    fallback = TITLE if face == BODY else BODY
    if ord(char) in fonts[fallback].getBestCmap():
        return fallback
    raise ValueError(f"no font has {char!r}")


def advance(char: str, face: str, size: float, fonts: dict[str, TTFont]) -> float:
    font = fonts[face]
    glyph = font.getBestCmap()[ord(char)]
    return font["hmtx"][glyph][0] * size / font["head"].unitsPerEm


def width(found: list[Run], fonts: dict[str, TTFont]) -> float:
    return sum(advance(c, face_with(c, r.face, fonts), r.size, fonts) for r in found for c in r.text)


def glyph_id(char: str, face: str, fonts: dict[str, TTFont], defs: ElementTree.Element) -> str:
    name = f"{Path(face).stem}-{ord(char):x}"
    if defs.find(f"{tag('path')}[@id='{name}']") is not None:
        return name
    font = fonts[face]
    glyphs = font.getGlyphSet()
    recording = DecomposingRecordingPen(glyphs)
    glyphs[font.getBestCmap()[ord(char)]].draw(recording)
    pen = SVGPathPen(None, ntos=lambda v: str(round(v)))
    recording.replay(TransformPen(pen, (1, 0, 0, -1, 0, 0)))
    defs.append(ElementTree.Element(tag("path"), {"id": name, "d": pen.getCommands()}))
    return name


def outline(
    found: list[Run], x: float, y: float, fonts: dict[str, TTFont], defs: ElementTree.Element
) -> list[ElementTree.Element]:
    uses = []
    for run in found:
        group = ElementTree.Element(tag("g"), {"fill": run.fill})
        if run.bold:
            group.set("stroke", run.fill)
            group.set("stroke-width", f"{BOLD_STROKE * 1000:.0f}")
        for char in run.text:
            face = face_with(char, run.face, fonts)
            if not char.isspace():
                scale = run.size / fonts[face]["head"].unitsPerEm
                use = ElementTree.Element(
                    tag("use"),
                    {
                        "href": f"#{glyph_id(char, face, fonts, defs)}",
                        "transform": f"translate({x:.1f} {y:.1f}) scale({scale:.5f})",
                    },
                )
                group.append(use)
            x += advance(char, face, run.size, fonts)
        uses.append(group)
    return uses


def render(source: Path, fonts: dict[str, TTFont]) -> str:
    tree = ElementTree.parse(source)
    base = Style(size=16.0, fill="#222", bold=False, face=BODY)
    defs = tree.getroot().find(tag("defs"))
    if defs is None:
        raise ValueError(f"{source.name} has no <defs>")
    for parent in list(tree.getroot().iter()):
        for index, element in enumerate(list(parent)):
            if element.tag != tag("text"):
                continue
            found = runs(element, base)
            x = float(element.get("x", 0))
            y = float(element.get("y", 0))
            anchor = element.get("text-anchor", "start")
            shift = {"start": 0.0, "middle": 0.5, "end": 1.0}[anchor] * width(found, fonts)
            group = ElementTree.Element(tag("g"))
            group.extend(outline(found, x - shift, y, fonts, defs))
            parent.remove(element)
            parent.insert(index, group)
    ElementTree.register_namespace("", SVG)
    return ElementTree.tostring(tree.getroot(), encoding="unicode") + "\n"


def main() -> int:
    fonts = {name: TTFont(ROOT / "fonts" / name) for name in (BODY, TITLE)}
    sources = sorted((ROOT / "src").glob("*.svg"))
    if not sources:
        print("no zine sources found", file=sys.stderr)
        return 1
    for source in sources:
        target = ROOT / source.name
        target.write_text(render(source, fonts))
        print(f"{target.relative_to(ROOT.parent.parent)}  {target.stat().st_size // 1024} KiB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
