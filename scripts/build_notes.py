"""Render the interview notes in ``notes/src/*.md`` to PDFs in ``notes/``.

The notes are written in a small, predictable Markdown subset so they stay
easy to edit and diff, and are rendered with ReportLab:

    # Title                 cover title (first line of the file)
    _subtitle_              cover subtitle (line directly under the title)
    ## Section              numbered in the table of contents
    ### Sub-section
    #### Group label         small caps-style divider (e.g. question groups)
    paragraphs              consecutive lines are joined
    - bullet / 1. numbered  "  - " (two spaces) nests one level
    | table | rows |        first row is the header; |---| rows are skipped
    > callout               rendered as a highlighted box
    ```code```              monospaced block
    ---                     page break
    **bold**  *italic*  `code`   inline formatting

Usage:
    python scripts/build_notes.py            # build every note
    python scripts/build_notes.py brick-01   # build notes whose name contains this
"""

import re
import sys
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import (
    CondPageBreak,
    KeepTogether,
    ListFlowable,
    ListItem,
    PageBreak,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)
from reportlab.platypus.tableofcontents import TableOfContents

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SOURCE_DIR = PROJECT_ROOT / "notes" / "src"
OUTPUT_DIR = PROJECT_ROOT / "notes"

INK = colors.HexColor("#1F2937")
ACCENT = colors.HexColor("#1D4ED8")
MUTED = colors.HexColor("#6B7280")
CODE_BG = colors.HexColor("#F3F4F6")
CALLOUT_BG = colors.HexColor("#EFF6FF")
RULE = colors.HexColor("#D1D5DB")

PAGE_WIDTH, PAGE_HEIGHT = A4
MARGIN = 18 * mm
CONTENT_WIDTH = PAGE_WIDTH - 2 * MARGIN


def _styles() -> dict[str, ParagraphStyle]:
    base = getSampleStyleSheet()
    body = ParagraphStyle("Body", parent=base["BodyText"], fontName="Helvetica", fontSize=10,
                          leading=14.5, textColor=INK, spaceAfter=6)
    return {
        "body": body,
        "cover_title": ParagraphStyle("CoverTitle", parent=body, fontName="Helvetica-Bold", fontSize=26,
                                      leading=32, alignment=TA_CENTER, textColor=INK, spaceAfter=12),
        "cover_sub": ParagraphStyle("CoverSub", parent=body, fontSize=13, leading=18,
                                    alignment=TA_CENTER, textColor=MUTED),
        "h2": ParagraphStyle("H2", parent=body, fontName="Helvetica-Bold", fontSize=16, leading=20,
                             textColor=ACCENT, spaceBefore=14, spaceAfter=8),
        "h3": ParagraphStyle("H3", parent=body, fontName="Helvetica-Bold", fontSize=11.5, leading=15,
                             textColor=INK, spaceBefore=10, spaceAfter=4),
        "h4": ParagraphStyle("H4", parent=body, fontName="Helvetica-Bold", fontSize=9.5, leading=13,
                             textColor=MUTED, spaceBefore=14, spaceAfter=2),
        "bullet": ParagraphStyle("Bullet", parent=body, spaceAfter=2),
        "cell": ParagraphStyle("Cell", parent=body, fontSize=8.8, leading=11.5, spaceAfter=0),
        "cell_head": ParagraphStyle("CellHead", parent=body, fontName="Helvetica-Bold", fontSize=8.8,
                                    leading=11.5, textColor=colors.white, spaceAfter=0),
        "code": ParagraphStyle("Code", fontName="Courier", fontSize=8.2, leading=10.5, textColor=INK),
        "callout": ParagraphStyle("Callout", parent=body, spaceAfter=0),
        "toc_title": ParagraphStyle("TocTitle", parent=body, fontName="Helvetica-Bold", fontSize=16,
                                    leading=20, textColor=ACCENT, spaceAfter=10),
        "toc_entry": ParagraphStyle("TocEntry", parent=body, fontSize=10.5, leading=16),
    }


def inline(text: str) -> str:
    """Convert inline Markdown to ReportLab's paragraph markup."""
    text = escape(text)
    # Protect code spans so their contents are not treated as bold/italic.
    spans: list[str] = []

    def stash(match: re.Match[str]) -> str:
        spans.append(f'<font face="Courier" color="#B91C1C">{match.group(1)}</font>')
        return f"\x00{len(spans) - 1}\x00"

    text = re.sub(r"`([^`]+)`", stash, text)
    text = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", text)
    text = re.sub(r"(?<![\w*])\*(?!\s)(.+?)(?<!\s)\*(?![\w*])", r"<i>\1</i>", text)
    return re.sub(r"\x00(\d+)\x00", lambda m: spans[int(m.group(1))], text)


class NotesDocument(SimpleDocTemplate):
    """Document template that feeds ``##`` headings into the table of contents."""

    def __init__(self, filename: str, running_title: str, **kwargs) -> None:
        super().__init__(filename, **kwargs)
        self.running_title = running_title

    def afterFlowable(self, flowable) -> None:  # noqa: N802 (ReportLab API name)
        if isinstance(flowable, Paragraph) and flowable.style.name == "H2":
            self.notify("TOCEntry", (0, flowable.getPlainText(), self.page))


def _decorate_page(canvas, doc: NotesDocument) -> None:
    if doc.page == 1:
        return
    canvas.saveState()
    canvas.setStrokeColor(RULE)
    canvas.line(MARGIN, PAGE_HEIGHT - 12 * mm, PAGE_WIDTH - MARGIN, PAGE_HEIGHT - 12 * mm)
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(MUTED)
    canvas.drawString(MARGIN, PAGE_HEIGHT - 10 * mm, doc.running_title)
    canvas.drawRightString(PAGE_WIDTH - MARGIN, 10 * mm, f"Page {doc.page}")
    canvas.restoreState()


class MarkdownRenderer:
    def __init__(self) -> None:
        self.s = _styles()

    def render(self, source: str) -> tuple[str, list]:
        lines = source.splitlines()
        title = lines[0].lstrip("# ").strip()
        subtitle = ""
        start = 1
        if len(lines) > 1 and lines[1].startswith("_") and lines[1].endswith("_"):
            subtitle, start = lines[1].strip("_"), 2

        story: list = [
            Spacer(1, 70 * mm),
            Paragraph(inline(title), self.s["cover_title"]),
            Paragraph(inline(subtitle), self.s["cover_sub"]),
            PageBreak(),
        ]
        toc = TableOfContents()
        toc.levelStyles = [self.s["toc_entry"]]
        toc.dotsMinLevel = 0
        story += [Paragraph("Contents", self.s["toc_title"]), toc, PageBreak()]
        story += self._blocks(lines[start:])
        return title, story

    def _blocks(self, lines: list[str]) -> list:
        story: list = []
        i = 0
        paragraph: list[str] = []

        def flush() -> None:
            if paragraph:
                story.append(Paragraph(inline(" ".join(paragraph)), self.s["body"]))
                paragraph.clear()

        while i < len(lines):
            line = lines[i]
            stripped = line.strip()

            if not stripped:
                flush()
                i += 1
            elif stripped.startswith("```"):
                flush()
                code: list[str] = []
                i += 1
                while i < len(lines) and not lines[i].strip().startswith("```"):
                    code.append(lines[i])
                    i += 1
                i += 1
                story.append(self._code(code))
            elif stripped == "---":
                flush()
                story.append(PageBreak())
                i += 1
            elif stripped.startswith("## "):
                flush()
                story += [CondPageBreak(60 * mm), Paragraph(inline(stripped[3:]), self.s["h2"])]
                i += 1
            elif stripped.startswith("#### "):
                flush()
                label = inline(stripped[5:]).upper()
                story += [CondPageBreak(40 * mm), Paragraph(label, self.s["h4"])]
                i += 1
            elif stripped.startswith("### "):
                flush()
                # Keep a question heading on the same page as its first lines.
                story += [CondPageBreak(30 * mm), Paragraph(inline(stripped[4:]), self.s["h3"])]
                i += 1
            elif stripped.startswith("|"):
                flush()
                rows: list[str] = []
                while i < len(lines) and lines[i].strip().startswith("|"):
                    rows.append(lines[i].strip())
                    i += 1
                story.append(self._table(rows))
            elif stripped.startswith(">"):
                flush()
                quote: list[str] = []
                while i < len(lines) and lines[i].strip().startswith(">"):
                    quote.append(lines[i].strip()[1:].strip())
                    i += 1
                story.append(self._callout(quote))
            elif re.match(r"^(\s*)([-*]|\d+\.)\s", line):
                flush()
                items: list[str] = []
                while i < len(lines) and (
                    re.match(r"^(\s*)([-*]|\d+\.)\s", lines[i])
                    or (lines[i].startswith("    ") and lines[i].strip() and items)
                ):
                    if re.match(r"^(\s*)([-*]|\d+\.)\s", lines[i]):
                        items.append(lines[i])
                    else:  # continuation line of the previous item
                        items[-1] += " " + lines[i].strip()
                    i += 1
                story.append(self._list(items))
            else:
                paragraph.append(stripped)
                i += 1
        flush()
        return story

    def _code(self, code: list[str]) -> Table:
        block = Preformatted("\n".join(code), self.s["code"])
        table = Table([[block]], colWidths=[CONTENT_WIDTH])
        table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, -1), CODE_BG),
            ("BOX", (0, 0), (-1, -1), 0.5, RULE),
            ("LEFTPADDING", (0, 0), (-1, -1), 8),
            ("TOPPADDING", (0, 0), (-1, -1), 6),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
        ]))
        return KeepTogether([table, Spacer(1, 6)])

    def _callout(self, quote: list[str]) -> Table:
        paragraphs = [Paragraph(inline(" ".join(quote)), self.s["callout"])]
        table = Table([[paragraphs]], colWidths=[CONTENT_WIDTH])
        table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, -1), CALLOUT_BG),
            ("LINEBEFORE", (0, 0), (0, -1), 3, ACCENT),
            ("LEFTPADDING", (0, 0), (-1, -1), 10),
            ("TOPPADDING", (0, 0), (-1, -1), 7),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 7),
        ]))
        return KeepTogether([table, Spacer(1, 8)])

    def _table(self, rows: list[str]) -> Table:
        parsed = [
            [cell.strip() for cell in row.strip("|").split("|")]
            for row in rows
            if not re.fullmatch(r"\|?[\s:|-]+\|?", row)
        ]
        header, body = parsed[0], parsed[1:]
        data = [[Paragraph(inline(c), self.s["cell_head"]) for c in header]]
        data += [[Paragraph(inline(c), self.s["cell"]) for c in row] for row in body]

        # Size columns by how much text they hold, within sensible bounds.
        weights = [max(len(r[c]) if c < len(r) else 0 for r in parsed) for c in range(len(header))]
        weights = [min(max(w, 8), 60) for w in weights]
        total = sum(weights)
        widths = [CONTENT_WIDTH * w / total for w in weights]

        table = Table(data, colWidths=widths, repeatRows=1)
        table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), ACCENT),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, CODE_BG]),
            ("GRID", (0, 0), (-1, -1), 0.4, RULE),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("TOPPADDING", (0, 0), (-1, -1), 4),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
        ]))
        return KeepTogether([table, Spacer(1, 8)]) if len(data) <= 12 else table

    def _list(self, items: list[str]) -> ListFlowable:
        ordered = bool(re.match(r"^\s*\d+\.", items[0]))
        top: list = []
        nested: list[str] = []

        def close_nested() -> None:
            if nested:
                top[-1] = ListItem([top[-1]._flowables[0], self._list(nested.copy())])  # noqa: SLF001
                nested.clear()

        for item in items:
            indent = len(item) - len(item.lstrip())
            text = re.sub(r"^\s*([-*]|\d+\.)\s+", "", item)
            if indent >= 2 and top:
                nested.append(item[2:])
            else:
                close_nested()
                top.append(ListItem([Paragraph(inline(text), self.s["bullet"])]))
        close_nested()

        if ordered:
            return ListFlowable(top, bulletType="1", bulletFontSize=9.5, leftIndent=16, spaceAfter=6)
        return ListFlowable(top, bulletType="bullet", start="•", bulletFontSize=9,
                            leftIndent=14, spaceAfter=6)


def check_renderable(source_path: Path, text: str) -> None:
    """ReportLab's built-in fonts only cover cp1252; anything else renders as a black box."""
    problems = []
    for number, line in enumerate(text.splitlines(), 1):
        for char in line:
            try:
                char.encode("cp1252")
            except UnicodeEncodeError:
                problems.append(f"line {number}: U+{ord(char):04X}")
    if problems:
        raise SystemExit(f"{source_path.name}: characters the PDF fonts cannot render: {', '.join(problems)}")


def build(source_path: Path) -> Path:
    renderer = MarkdownRenderer()
    text = source_path.read_text(encoding="utf-8")
    check_renderable(source_path, text)
    title, story = renderer.render(text)
    output = OUTPUT_DIR / f"{source_path.stem}.pdf"
    doc = NotesDocument(
        str(output),
        running_title=f"QueuingKong  |  {title}",
        pagesize=A4,
        leftMargin=MARGIN, rightMargin=MARGIN, topMargin=18 * mm, bottomMargin=18 * mm,
        title=title, author="QueuingKong",
    )
    # multiBuild runs layout until page numbers in the table of contents settle.
    doc.multiBuild(story, onFirstPage=_decorate_page, onLaterPages=_decorate_page)
    return output


def main(argv: list[str]) -> int:
    pattern = argv[1] if len(argv) > 1 else ""
    sources = sorted(p for p in SOURCE_DIR.glob("*.md") if pattern in p.stem)
    if not sources:
        print(f"No notes found in {SOURCE_DIR} matching {pattern!r}")
        return 1
    for source in sources:
        print(f"Built {build(source).relative_to(PROJECT_ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
