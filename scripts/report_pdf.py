"""Phase 9g: docs/report/report.md -> one HTML page for printing to PDF (scripts/report-pdf.ps1 calls this).

Usage: python scripts/report_pdf.py <report.md> <out.html> <mermaid.min.js>

Python-Markdown 3.7 (tables, fenced code); the mermaid block becomes a <div class="mermaid"> that the pinned mermaid.js draws in the
browser before printing. Relative links resolve against the folder of the report (<base>). The page counter is printed by CSS
page-margin boxes. Nothing in the text is changed.
"""
import html
import pathlib
import re
import sys

import markdown

CSS = """
@page { size: A4; margin: 16mm 14mm 18mm 14mm;
        @bottom-center { content: "Page " counter(page) " of " counter(pages); font: 9pt "Segoe UI", Arial, sans-serif; color: #555; } }
html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
body { font: 10pt/1.42 "Segoe UI", Arial, sans-serif; color: #111; margin: 0; }
h1 { font-size: 19pt; margin: 0 0 6pt; line-height: 1.2; }
h2 { font-size: 14pt; margin: 16pt 0 5pt; padding-bottom: 2pt; border-bottom: 1px solid #bbb; break-after: avoid; }
h3 { font-size: 11.5pt; margin: 12pt 0 4pt; break-after: avoid; }
p, li { orphans: 2; widows: 2; }
p { margin: 4pt 0 6pt; }
ul, ol { margin: 3pt 0 6pt; padding-left: 18pt; }
hr { border: 0; border-top: 1px solid #ddd; margin: 10pt 0; }
code { font: 8.6pt Consolas, "Cascadia Mono", monospace; background: #f3f3f3; padding: 0 2px; border-radius: 2px;
       overflow-wrap: anywhere; }
pre { background: #f6f6f6; border: 1px solid #ddd; padding: 5pt 7pt; white-space: pre-wrap; overflow-wrap: anywhere;
      break-inside: avoid; }
pre code { background: none; padding: 0; font-size: 8.4pt; }
table { border-collapse: collapse; width: 100%; margin: 5pt 0 8pt; font-size: 8pt; line-height: 1.3; break-inside: auto; }
thead { display: table-header-group; }
tr { break-inside: avoid; }
th, td { border: 1px solid #bbb; padding: 2pt 3.5pt; vertical-align: top; text-align: left; overflow-wrap: break-word; }
th { background: #eee; }
td code, th code { font-size: 7.4pt; overflow-wrap: break-word; }
img { max-width: 100%; max-height: 118mm; width: auto; height: auto; display: block; margin: 6pt auto; break-inside: avoid; }
li img { margin: 4pt 0; }
p:has(> img:only-child) { break-inside: avoid; }
div.mermaid { margin: 8pt 0; text-align: center; break-inside: avoid; }
div.mermaid svg { max-width: 100% !important; height: auto; }
em { color: #333; }
"""


LIST_ITEM = re.compile(r"^(?:[-*+]|\d+\.) ")


def blank_before_lists(text: str) -> str:
    """GitHub starts a list right after a paragraph line; Python-Markdown needs an empty line first. Adds that empty line
    (outside code fences) where a list item follows a line of plain text, so both render the same list."""
    out, fence, prev = [], False, ""
    for line in text.split("\n"):
        if line.startswith("```"):
            fence = not fence
        elif (not fence and LIST_ITEM.match(line) and prev.strip() and not LIST_ITEM.match(prev)
              and not prev.startswith((" ", "\t", "|"))):
            out.append("")
        out.append(line)
        prev = line
    return "\n".join(out)


def build(md_text: str, base_dir: pathlib.Path, mermaid_js: pathlib.Path) -> str:
    blocks = []

    def keep(m):
        blocks.append(m.group(1))
        return f"\n\nMERMAIDBLOCK{len(blocks) - 1}\n\n"

    text = re.sub(r"^```mermaid\n(.*?)^```\s*$", keep, md_text, flags=re.S | re.M)
    text = blank_before_lists(text)
    body = markdown.markdown(text, extensions=["tables", "fenced_code", "sane_lists"], output_format="html")
    for i, src in enumerate(blocks):
        body = body.replace(f"<p>MERMAIDBLOCK{i}</p>", f'<div class="mermaid">{html.escape(src)}</div>')
    assert "MERMAIDBLOCK" not in body
    title = re.search(r"^# (.+)$", md_text, re.M).group(1)
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<base href="{base_dir.resolve().as_uri()}/">
<title>{html.escape(title)}</title>
<style>{CSS}</style>
<script src="{mermaid_js.resolve().as_uri()}"></script>
</head><body>
{body}
<script>
mermaid.initialize({{ startOnLoad: false, theme: "neutral", flowchart: {{ htmlLabels: false, useMaxWidth: true, wrappingWidth: 480, subGraphTitleMargin: {{ top: 6, bottom: 10 }} }} }});
mermaid.run({{ querySelector: "div.mermaid" }}).then(() => {{ document.body.dataset.mermaid = "done"; }},
  (e) => {{ document.body.dataset.mermaid = "failed"; document.body.insertAdjacentText("afterbegin", "MERMAID FAILED: " + e); }});
</script>
</body></html>
"""


def main():
    src, out, js = (pathlib.Path(a) for a in sys.argv[1:4])
    out.write_text(build(src.read_text(encoding="utf-8"), src.parent, js), encoding="utf-8")
    print(out)


if __name__ == "__main__":
    main()
