# Phase 9g: build the PDF of the report from docs/report/report.md, repeatable (for example after the names are added).
#   .\scripts\report-pdf.ps1            -> out\report_pdf\report.pdf
#   .\scripts\report-pdf.ps1 -Pages     -> also one PNG per page in out\report_pdf\pages\ (for checking the layout)
#   .\scripts\report-pdf.ps1 -Name report-draft -> out\report_pdf\report-draft.pdf
# No global installation: Python-Markdown and PyMuPDF in their own environment cache\venv-pdf (pinned below), mermaid.js pinned by
# version and SHA-256 in cache\pdf, and the installed Microsoft Edge in headless mode with its own profile folder in cache\. Nothing
# in docs\ is written; the output folder is not committed.
param([string]$Name = 'report', [switch]$Pages, [int]$TimeoutSec = 180)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$cache = Join-Path $root 'cache'
$env:TEMP = Join-Path $cache 'tmp'; $env:TMP = $env:TEMP; $env:PIP_CACHE_DIR = Join-Path $cache 'pip'
New-Item -ItemType Directory -Force $env:TEMP | Out-Null

$pins = @('markdown==3.7', 'pymupdf==1.25.3')
$mermaidVersion = '11.4.1'
$mermaidSha = 'A43BC1AFD446F9C4CC66AC5DD45D02E8D65E26FC5344EC0EF787F88D6DDB6F9E'

# ---- the Python environment
$venv = Join-Path $cache 'venv-pdf'
$py = Join-Path $venv 'Scripts\python.exe'
if (-not (Test-Path -LiteralPath $py)) {
    & py -3.12 -m venv $venv
    if ($LASTEXITCODE -ne 0) { Write-Host 'could not create cache\venv-pdf (needs Python 3.12 and the py launcher)'; exit 1 }
}
& $py -m pip install --disable-pip-version-check -q @pins
if ($LASTEXITCODE -ne 0) { Write-Host "pip install $($pins -join ' ') failed"; exit 1 }

# ---- mermaid.js, pinned
$pdfCache = Join-Path $cache 'pdf'
New-Item -ItemType Directory -Force $pdfCache | Out-Null
$js = Join-Path $pdfCache "mermaid-$mermaidVersion.min.js"
if (-not (Test-Path -LiteralPath $js)) {
    & curl.exe -sSfL -o $js "https://cdn.jsdelivr.net/npm/mermaid@$mermaidVersion/dist/mermaid.min.js"
    if ($LASTEXITCODE -ne 0) { Remove-Item -LiteralPath $js -ErrorAction SilentlyContinue; Write-Host 'mermaid download failed'; exit 1 }
}
$h = (Get-FileHash -LiteralPath $js -Algorithm SHA256).Hash
if ($h -ne $mermaidSha) { Write-Host "mermaid.js SHA-256 $h is not the pinned $mermaidSha"; exit 1 }

# ---- Markdown -> HTML
$out = Join-Path $root 'out\report_pdf'
New-Item -ItemType Directory -Force $out | Out-Null
$html = Join-Path $out "$Name.html"
$pdf = Join-Path $out "$Name.pdf"
& $py -B (Join-Path $PSScriptRoot 'report_pdf.py') (Join-Path $root 'docs\report\report.md') $html $js
if ($LASTEXITCODE -ne 0) { Write-Host 'report_pdf.py failed'; exit 1 }

# ---- HTML -> PDF with Edge (headless, own profile, no browser header and footer: the page numbers come from the CSS)
$edge = @("${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe", "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe") |
    Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1
if (-not $edge) { Write-Host 'Microsoft Edge not found'; exit 1 }
if (Test-Path -LiteralPath $pdf) { Remove-Item -LiteralPath $pdf }
$profileDir = Join-Path $cache 'edge-pdf-profile'
$uri = ([Uri](Resolve-Path -LiteralPath $html).Path).AbsoluteUri
$edgeArgs = @('--headless', '--disable-gpu', '--no-first-run', '--no-default-browser-check', "--user-data-dir=`"$profileDir`"",
    '--no-pdf-header-footer', '--run-all-compositor-stages-before-draw', '--virtual-time-budget=30000', "--print-to-pdf=`"$pdf`"", $uri)
$p = Start-Process -FilePath $edge -ArgumentList $edgeArgs -PassThru -WindowStyle Hidden
if (-not $p.WaitForExit($TimeoutSec * 1000)) { Stop-Process -Id $p.Id -Force; Write-Host "TIMEOUT after $TimeoutSec s: Edge"; exit 1 }
if (-not (Test-Path -LiteralPath $pdf)) { Write-Host 'Edge wrote no PDF'; exit 1 }

# ---- page count, the mermaid check, and the page images
$check = @'
import sys, pymupdf
doc = pymupdf.open(sys.argv[1])
text = "".join(p.get_text() for p in doc)
print(f"pages {doc.page_count}")
if "MERMAID FAILED" in text:
    sys.exit("the mermaid diagram failed to render")
if f"Page {doc.page_count} of {doc.page_count}" not in doc[-1].get_text():
    sys.exit("no page number on the last page")
if len(sys.argv) > 2:
    import os
    os.makedirs(sys.argv[2], exist_ok=True)
    for f in os.listdir(sys.argv[2]):
        if f.endswith(".png"):
            os.remove(os.path.join(sys.argv[2], f))
    for i, page in enumerate(doc, 1):
        page.get_pixmap(dpi=110).save(os.path.join(sys.argv[2], f"page{i:02d}.png"))
'@
$checkFile = Join-Path $env:TEMP 'report_pdf_check.py'
[IO.File]::WriteAllText($checkFile, $check, (New-Object Text.UTF8Encoding($false)))
$a = @('-B', $checkFile, $pdf); if ($Pages) { $a += (Join-Path $out 'pages') }
& $py @a
if ($LASTEXITCODE -ne 0) { exit 1 }
Write-Host "PDF: $pdf"
