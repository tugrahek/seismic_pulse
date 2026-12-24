"""Phase 9f: the presentation draft. The pptx is read as a zip (no python-pptx in the host environment)."""
import glob
import os
import re
import zipfile

from conftest import ROOT

PPTX = os.path.join(ROOT, "docs", "presentation", "slides.pptx")
NUM = re.compile(r"(?<![\w.])\d[\d,]*(?:\.\d+)?")
A_T = re.compile(r"<a:t>([^<]*)</a:t>")


def slide_parts():
    """[(slide xml text, notes text)] in slide order."""
    with zipfile.ZipFile(PPTX) as z:
        names = sorted((n for n in z.namelist() if re.fullmatch(r"ppt/slides/slide\d+\.xml", n)), key=lambda n: int(re.findall(r"\d+", n)[0]))
        out = []
        for n in names:
            xml = z.read(n).decode("utf-8")
            rels = z.read(n.replace("slides/", "slides/_rels/") + ".rels").decode("utf-8")
            m = re.search(r'Target="\.\./notesSlides/(notesSlide\d+\.xml)"', rels)
            notes = z.read("ppt/notesSlides/" + m.group(1)).decode("utf-8") if m else ""
            out.append((xml, notes))
        return out


def texts(xml):
    return [t.replace("&amp;", "&").replace("&lt;", "<").replace("&gt;", ">") for t in A_T.findall(xml)]


def corpus_numbers():
    files = [os.path.join(ROOT, "docs", "report", "report.md")] + glob.glob(os.path.join(ROOT, "docs", "results", "*"))
    nums = set()
    for f in files:
        if os.path.isfile(f):
            for n in NUM.findall(open(f, encoding="utf-8", errors="replace").read()):
                nums.add(n)
                nums.add(n.replace(",", ""))
    return nums


def notes_text(notes_xml):
    return "\n".join(texts(notes_xml))


def test_structure_main_and_backup_slides():
    parts = slide_parts()
    allt = ["\n".join(texts(x)) for x, _ in parts]
    sep = [i for i, t in enumerate(allt) if t.strip() == "Backup slides for questions"]
    assert len(sep) == 1
    main, backup = parts[:sep[0]], parts[sep[0] + 1:]
    assert len(main) <= 9 and 1 <= len(backup) <= 6
    # 9h: the title slide names both members, each with the student number on the same line; no placeholder anywhere
    for line in ("Tuğra Hekimoğlu, 05230000391", "Burak Efe Yıldız, 05240000812"):
        assert line in allt[0].splitlines(), line
    for x, n in parts:
        assert "[[" not in "\n".join(texts(x)) + notes_text(n) and "]]" not in "\n".join(texts(x)) + notes_text(n)
    assert all("BACKUP" in "\n".join(texts(x)) for x, _ in backup)
    for x, n in parts:
        nt = notes_text(n)
        assert "Source:" in nt
    for x, n in main:
        assert re.search(r"Target time: \d:\d\d", notes_text(n))


def test_spoken_words_of_the_main_slides_at_most_900():
    parts = slide_parts()
    allt = ["\n".join(texts(x)) for x, _ in parts]
    sep = allt.index("Backup slides for questions")
    words = 0
    for _, n in parts[:sep]:
        spoken = [l for l in notes_text(n).splitlines() if not l.startswith(("Source:", "Target time:"))]
        words += len(" ".join(spoken).split())
    assert 0 < words <= 900


def test_body_text_is_at_least_18_pt():
    for x, _ in slide_parts():
        sizes = [int(s) for s in re.findall(r'<a:rPr[^>]*\bsz="(\d+)"', x)]
        assert sizes and min(sizes) >= 1800


def test_every_number_on_the_slides_and_in_the_notes_is_in_the_report_or_the_results():
    nums = corpus_numbers()
    missing = []
    for i, (x, n) in enumerate(slide_parts(), 1):
        lines = texts(x) + [l for l in notes_text(n).splitlines() if not l.startswith(("Source:", "Target time:"))]
        for line in lines:
            for tok in NUM.findall(line):
                tok = tok.rstrip(",")
                if tok not in nums and tok.replace(",", "") not in nums:
                    missing.append((i, tok, line[:80]))
    assert missing == []


def test_figures_on_the_slides_are_committed_figures():
    with zipfile.ZipFile(PPTX) as z:
        media = [n for n in z.namelist() if n.startswith("ppt/media/")]
    assert 1 <= len(media) <= 15
    src = open(os.path.join(ROOT, "scripts", "p9_slides.py"), encoding="utf-8").read()
    for a, b in re.findall(r'fig\("([\w]+)", "([\w.]+)"\)', src):
        assert os.path.exists(os.path.join(ROOT, "docs", "figures", a, b))


def test_timeline_and_questions():
    tl = open(os.path.join(ROOT, "docs", "presentation", "timeline.md"), encoding="utf-8").read()
    for s in ("Main plan: option (a)", "Fallback: option (b)", "If the demo fails (at most 30 seconds)", "What cannot be decided without a rehearsal",
              "488.5", "500.1", "186.9", "188.5", "145.9", "150.0", "ran before"):
        assert s in tl, s
    q = open(os.path.join(ROOT, "docs", "presentation", "questions.md"), encoding="utf-8").read()
    items = re.findall(r"^\d+\. \*\*(.+?)\*\*", q, re.M)
    assert len(items) == 20
    assert q.count("Source:") == 20
    for topic in ("Kappa", "Flink", "Exactly-once", "late data", "state recovered", "recall low", "4.7", "Avro and Parquet",
                  "v2 switched", "differently"):
        assert any(topic.lower() in i.lower() for i in items), topic
