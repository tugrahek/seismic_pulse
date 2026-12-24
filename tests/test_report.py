"""Phase 9b: the report (docs/report/report.md) links only files that exist, names only run ids that occur in a committed
record, holds no placeholder any more and names both group members with their student numbers (9h). Static; nothing is run."""
import os
import re

from conftest import ROOT

REPORT_PATH = os.path.join(ROOT, "docs", "report", "report.md")
REPORT = open(REPORT_PATH, encoding="utf-8").read()
PLACEHOLDER = re.compile(r"\[\[(.*?)\]\]", re.S)
MEMBERS = (("Tuğra Hekimoğlu", "05230000391"), ("Burak Efe Yıldız", "05240000812"))
RUN_ID = re.compile(r"`((?:p\d[a-z0-9]*|demo)-[a-z0-9-]*[a-z0-9])`")


def corpus():
    """The committed records a run id may come from: the result files, the ROADMAP and scripts/p8_serve.py."""
    texts = [open(os.path.join(ROOT, "docs", "ROADMAP.md"), encoding="utf-8").read(),
             open(os.path.join(ROOT, "scripts", "p8_serve.py"), encoding="utf-8").read()]
    res = os.path.join(ROOT, "docs", "results")
    for name in sorted(os.listdir(res)):
        if name.endswith((".json", ".md")):
            texts.append(open(os.path.join(res, name), encoding="utf-8").read())
    return "\n".join(texts)


def test_every_linked_file_and_figure_of_the_report_exists():
    links = re.findall(r"!?\[[^\]]*\]\(([^)\s]+)\)", REPORT)
    local = [l for l in links if not re.match(r"^[a-z]+:", l)]
    assert len(local) >= 10
    missing = [l for l in local if not os.path.exists(os.path.normpath(os.path.join(os.path.dirname(REPORT_PATH), l.split("#")[0])))]
    assert missing == []
    # every path in backticks that names a committed file also exists (docs, scripts, src, conf, sql, tests)
    paths = set(re.findall(r"`((?:docs|scripts|src|conf|sql|tests)/[\w./-]+\.(?:json|md|py|ps1|sql|png))`", REPORT))
    assert paths and [p for p in sorted(paths) if not os.path.exists(os.path.join(ROOT, p))] == []


def test_every_run_id_of_the_report_occurs_in_a_committed_record():
    ids = set(RUN_ID.findall(REPORT))
    assert len(ids) > 40
    text = corpus()
    unknown = sorted(i for i in ids if i not in text and not i.startswith("demo-"))
    assert unknown == []
    # the two demo runs are named by their tags in the ROADMAP (8i)
    for i in (i for i in ids if i.startswith("demo-")):
        assert i[len("demo-"):] in text, i


def test_no_placeholder_is_left_and_both_members_are_named_with_their_numbers():
    assert PLACEHOLDER.findall(REPORT) == [] and "[[" not in REPORT and "]]" not in REPORT
    head = REPORT[:REPORT.index("Submission:")]
    for name, number in MEMBERS:
        # the number stands on the same line as its name, leading zero included
        assert f"{name}, {number}" in head, name
        assert re.search(rf"(?<!\d){number}(?!\d)", REPORT), number
    images = set(re.findall(r"!\[[^\]]*\]\(\.\./figures/hive/([a-z0-9-]+)\.png\)", REPORT))
    assert len(images) >= 12  # the screenshots are images now
    # no other kind of open marker
    for marker in ("TODO", "TBD", "FIXME", "XXX", "<<", ">>"):
        assert marker not in REPORT, marker


def test_the_screenshot_ids_are_unique_per_placeholder_text_and_name_their_content():
    shots = [p for p in PLACEHOLDER.findall(REPORT) if p.startswith("SCREENSHOT ")]
    ids = {}
    for p in shots:
        sid, _, what = p[len("SCREENSHOT "):].partition(": ")
        assert what.strip(), p
        ids.setdefault(sid, set()).add(what.strip())
    assert all(len(v) == 1 for v in ids.values()), {k: v for k, v in ids.items() if len(v) > 1}


def test_the_report_states_the_weak_results_and_the_carried_items():
    for s in ("31 hits, 76 misses, 160 false alarms", "4.76", "0.242", "AUC below the base rate", "reasoning, not measurement",
              "doi:10.7909/C3WD3xH1", "doi:10.7914/SN/CI", "Per-day runs, not one continuous 14-day run"):
        assert s in REPORT, s
    for s in ("Aborted runs", "HiveServer2 memory margin", "Scorer rank rule", "minima-slope", "hour-boundary pause",
              "Reduced scope of the experiments", "uncommitted changes", "`p6-val2018-a` not run", "base rate 0 in 36 cells",
              "Host load and items not investigated"):
        assert s in REPORT, s
