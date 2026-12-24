"""Phase 9f: the presentation draft docs/presentation/slides.pptx (16:9, English), built from this file.

Run with the separate environment that holds python-pptx (it is not in requirements.txt):
  cache\\venv-pptx\\Scripts\\python -B scripts\\p9_slides.py [--out docs/presentation/slides.pptx]

Nine main slides (one message each, written as the title) and six backup slides. Every number on a slide or in the
speaker notes is taken from docs/report/report.md (tests/test_p9f.py checks this against the report and the committed results).
The architecture is drawn as native shapes; the figures are committed files of docs/figures/. Speaker notes: short spoken text,
then "Target time" (main slides) and "Source:" lines.
"""
from __future__ import annotations

import argparse
import os
import sys

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Emu, Inches, Pt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
W, H = Inches(13.333), Inches(7.5)
INK = RGBColor(0x1F, 0x23, 0x28)
MUTED = RGBColor(0x5A, 0x63, 0x6E)
ACCENT = RGBColor(0x1F, 0x5F, 0xA8)
WARN = RGBColor(0xB4, 0x45, 0x12)
LIGHT = RGBColor(0xEE, 0xF3, 0xF9)
LINE = RGBColor(0xB8, 0xC4, 0xD2)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
FONT = "Calibri"
TITLE_PT, BODY_PT, SMALL_PT = 30, 20, 18          # body text never below 18 pt


def fig(*p):
    return os.path.join(ROOT, "docs", "figures", *p)


# ---------------------------------------------------------------------------------------------- slide content
# Each slide: title (the message), body (bullets; a leading "!" marks a weak result in the warning colour), figure, notes,
# target (main slides), source. The notes are spoken text; numbers only as written in docs/report/report.md.
MAIN = [
    dict(kind="title",
         title="Seismic Pulse: finding, forecasting and sizing earthquakes in live seismic streams",
         body=["High Performance Data Processing, term project, Track A (Spark)",
               "Tuğra Hekimoğlu, 05230000391", "Burak Efe Yıldız, 05240000812"],
         target="0:15",
         notes="Hello. We built Seismic Pulse, a streaming system for earthquakes. "
               "It runs on one laptop, and later you will see it work live.",
         source="docs/report/report.md, title page"),
    dict(title="We replay two weeks of the 2019 Ridgecrest earthquakes as if they were live",
         body=["Data: 40 seismic stations, 4 to 17 July 2019, and the official catalog, which arrives late and is revised",
               "An M6.4 on 4 July, an M7.1 on 6 July",
               "UC1: detect the arrival of waves at each station",
               "UC2: group arrivals into candidate earthquakes, match them with the catalog",
               "UC3: every 6 hours, the chance of an M 3+ within 7 days in 140 map cells",
               "UC4: estimate the magnitude from the first 3 seconds of waves, and alert"],
         target="0:35",
         notes="The data is real. Forty stations in California, fourteen days in July 2019. "
               "In that time there was an M6.4 and then an M7.1. "
               "We replay the recordings and the official catalog as streams. The catalog comes late and changes. "
               "The system answers four questions. Where do waves arrive? Which arrivals are one earthquake? "
               "What is the chance of a quake in the next seven days? And how big is a new quake, from its first three seconds?",
         source="docs/report/report.md section 1"),
    dict(kind="architecture",
         title="One event log, one code base: live and bounded runs give the same tables",
         body=["The course helpers run unchanged in PySpark",
               "One streaming query serves live and bounded (AvailableNow)",
               "Spark writes to HDFS and trains with MLlib, no extra parts"],
         target="0:45",
         notes="Two course producers write the streams into Kafka. That is our one event log. "
               "Spark jobs read it. The same code runs live, as the data arrives, or bounded, over the stored stream until its end. "
               "Live writes Avro, bounded writes Parquet, both to HDFS. Hive serves them as tables, and the course scorer reads them. "
               "We chose Spark for three reasons. The course helpers are Python and run unchanged. "
               "One query serves both modes. And Spark writes to HDFS and trains models without extra parts. "
               "Everything fits into eight gigabytes on one laptop.",
         source="docs/report/report.md sections 2 and 4; docker/compose.override.yml"),
    dict(title="UC1 and UC2: half of the arrivals are found, and the matched rate falls as the sequence decays",
         body=["UC1, 14 days: precision 0.244, recall 0.473; median 120 ms after the pick",
               "UC2: catalog recall of M 2.5+ events 0.806",
               "!Matched rate 0.611 on 07-06, only 0.242 on 07-17",
               "!1,624 false candidates per day"],
         figure=fig("p8e", "uc2_matched_rate_and_m25_recall_per_day.png"),
         target="0:40",
         notes="UC1 finds arrivals about a tenth of a second after the reference pick. But recall is 0.473, so about half are missed. "
               "On the Dev day, 57 percent of the missed arrivals had a low ratio: the station was still loud from earlier shaking, or the arrival was weak. "
               "UC2 finds most catalog events, 0.806 of the M 2.5 events. "
               "But look at the blue line. The share of candidates that match a real event falls from 0.611 to 0.242. "
               "Our hypothesis: noise groups stay, while real events decay.",
         source="docs/results/p8e-14day.json, run p8-14d-live (14 day runs scored together)"),
    dict(title="UC3: the forecast jumps within one slot after the M6.4, but ranks cells worse than the base rate",
         body=["Brier skill 0.288 (2018) and 0.262 (2019)",
               "Ridgecrest cell: 0.017 before the M6.4, 0.574 at the next slot, 0.93 before the M7.1",
               "!AUC below the base rate: 0.880 against 0.902 (2019)"],
         figure=fig("p9", "ridgecrest_cell_0704_0717.png"),
         target="0:25",
         notes="UC3 forecasts every six hours. In the Ridgecrest cell it was low before the M6.4. "
               "One slot later it jumped to 0.574, and it was 0.93 before the M7.1. "
               "It beats the base rate in Brier score. But it ranks cells worse than the base rate. AUC is lower in both years.",
         source="docs/results/p5d-score-p5-backtest-d1.json, docs/results/p9-ridgecrest-cell-0704-0717.json, run p5-backtest-d1"),
    dict(title="UC4: an alert row 18.56 s after the M7.1, but the estimate saturates near M 4.8",
         body=["M7.1 estimated as M 4.76; training magnitudes end at 4.45",
               "Las Vegas: 45.98 s before the strong shaking",
               "!Ridgecrest and Trona: shaking before the alert",
               "!14 days: 31 hits, 76 misses, 160 false alarms"],
         figure=fig("uc4", "fig3_estimate_vs_catalog.png"), crop_left=0.455,
         target="0:25",
         notes="UC4 writes its alert row 18.56 seconds after the M7.1 began. Las Vegas gets 45.98 seconds of warning. "
               "Ridgecrest and Trona get none: the shaking is there first. "
               "And the estimate is M 4.76 for an M7.1. The model learned from quakes up to 4.45, so it cannot see an M7. "
               "Watch for this number in the demo.",
         source="docs/results/p6e-m71-a-latency.json, run p6-lat-m71-a; docs/results/p8e-14day.json, run p8-14d-live"),
    dict(kind="demo",
         title="Live demo: the M7.1 at real speed on 5 stations",
         body=["Watch for: TRIGGER lines at the stations",
               "CANDIDATE with 3 stations, PRELIMINARY",
               "MAGNITUDE, predicted by the system (M 4.739 in the rehearsals)",
               "Then Hive: the same rows as tables"],
         target="0:50",
         notes="This is the live system. It replays 03:17 to 03:22 on six July, at real speed, on five stations. "
               "Here come the triggers, one line per station. "
               "Now the candidate, after three stations. And the magnitude. In the rehearsals it was 4.739. The catalog says M7.1. "
               "In rehearsals the candidate and magnitude came 17.9 to 20.0 seconds after the origin.",
         source="docs/runbook.md section 8; docs/report/report.md section 15 (rehearsals of ROADMAP 8i)"),
    dict(kind="table",
         title="The experiments: live equals bounded, recovery is exact, and late data needs enough lateness",
         rows=[("Live = bounded", "0 differences, 14 days and UC3"),
               ("Late data", "jitter 5 s, L = 1 s: 31.5 % of chunks late, 95 % of triggers lost; L = 5 s: equal to baseline"),
               ("Recovery", "12 interrupted runs row-equal; kill to first new output 26-29 s"),
               ("v2", "M7.1 4.76 -> 6.09, but false alarms 105 -> 454: not adopted"),
               ("Performance", "one day: 7,531 msg/s at 1 thread, 11,414 at 2; 4 threads did not fit in 2 GiB")],
         target="1:15",
         notes="Five experiments. First, live and bounded runs gave zero differences over fourteen days. That is the Kappa idea. "
               "Second, late data. With five seconds of jitter and one second of allowed lateness, a third of the chunks are dropped, "
               "and almost all triggers are lost. Five seconds of lateness fixes it. "
               "Third, we killed jobs twelve times. Every run was row-equal to the uninterrupted one. "
               "Fourth, a version two model raised the M7.1 to 6.09, but the false alarms went from 105 to 454, so we kept version one. "
               "Fifth, two threads are faster than one. Four threads did not fit a full day into the two gigabyte container.",
         source="docs/results/p8e-14day.json; p7i-late-data.json; p7x4-fault-tolerance.json; p7k-reprocessing-v2.json; p9-exp5-day.json"),
    dict(title="Limits we state openly, and what we learned",
         body=["!14 days as 14 one-day runs: no state crosses midnight",
               "!UC4 is weak: saturates near M 4.8, most alerts are false",
               "!Experiments 2 and 4 on one hour; scratch topics instead of seis.*",
               "Learned: one global watermark, so event time per partition by hand",
               "Learned: exactly-once tables needed our own writer",
               "Learned: memory on one laptop needed fixes and guards"],
         target="0:50",
         notes="Our limits. The fourteen days are fourteen runs of one day each, so no state crosses midnight. "
               "UC4 is weak. Two experiments used one hour, not a day. And we used scratch topics, so the official topics stayed clean. "
               "What we learned. Spark has one watermark per query, so we moved event time per partition ourselves. "
               "Exactly-once tables needed our own writer. And memory on one laptop needed fixes and guards. Thank you.",
         source="docs/report/report.md sections 1, 3, 13, 16 and 18"),
]

BACKUP = [
    dict(kind="table",
         title="The technology spike proved the four hard parts first",
         rows=[("Keyed state", "transformWithStateInPandas, RocksDB state store, key = Kafka partition"),
               ("Timer on a quiet partition", "the heartbeat-only partitions fired in the first batch whose watermark passed"),
               ("Live = bounded", "identical output; graceful stop and docker kill, then resume: identical rows"),
               ("Avro read by Hive", "contract schemas returned unchanged by Hive and read by the scorer"),
               ("Lesson", "the watermark is global, so UC1 moves event time per partition itself")],
         notes="Before the use cases we proved four things. Keyed state, a timer on a quiet partition, live equal to bounded, "
               "and Avro that Hive can read. The lesson was that the watermark is global to a query.",
         source="docs/report/report.md section 3; ROADMAP 1a, 1b (spike runs removed in the cleanup)"),
    dict(title="With less lateness than jitter, a third of the chunks are dropped",
         body=["Jitter 5 s, L = 1 s: 42,470 of 134,966 chunks late (31.5 %)",
               "Triggers 71 / 52 instead of 1,571 / 1,568; 0 candidates",
               "!Recall 0.109 counts only 92 picks: on all 1,084 picks it is 0.009 (our own calculation)",
               "L = 5 s: output equal to the no-jitter baseline"],
         figure=fig("p7i", "late_chunks_and_counts.png"), wide=True,
         notes="With jitter larger than the allowed lateness, chunks arrive behind the reorder buffer. They are dropped and counted. "
               "The scorer recall of 0.109 is not comparable: it counts only the picks of stations that triggered. "
               "On all picks it is 0.009, our own calculation.",
         source="docs/results/p7i-late-data.json, docs/results/p9-recall-denominators.json, runs p7i-a-j0l1r1, p7i-b-j5l1r1"),
    dict(title="Exactly-once in the tables, at-least-once on the trigger topic",
         body=["Checkpoint: source offsets and the sink's commit log",
               "A repeated batch keeps the files already written, after comparing rows",
               "Trigger topic: a kill between publish and commit repeats a batch (5 and 137 repeats)",
               "Restart to caught up 31-44 s; Kafka restart drill: 0 duplicates"],
         figure=fig("p7x4", "recovery_times.png"), wide=True,
         notes="The tables are exactly-once. The checkpoint holds the offsets and the commit log, and a repeated batch keeps the files. "
               "The trigger topic is at-least-once, but the next job absorbs the repeats.",
         source="docs/results/p7x4-fault-tolerance.json, runs p7x4-*; docs/results/p8j-drills.json"),
    dict(kind="table",
         title="v2 runs beside v1 and is switched with a view",
         rows=[("Partitions", "rule_version=v1|v2 and model_version=v1|v2 in the same tables, nothing overwritten"),
               ("Switch and roll-back", "CREATE OR REPLACE VIEW: 476 rows (v1) -> 526 (v2) -> 476 (v1)"),
               ("Schema", "new field calibration with a default: 4,470 v1 rows read as uncalibrated, 4,470 v2 rows as stretch"),
               ("Result", "hits 21 -> 40, false alarms 105 -> 454: v2 not adopted")],
         notes="Version two runs beside version one, from the earliest offset with its own checkpoint. "
               "Switching and rolling back is one view statement. Old files without the new field read it with its default.",
         source="docs/results/p7k-reprocessing-v2.json, runs p7k-b-v2, p7k-b-r2; docs/results/p9-hive-pass.json; ROADMAP 4f (p4f-v2-live-a)"),
    dict(title="On one day, 2 threads give 52 % more throughput than 1; Hive reads Parquet faster",
         body=["One day: 562.3 s at 1 thread, 371 s at 2",
               "!4 threads: stopped by the memory guard at 1,916.9 MiB",
               "Parquet larger for 3 of 4 tables",
               "Hive reads Parquet 1.8-2.6 times faster"],
         figure=fig("p9", "exp5_day_parallelism.png"), wide=True,
         notes="On one full day, two threads give 52 percent more messages per second than one. "
               "With four threads the memory guard stopped the run in the two gigabyte container. "
               "Parquet takes more disk for three of four tables, but Hive reads it faster.",
         source="docs/results/p9-exp5-day.json, runs p9-exp5-day-b-local1, -local2, -local4; docs/results/p7h-performance.json"),
    dict(title="UC3 is close to calibrated up to 0.2 and under-forecasts the highest bins",
         body=["Reliability, 2019: close to the diagonal up to 0.2",
               "!Under-forecast in the highest bins (the Ridgecrest year)",
               "!Base rate exactly 0 in 36 of the 140 cells",
               "AUC 0.793 against 0.839 (2018)"],
         figure=fig("uc3", "fig1_reliability_2019.png"),
         notes="The forecast is close to calibrated up to 0.2. In the highest bins it forecasts too low. "
               "The course features carry the long-term rate of a cell only through one ratio, which may explain the low AUC.",
         source="docs/results/p5d-metrics-p5-backtest-d1.json, run p5-backtest-d1"),
]


# ---------------------------------------------------------------------------------------------- drawing helpers
def textbox(slide, x, y, w, h, paragraphs, size=BODY_PT, color=INK, bold=False, align=PP_ALIGN.LEFT, anchor=MSO_ANCHOR.TOP):
    tb = slide.shapes.add_textbox(x, y, w, h)
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    tf.margin_left = tf.margin_right = Inches(0.05)
    for i, p in enumerate(paragraphs):
        para = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        para.alignment = align
        run = para.add_run()
        run.text = p
        run.font.size = Pt(size)
        run.font.name = FONT
        run.font.bold = bold
        run.font.color.rgb = color
    return tb


def bullets(slide, x, y, w, h, items, size=BODY_PT):
    tb = slide.shapes.add_textbox(x, y, w, h)
    tf = tb.text_frame
    tf.word_wrap = True
    for i, item in enumerate(items):
        warn = item.startswith("!")
        para = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        para.space_after = Pt(10)
        run = para.add_run()
        run.text = ("\u25B2 " if warn else "\u25A0 ") + item.lstrip("!")
        run.font.size = Pt(size)
        run.font.name = FONT
        run.font.color.rgb = WARN if warn else INK
    return tb


def title(slide, text, backup=False):
    if backup:
        textbox(slide, Inches(0.5), Inches(0.12), Inches(3), Inches(0.4), ["BACKUP"], size=SMALL_PT, color=WARN, bold=True)
    textbox(slide, Inches(0.5), Inches(0.45), Inches(12.3), Inches(1.2), [text], size=TITLE_PT, color=ACCENT, bold=True,
            anchor=MSO_ANCHOR.MIDDLE)
    ln = slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(0.5), Inches(1.72), Inches(12.83), Inches(1.72))
    ln.line.color.rgb = LINE
    ln.line.width = Pt(1.5)


def picture(slide, path, x, y, w, h, crop_left=0.0):
    from PIL import Image
    with Image.open(path) as im:
        pw, ph = im.size
    pw_eff = pw * (1 - crop_left)
    scale = min(w / pw_eff, h / ph)
    dw, dh = int(pw_eff * scale), int(ph * scale)
    pic = slide.shapes.add_picture(path, x + (w - dw) // 2, y + (h - dh) // 2, width=dw, height=dh)
    if crop_left:
        pic.crop_left = crop_left
    return pic


def box(slide, x, y, w, h, lines, fill=LIGHT, size=SMALL_PT, bold_first=True, color=INK):
    shp = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, x, y, w, h)
    shp.adjustments[0] = 0.12
    shp.fill.solid()
    shp.fill.fore_color.rgb = fill
    shp.line.color.rgb = ACCENT
    shp.line.width = Pt(1.5)
    tf = shp.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    tf.margin_left = tf.margin_right = Inches(0.08)
    for i, t in enumerate(lines):
        para = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        para.alignment = PP_ALIGN.CENTER
        run = para.add_run()
        run.text = t
        run.font.size = Pt(size)
        run.font.name = FONT
        run.font.bold = bold_first and i == 0
        run.font.color.rgb = color
    return shp


def arrow(slide, x1, y1, x2, y2):
    c = slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, x1, y1, x2, y2)
    c.line.color.rgb = ACCENT
    c.line.width = Pt(2.5)
    ln = c.line._get_or_add_ln()
    tail = ln.makeelement("{http://schemas.openxmlformats.org/drawingml/2006/main}tailEnd", {"type": "triangle", "w": "med", "len": "med"})
    ln.append(tail)
    return c


def table(slide, rows, x, y, w, h):
    shp = slide.shapes.add_table(len(rows), 2, x, y, w, h)
    t = shp.table
    t.columns[0].width = Inches(3.0)
    t.columns[1].width = w - Inches(3.0)
    t.first_row = False
    for r, (a, b) in enumerate(rows):
        for c, txt in enumerate((a, b)):
            cell = t.cell(r, c)
            cell.fill.solid()
            cell.fill.fore_color.rgb = LIGHT if r % 2 == 0 else WHITE
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            tf = cell.text_frame
            tf.word_wrap = True
            run = tf.paragraphs[0].add_run()
            run.text = txt
            run.font.size = Pt(BODY_PT)
            run.font.name = FONT
            run.font.bold = c == 0
            run.font.color.rgb = ACCENT if c == 0 else INK
    return shp


def notes(slide, spec, main):
    lines = [spec["notes"]]
    if main:
        lines.append("Target time: " + spec["target"])
    lines.append("Source: " + spec["source"])
    slide.notes_slide.notes_text_frame.text = "\n".join(lines)


# ---------------------------------------------------------------------------------------------- slide kinds
def build_title(prs, s):
    sl = prs.slides.add_slide(prs.slide_layouts[6])
    band = sl.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, W, Inches(0.35))
    band.fill.solid(); band.fill.fore_color.rgb = ACCENT; band.line.fill.background()
    textbox(sl, Inches(0.8), Inches(1.6), Inches(11.7), Inches(2.4), [s["title"]], size=40, color=ACCENT, bold=True,
            anchor=MSO_ANCHOR.BOTTOM)
    textbox(sl, Inches(0.8), Inches(4.3), Inches(11.7), Inches(2.2), s["body"], size=24, color=INK)
    return sl


def build_architecture(prs, s):
    sl = prs.slides.add_slide(prs.slide_layouts[6])
    title(sl, s["title"])
    top, bh = Inches(2.05), Inches(1.75)
    x0, bw, gap = Inches(0.5), Inches(2.2), Inches(0.33)
    xs = [x0 + i * (bw + gap) for i in range(5)]
    labels = [["Producers", "waveforms and catalog, as if live"],
              ["Kafka 4.1", "one event log"],
              ["Spark 4.0.2", "one code base: UC1, UC2 + UC4, UC3"],
              ["HDFS", "/seismic: live Avro, bounded Parquet"],
              ["Hive 4.0.1", "tables; the course scorer reads the files"]]
    for i, lab in enumerate(labels):
        box(sl, xs[i], top, bw, bh, lab, fill=LIGHT if i != 2 else RGBColor(0xDC, 0xE8, 0xF6))
    mid = top + bh // 2
    for i in range(4):
        arrow(sl, xs[i] + bw, mid, xs[i + 1], mid)
    # live and bounded under the Spark box
    sx, cx = xs[2], xs[2] + bw // 2
    lb_y = top + bh + Inches(0.4)
    lw = Inches(2.9)
    for bx, lab in ((cx - lw - Inches(0.15), ["live", "as the data arrives: Avro"]), (cx + Inches(0.15), ["bounded", "stored stream to the end: Parquet"])):
        box(sl, bx, lb_y, lw, Inches(0.95), lab, fill=WHITE)
        c = sl.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, cx, top + bh, bx + lw // 2, lb_y)
        c.line.color.rgb = ACCENT
        c.line.width = Pt(1.5)
    textbox(sl, Inches(0.5), Inches(5.15), Inches(12.3), Inches(0.45), ["Why Spark"], size=BODY_PT, color=ACCENT, bold=True)
    bullets(sl, Inches(0.5), Inches(5.6), Inches(12.3), Inches(1.8), s["body"], size=BODY_PT)
    return sl


def build_demo(prs, s):
    sl = prs.slides.add_slide(prs.slide_layouts[6])
    title(sl, s["title"])
    bullets(sl, Inches(0.5), Inches(2.0), Inches(6.2), Inches(3.6), s["body"], size=22)
    # a native time line of one rehearsal run (report section 15)
    y, step = Inches(2.0), Inches(1.1)
    steps = [["start", "demo-run"], ["origin of the M7.1", "03:19:53 UTC in the data"], ["first trigger on screen", "186.9 / 188.5 s after the start"],
             ["candidate and magnitude", "17.9 / 20.0 s after the origin"]]
    for i, st in enumerate(steps):
        box(sl, Inches(7.2), y + i * step, Inches(5.6), Inches(0.85), st, fill=LIGHT if i % 2 == 0 else WHITE)
        if i:
            arrow(sl, Inches(10.0), y + i * step - Inches(0.25), Inches(10.0), y + i * step)
    textbox(sl, Inches(0.5), Inches(6.6), Inches(12.3), Inches(0.6),
            ["Times from the two accepted rehearsals; the catalog magnitude is never shown by the system"], size=SMALL_PT, color=MUTED)
    return sl


def build_table(prs, s, backup):
    sl = prs.slides.add_slide(prs.slide_layouts[6])
    title(sl, s["title"], backup)
    table(sl, s["rows"], Inches(0.5), Inches(2.0), Inches(12.33), Inches(0.95) * len(s["rows"]))
    return sl


def build_figure(prs, s, backup):
    sl = prs.slides.add_slide(prs.slide_layouts[6])
    title(sl, s["title"], backup)
    if s.get("figure") and s.get("wide"):           # a wide, low figure: bullets in two columns above it, the figure at full width
        half = (len(s["body"]) + 1) // 2
        bullets(sl, Inches(0.5), Inches(1.9), Inches(6.0), Inches(2.0), s["body"][:half], size=BODY_PT)
        bullets(sl, Inches(6.8), Inches(1.9), Inches(6.0), Inches(2.0), s["body"][half:], size=BODY_PT)
        picture(sl, s["figure"], Inches(0.5), Inches(3.95), Inches(12.33), Inches(3.4))
    elif s.get("figure"):
        bullets(sl, Inches(0.5), Inches(2.0), Inches(4.6), Inches(5.2), s["body"], size=BODY_PT)
        picture(sl, s["figure"], Inches(5.3), Inches(1.95), Inches(7.6), Inches(5.3), s.get("crop_left", 0.0))
    else:
        bullets(sl, Inches(0.5), Inches(2.0), Inches(12.3), Inches(5.2), s["body"], size=22)
    return sl


def build(out):
    prs = Presentation()
    prs.slide_width, prs.slide_height = W, H
    for spec in MAIN:
        kind = spec.get("kind")
        sl = (build_title(prs, spec) if kind == "title" else build_architecture(prs, spec) if kind == "architecture"
              else build_demo(prs, spec) if kind == "demo" else build_table(prs, spec, False) if kind == "table"
              else build_figure(prs, spec, False))
        notes(sl, spec, True)
    sep = prs.slides.add_slide(prs.slide_layouts[6])
    textbox(sep, Inches(0.8), Inches(2.8), Inches(11.7), Inches(1.5), ["Backup slides for questions"], size=40, color=WARN,
            bold=True, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)
    sep.notes_slide.notes_text_frame.text = "Backup: shown only to answer a question.\nSource: none (separator)."
    for spec in BACKUP:
        sl = build_table(prs, spec, True) if spec.get("kind") == "table" else build_figure(prs, spec, True)
        notes(sl, spec, False)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    prs.save(out)
    words = sum(len(s["notes"].split()) for s in MAIN)
    print(f"wrote {out}: {len(MAIN)} main slides, 1 separator, {len(BACKUP)} backup slides; spoken words of the main slides: {words}")
    for s in MAIN:
        print(f"  {s['target']:>5}  {len(s['notes'].split()):>3} words  {s['title']}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=os.path.join(ROOT, "docs", "presentation", "slides.pptx"))
    a = ap.parse_args(argv)
    build(a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
