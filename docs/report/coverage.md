# Coverage of the course requirements (Phase 9a)

Checked on 2026-12-23 against the assignment text (Seismic Pulse Term Project v4, 15 pages; a text extract of the PDF was used,
the PDF itself was not rendered in this session) and the committed evidence. Judged literally: a smaller scope than asked is
"met with a deviation" or "partial", never "met". No run, no cluster, no Hive query was made for this file.
Updated 2026-12-23 with Phase 9c (rows 16, 24, 26, 32, 41, 46, 50-52, 55-57; host files only, still no cluster) and with the Hive pass and
the one-day Experiment 5 run of 9d (rows 12, 26, 34, 36, 38, 41, 45, 54), and on 2026-12-24 with the clean-clone check of 9e (row 53) and the presentation draft of 9f (row 58), and with the owner's Hive
screenshots (rows 2, 3, 5-12, 14, 18, 19, 34, 36, 38, 44, 54), and with the names of 9h (rows 49, 58).

Status: **met**, **met with a deviation** (done, smaller or different from the text; the report must say so), **partial**
(part of the requirement has no evidence), **missing**. "Hive": **yes** = a Hive table of the default database over `/seismic`
holds the rows (registered and counted in 8e); **scratch files only** = the files exist below `/spike` but no Hive table reads
them; **no** = no files that Hive could read. Report section = the planned section of `docs/report/report.md` (9b).

## Matrix

| # | Requirement | Status | Evidence file | run_id | Hive | Report section | What is missing |
|---|---|---|---|---|---|---|---|
| 1 | UC1: the ordering fixtures give the expected triggers (L = 1 s and 5 s) | met | ROADMAP 2a, 2b; `tests/test_uc1*.py`; `scripts/uc1-fixtures.ps1` | fixture runs of `uc1-fixtures.ps1 -Tag a` (scratch, no result file names them) | no | UC1 | a run id for the Spark fixture runs in a committed file |
| 2 | UC1: precision and recall against the P picks, one-to-one within 2 s | met | `docs/results/p2-uc1-live-dev-a.json` (Dev day); `docs/results/p8e-14day.json` (14 days) | `p2-uc1-live-dev-a`; `p7-exp1b-0704-live` ... `p8-0717-live`, derived `p8-14d-live` | yes (derived set: no) | UC1 | none (Hive screenshot `uc1-counts`, report section 6) |
| 3 | UC1: trigger latency against the picks | met | `p2-uc1-live-dev-a.json` (median 100 ms, p95 1,639 ms); `p8e-14day.json` (per day) | as row 2 | yes | UC1 | none (Hive screenshot `uc1-counts` shows the rows per run; the latency is in the result files) |
| 4 | UC1: L = 1 s and 5 s compared | met with a deviation | ROADMAP 2d (Dev day, L = 5 s identical rows, no late chunks without jitter); `docs/results/p7i-late-data.json` | `p2-uc1-bounded-dev-a`, `p2-uc1-bounded-dev-L5`; `p7i-*` | L5 run and Exp 2: scratch files only | UC1, Exp 2 | with jitter only on one hour (Exp 2) |
| 5 | UC2: matched rate | met | `docs/results/p3-live-dev-a.json` (0.898 Dev day); `p8e-14day.json` (0.394 pooled, 0.242 on 07-17) | `p3-live-dev-a`; 14 live runs | yes | UC2 | none (Hive screenshot `uc2-counts`, report section 7) |
| 6 | UC2: false candidates per day | met | as row 5 (72 Dev day; 1,624 pooled) | as row 5 | yes | UC2 | none (Hive screenshot `uc2-counts`) |
| 7 | UC2: share of DISCARDED | met | as row 5 (0.281 Dev day; per day in `p8e-14day.json`) | as row 5 | yes | UC2 | none (Hive screenshot `uc2-counts`) |
| 8 | UC2: time to match | met | ROADMAP 3e (first match median 303 s; scorer 57,953 s); `p8e-14day.json` (scorer, median 534 s pooled) | as row 5 | yes | UC2 | none (Hive screenshot `uc2-counts` shows the rows per state; the time to match is in the result files) |
| 9 | UC2: one REVISED example | met | ROADMAP 3e (`000f7c910e147c86`, event 38459199 v1 -> v2, from the history table in Hive) | `p3-live-dev-a` | yes | UC2 | none (Hive screenshot `uc2-revised`) |
| 10 | UC2: one late UNMATCHED -> MATCHED example | met | ROADMAP 3e (`5e3d001466157a75`, event 38456279) | `p3-live-dev-a` | yes | UC2 | none (Hive screenshot `uc2-late-match`) |
| 11 | UC2: one busy aftershock hour, one-to-one and identical after a replay | met | ROADMAP 3c, 3d (the M7.1 hour 03:00-04:00: live, bounded and every interrupted run 182 rows, equal; 3e: no catalog event held by two candidates) | `p3` hour runs under `/spike/phase3` (scratch); `p3-live-dev-a` | scratch files only (the hour); yes (the day) | UC2 | Hive screenshot of the hour (only the day is in Hive: screenshot `uc2-counts`) |
| 12 | UC3: n_30d of three cells at the first live slot equals an independent Hive query | met | ROADMAP 5b (Hive on the course CSV: 3 / 0 / 19), `docs/results/p5a-uc3-core-check.json` | `p5b-live-b` (scratch) | yes (database `report`, external table over the course CSV of 5b) | UC3 | none (Hive screenshot `uc3-n30d`) |
| 13 | UC3: revision fixtures (M2.9 -> M3.1; an event moving between cells) | met | ROADMAP 5a, 5b; `docs/results/p5b-verdict-p5b-live-b-p5b-bounded-b.json` | `p5b-*` fixture runs (scratch) | no | UC3 | none |
| 14 | UC3: Brier and Brier skill, 2018 and 2019, mature labels | met | `docs/results/p5d-score-p5-backtest-d1.json` (skill 0.288 / 0.262) | `p5-backtest-d1` | yes | UC3 | none (Hive screenshot `uc3-forecasts` shows forecasts and base rate; the scores are in the scorer file) |
| 15 | UC3: 10-bin calibration plot for 2019 | met | `docs/figures/uc3/fig1_reliability_2019.png` | `p5-backtest-d1` | yes | UC3 | none |
| 16 | UC3: Ridgecrest cell 4-17 July 2019 with the M6.4 and M7.1 marked, and a paragraph | met | `docs/figures/p9/ridgecrest_cell_0704_0717.png` (events as lines at their origin times; slot values `docs/results/p9-ridgecrest-cell-0704-0717.json`, taken from the run's rows after the run); ROADMAP 5e (paragraph) | `p5-backtest-d1` | yes | UC3 | none |
| 17 | UC4: MAE on 2018 | met with a deviation | `docs/results/p6c-uc4-training-c1.json` (0.251, 32 rows) | none: offline training rows; `p6-val2018-a` not run | no | UC4 | a pipeline run on 2018 |
| 18 | UC4: MAE on the 2019 live window | met | `docs/results/p6e-scorer-p6-lat-m71-a.json` (0.598), `p6e-scorer-p6-lat-m64-b.json` (0.435); `p8e-14day.json` (0.994 pooled) | `p6-lat-m71-a`, `p6-lat-m64-b`; 14 live runs | yes | UC4 | none (Hive screenshot `uc4-m71`, report section 9) |
| 19 | UC4: hits, misses, false alarms for M >= 4 (alerts on DISCARDED are false) | met | as row 18; 14 days 31 / 76 / 160 | as row 18 | yes | UC4 | none (Hive screenshot `uc4-m71`) |
| 20 | UC4: median and p95 of scoring and end-to-end latency | met | `p6e-scorer-*.json` (speed 1) | `p6-lat-m71-a`, `p6-lat-m64-b` | yes | UC4 | none |
| 21 | UC4: lead time per city for the M6.4 and M7.1, blind-zone cities named | met | `docs/results/p6e-m71-a-latency.json`, `p6e-m64-b-latency.json` | as row 20 | yes | UC4 | none |
| 22 | UC4: latency budget for L = 1 s and 5 s | met with a deviation | ROADMAP 6e; `p6e-*-latency.json` | as row 20 | yes | UC4 | L = 5 s is analytic (+4 s), not measured |
| 23 | UC4: whether large events are underestimated | met | `docs/results/p6d-dev-day-bias-a.json`, `p6e-*-latency.json`, `docs/figures/uc4/fig3`, `fig4` | `p6-live-dev-a`, `p6-lat-*` | yes | UC4 | none |
| 24 | UC4: excluded training events by magnitude and station | met with a deviation | `docs/results/p9-uc4-exclusions.json` (by reason, magnitude bin, first and member station; totals 269 / 8 / 1 / 0 and 60 incomplete equal the funnel) | none (offline, tag c1) | no | UC4 | candidates without a confirmed event take the bin of their window's catalog event (21 from windows of several events); the incomplete candidates record no station |
| 25 | ML platform: one JSON model format and one scoring function | met | `src/seismic/mlplatform.py`, `conf/models/*.json` | all model runs | n/a | Storage and ML platform | none |
| 26 | ML platform: shared tables with model_name (training sets, registry, predictions, labels, evaluation) | met with a deviation | `predictions_avro` (partition `model_name`), `side/uc3_evaluation` (column `model_name`), `side/uc3_labels`, `uc3_train_*` (scratch); registry file `docs/results/p9-model-registry.tsv` (generated from `conf/models` after the runs) and its table `report.model_registry` (`sql/report/ddl-registry.sql`) | `p5-backtest-d1`, `p5c-*` | predictions yes; side tables yes; training sets scratch files only; registry yes (`report.model_registry`, 6 rows equal to the file) | Storage and ML platform | the registry table was generated from the model files after the runs, not written by them; UC4 training rows are host files |
| 27 | ML platform: one delayed-label join | met with a deviation | `src/seismic/uc3.py` (evaluation when the label arrives and again when it changes), ROADMAP 5a | `p5-backtest-d1` | yes | Storage and ML platform | UC4 has no label join in the pipeline (the scorer evaluates it) |
| 28 | ML platform: the same feature functions in training and live | met | ROADMAP 5c (`uc3.Uc3` in both), 6c (feature parity 0.0) | `p5c-*`, tag c1 | n/a | Storage and ML platform | none |
| 29 | ML platform: point-in-time training sets | met | ROADMAP 5c (versions with `available_at` <= slot), 6c (training windows, picks only confirm) | `p5c-*` | scratch files only | Storage and ML platform | none |
| 30 | Technology spike: keyed state, event-time timer on a quiet partition, live == bounded, Avro read by Hive | met | ROADMAP 1a, 1b (`transformWithStateInPandas`, RocksDB; local proof `out/logs/timer_probe_proof.txt`) | `p1` runs (scratch, removed in the 1b cleanup) | no (cleaned up) | Technology spike | a committed result file (the proof file is local) |
| 31 | Exp 1: 14 days live then bounded, compared by deterministic keys, every difference classified | met with a deviation | `docs/results/p8e-14day.json`, `docs/results/phase7-summary.md` ("14 days"), `src/replay/reconcile.py` | 28 day runs + `p7-exp1c-uc3-live` / `-bounded` | yes | Experiment 1 | per-day runs, no state across midnight; the 14-day figures are derived |
| 32 | Exp 2: one day, jitter 0 and 5, L = 1 s and 5 s; trigger and candidate counts, too-late chunks | met with a deviation | `docs/results/p7i-late-data.json`, `docs/figures/p7i/` | `p7i-a-j0l1r1` ... `p7i-d-j0l5r2` | scratch files only | Experiment 2 | one hour (40 stations, speed 20), not one day; the scorer recall of cell 5 / 1 s counts 92 picks, not 1,084 (explained, `docs/results/p9-recall-denominators.json`) |
| 33 | Exp 3: one detector rule and one model v2 with one new defaulted field, from the earliest offset beside v1 | met with a deviation | `docs/results/p7k-reprocessing-v2.json`, `p7k-v2-training.json` | `p7k-b-v2`, `p7k-b-r2`; baseline `p7-exp1b-0706-live` | scratch files only (v2); yes (baseline) | Experiment 3 | live only, no bounded v2 run |
| 34 | Exp 3: compared in Hive | met | `docs/results/p9-hive-pass.json` (exp3-v1-v2: trigger and prediction rows per rule and model version, equal to `p7k-reprocessing-v2.json`); `p7k-reprocessing-v2.json` (file copies) | as row 33 | yes (database `report` for v2, contract tables for v1) | Experiment 3 | none (Hive screenshot `exp3-v1-v2`) |
| 35 | Exp 3: switch and roll-back explained | met with a deviation | ROADMAP 4f (view `spike.triggers_current` v1 -> v2 -> v1, Dev hour) | `p4f-v2-live-a` (scratch) | scratch files only (view in database `spike`) | Experiment 3 | shown on the Dev hour of 4f, not on the 7k runs |
| 36 | Exp 3: Avro schema resolution keeps old files readable through the same Hive table | met | `docs/results/p9-hive-pass.json` (exp3-schema: `report.predictions_v2` reads the v1 files with `calibration` = uncalibrated, the v2 files with stretch, 4,470 rows each); ROADMAP 4f (synthetic) | `p7k-b-r2`, `p7k-b-v2` | yes (database `report`) | Experiment 3 | none (Hive screenshot `exp3-schema`) |
| 37 | Exp 4: live job killed during the M7.1 hour and restarted | met with a deviation | `docs/results/p7x4-fault-tolerance.json`, `docs/figures/p7x4/` | `p7x4-b-*` ... `p7x4-e-*`; reference `p7i-a-j0l1r1` | scratch files only | Experiment 4 | speed 20, scratch |
| 38 | Exp 4: shown with Hive queries | met | `docs/results/p9-hive-pass.json` (exp4-duplicates: 12 runs and the reference, 3,139 / 514 / 149 rows, 0 duplicates); `p7x4-fault-tolerance.json` (file copies) | as row 37 | yes (database `report`) | Experiment 4 | none (Hive screenshot `exp4-duplicates`) |
| 39 | Exp 4: the guarantee named | met | as row 37 (exactly-once tables, at-least-once trigger topic) | as row 37 | n/a | Experiment 4 | none |
| 40 | Exp 4: recovery time (kill to first new output) | met | as row 37 (26-29 s) | as row 37 | n/a | Experiment 4 | none |
| 41 | Exp 5: throughput of the 14 days at speed max with parallelism 1, 2, 4 on 12 partitions | partial | `docs/results/p7h-performance.json` (1, 2, 4 on one hour); `docs/results/p9-exp5-day.json` (one day: 1 and 2 completed, 4 stopped by the memory guard); `docs/results/p9-14day-uc1-throughput.json` (the 14 bounded days at `local[2]` only) | `p7h-a-avro1r1` ... `p7h-a-parquet4r3`, `p7h-c-*`; the 14 bounded evidence runs | scratch files only (hour); yes (14 days) | Experiment 5 | parallelism 1, 2, 4 on one hour and one day (4 not possible on the day in the 2 GiB container); the 14 days only at the default |
| 42 | Exp 5: latencies in the two speed-1 windows | met with a deviation | `p6e-scorer-*.json`, `p6e-*-latency.json` | `p6-lat-m71-a`, `p6-lat-m64-b` | yes | Experiment 5, UC4 | measured on the 5 Dev stations, not 40 |
| 43 | Exp 5: HDFS bytes, Avro and Parquet | met | `p7h-performance.json` (four days of Exp 1) | `p7-exp1b-*`, `p7-exp1c-0707-*` | yes | Experiment 5 | none |
| 44 | Exp 5: the time of one query, Avro and Parquet | met | `p7h-performance.json` | as row 43 | yes | Experiment 5 | none (Hive screenshot `exp5-formats` shows equal results in both formats; its time covers the whole query, the per-format times are in `p7h-performance.json`) |
| 45 | Exp 6: one `experiment_runs` row per run with all contract columns | met with a deviation | ROADMAP 4d, 7g, 8e (30 rows for the 30 evidence ids); `docs/results/p2-uc1-live-dev-a.json` (`run` block) | every evidence run | yes | Experiment 6 | aborted runs have no row by design; runs before 4d have one row per job (view `experiment_runs_by_run`); 5 evidence runs record a `-dirty` commit (report section 15) |
| 46 | Exp 6: every number in the report names its run_id | partial | `docs/report/report.md` and `tests/test_report.py` (every run id in backticks exists in the results) | all | n/a | all | not every number is checked against its run id by a test |
| 47 | Source topics `seis.waveform.chunks` (12 partitions) and `seis.catalog.feed` | met with a deviation | ROADMAP 1a (same partitioning and producers), decision to keep `seis.*` unwritten | all runs | n/a | Architecture | the fixed topic names were not used (scratch topics `p*.*` on purpose) |
| 48 | Storage: external tables under `/seismic`, BIGINT ms in Avro, TIMESTAMP in Parquet, partitions and MSCK | met | ROADMAP 4c, 4d; `sql/serving.sql`; contract DDL | all `/seismic` runs | yes | Storage and ML platform | none |
| 49 | Report: names and student numbers | met | title page of `docs/report/report.md` and the title slide (ROADMAP 9h) | n/a | n/a | title page | none |
| 50 | Report: the track and why | met | `docs/report/report.md` section 2 (three reasons and the cost) | n/a | n/a | Track choice | none |
| 51 | Report: the technology spike described | met | report section 3; ROADMAP 1a, 1b | n/a | n/a | Technology spike | none |
| 52 | Report: deployment diagram | met | report section 4 (Mermaid diagram with the memory limits of `docker/compose.override.yml`) | n/a | n/a | Architecture | none |
| 53 | Report: how to run everything | met with a deviation | `docs/runbook.md`; section 2 tested from a fresh clone on 2026-12-24 (ROADMAP 9e) | n/a | n/a | How to run | the cluster started from a clone, the 40-station download and a second computer (not tested) |
| 54 | Report: per section run_id, scorer output and Hive screenshot | met | scorer JSONs exist; all 16 screenshot queries answer and equal the committed results (`docs/results/p9-hive-pass.json`); screenshots not taken yet | all | see rows | every section | none (16 of 16 screenshots in the report, `docs/figures/hive/`) |
| 55 | Report: the hardest data problems | met | report section 16 | n/a | n/a | Hardest data problems | none |
| 56 | Report: what another track would have done differently | met | report section 17 (reasoning, not measurement) | n/a | n/a | Kafka Streams and Flink | none |
| 57 | Report: citations SCEDC doi:10.7909/C3WD3xH1 and SCSN doi:10.7914/SN/CI | met | report section 20 (SCEDC and SCSN named with their DOIs) | n/a | n/a | Data citations | none |
| 58 | Presentation: design and results | partial | `docs/presentation/slides.pptx` (9 main and 6 backup slides, from `scripts/p9_slides.py`, names on the title slide), `timeline.md`, `questions.md` (ROADMAP 9f, 9h) | n/a | n/a | slides (9f) | a full rehearsal |
| 59 | Presentation: live demo of a short window, triggers and candidates arriving, queried in Hive | met | `docs/runbook.md` section 8; ROADMAP 8i (runs A and B), 8j | `demo-20261222-231515`, `demo-20261222-232433` | database `demo` (one run at a time) | Presentation | a full rehearsal from Docker Desktop closed (9f) |

Counts: met 41, met with a deviation 15, partial 3, missing 0 (59 rows; 49 met since the names of 9h).
At 9g: met 40, met with a deviation 15, partial 3, missing 1. At 9f: met 39, met with a deviation 15, partial 4, missing 1. At 9d: met 39,
met with a deviation 15, partial 3, missing 2. At 9c: met 36, met with a deviation 15, partial 4, missing 4; at 9a: met 29,
met with a deviation 16, partial 5, missing 9.

## Differences between the requirement list of the 9a prompt and the assignment text

The list matches the assignment. The text adds or states more precisely:
- Experiment 1 compares the logical final state **including the UC3 slot features and forecasts**, with no jitter and the same
  configuration and initial state (covered: reconcile includes UC3, ROADMAP 5d and 8e).
- Experiment 3 runs v2 **as a new consumer group or application id** (the 7k runs read the baseline topics from the earliest
  offset with their own checkpoints; the report must say this is the equivalent in Spark).
- The live run uses `--speed 60` or `max` for the 14 days and `--speed 1` only in the latency windows (followed).
- Storage: tables are EXTERNAL under `/seismic/`, epoch ms in Avro, TIMESTAMP in Parquet (row 48).
- The Kappa grade covers the spike, reconciliation, v2, the ML platform and provenance; Robustness covers Experiments 2, 4 and 5.

## Gaps ranked by points at risk, with the cheapest way to close each (proposals only, nothing carried out)

Points at risk are a judgement from the grading weights (UC1-UC3 15 each, UC4 10, Kappa 15, Robustness 20, Report and demo 10),
not a measurement.

| Rank | Gap (rows) | Points at risk (judgement) | Cheapest way to close | Cost |
|---|---|---|---|---|
| 1 | **Closed 2026-12-24:** Hive screenshots for every section (54, and the screenshot column of 2-23, 31-45); 16 of 16 in the report | high: asked in every section of the report; Report 10 | query on existing files: 9c (external tables in database `report` over the `/spike` folders, SQL per screenshot) and 9d (one Hive session, owner takes the screenshots) | one session of about 40-60 min of cluster time (no job); HiveServer2 risk as in 8e (1,506 of 1,536 MiB), kept low by registering only the needed partitions and one query at a time |
| 2 | Exp 4 shown with Hive queries (38) | high: Robustness, Exp 4 asks for it literally | query on existing files: counts, distinct keys and duplicates per case and the reference in database `report` | inside the 9d session |
| 3 | Exp 3 compared in Hive (34), and switch/roll-back and schema resolution on the real v2 files (35, 36) | medium-high: Kappa | query on existing files: v1 (`/seismic`, default database) beside v2 (`/spike/phase7/p7k-b`) in Hive; a view switched v1 -> v2 -> v1 and the v2 `calibration` field read with its default for v1 files, all in database `report` | inside the 9d session |
| 4 | Exp 5 throughput on 14 days (41); 9c: the 14 days at `local[2]` added from the run logs | medium: Robustness | text only (state the hour, the repeats and why) is the cheapest; a new run of one full day (07-06, the existing topic) at parallelism 1, 2, 4 would add a day-scale figure | text: none. Day run: about 45-60 min of cluster time, UC1 memory risk at `local[4]` on a day (1,506 MiB on the hour, guard 1,900) |
| 5 | Report text: track, spike, diagram, hardest problems, other track, run_id per number (46, 50-52, 55, 56); closed in 9b and 9c except 46 | medium: Report and Kappa (spike) | text only (9b) | none |
| 6 | ML platform shared tables (26) and the UC4 label join (27); 9c: registry file and table prepared | low-medium: Kappa | text only: describe the registry as the versioned model JSON files and where each table lives; optional: a Hive table in database `report` over a Parquet copy of the model JSON files under `/spike` (no pipeline change) | text: none; option: a small host script and one table |
| 7 | Exp 1 per-day runs (31) | low-medium: Kappa (already stated as a deviation) | text only | a continuous 14-day run would take about 5.5 h of cluster time at the run C rates with day-scale memory risk: not proposed |
| 8 | Exp 2 one hour (32) | low: Robustness (the cells answer the question) | text only | a day at four cells would take several hours: not proposed |
| 9 | UC4 excluded events by magnitude and station (24); closed in 9c | low: UC4 | query on existing files: a host script over the local training rows of 6c (`out/p6c/rows-c1`, 4 files on disk, not committed) and the course `index.csv` | minutes, no cluster |
| 10 | UC3 Ridgecrest plot with the events as lines (16); closed in 9c | low: UC3 | a new figure from the committed files plus the two origin times of the course catalog (host script, the committed figure kept) | minutes, no cluster |
| 11 | UC4 L = 5 s budget measured (22) | low: UC4 | text only (the analytic +4 s adds only the longer reorder hold; other effects of L = 5 s are not measured) | a measured run would need a 1-hour speed-1 window again (about 75 min): not proposed |
| 12 | UC4 MAE 2018 through the pipeline (17) | low: UC4 | text only | needs a replay builder for the training windows: not proposed |
| 13 | Exp 5 latencies at 40 stations (42) | low | text only (7f gives 40-station lag at speed 1: 1.34-1.49 s median) | none |
| 14 | UC1 fixture runs without a run id in a result file (1); spike proof file local (30) | low | text only (cite the tests and the ROADMAP) | none |
| 15 | Names and student numbers (49, **closed in 9h**); slides (58); clean-clone check (53); full rehearsal (59) | required, no points at risk if done | owner (49), 9e, 9f | 9e: done on 2026-12-24 up to the tests, without the cluster (runbook section 2); 9f: one full rehearsal of about 10 min from Docker Desktop closed |
