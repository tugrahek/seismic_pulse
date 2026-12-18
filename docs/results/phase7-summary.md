# Phase 7 summary: scorer integration and evaluation

Scope: steps 7a to 7k of Phase 7 (plan approved 2026-12-16), the five experiments of course section 5 that were run in this phase, and the defaults the pipeline has after it.
Every number below is taken from a committed result file under `docs/results/` or from the Phase 7 sections of [`../ROADMAP.md`](../ROADMAP.md); the source of each table is named under it.
Where a number exists only in the ROADMAP it is marked "ROADMAP". All runs are scratch runs (`p6.*` topics, `/spike`) except the Experiment 1 runs and Phase 6 runs, which are in `/seismic` (append-only).
Time is UTC. "40 st" means the 40 stations of the full tier. Experiments are numbered as in the ROADMAP: Experiment 1 = 7g, Experiment 2 = late data (7j, files named `p7i*`), Experiment 3 = 7k, Experiment 4 = fault tolerance (7i, files named `p7x4*`), Experiment 5 = 7h.

| Step | Content | Result file | Status |
|---|---|---|---|
| 7a | wording fix | ROADMAP | done |
| 7b | UC1 analysis of existing logs | [`p7b-uc1-analysis.json`](p7b-uc1-analysis.json) | done |
| 7c | UC1 probe (memory and batch cost) | [`p7c-probe.json`](p7c-probe.json) | done |
| 7d | UC1 fix candidates | [`p7d-fixes.json`](p7d-fixes.json) | done |
| 7e | full-tier readiness | [`p7e-measure.json`](p7e-measure.json) | done |
| 7f | gate runs at 5 and 40 stations, run C | [`p7f-measure.json`](p7f-measure.json) | done, A3 accepted as a deviation |
| 7g | Experiment 1 (reconciliation, 4 days) with Experiment 6 (provenance) | ROADMAP | done |
| 7h | Experiment 5 (performance) | [`p7h-performance.json`](p7h-performance.json) | done |
| 7i | Experiment 4 (fault tolerance) | [`p7x4-fault-tolerance.json`](p7x4-fault-tolerance.json) | done |
| 7j | Experiment 2 (late data) | [`p7i-late-data.json`](p7i-late-data.json) | done |
| 7k | Experiment 3 (reprocessing with v2) | [`p7k-reprocessing-v2.json`](p7k-reprocessing-v2.json), [`p7k-v2-training.json`](p7k-v2-training.json) | done, v2 not adopted |
| 7l | this document | | done |

## 7a. Wording fix

- Question: is the provenance of the "Kafka exit code 137 on `compose stop`" line correct?
- Setup: documentation only, no run, no cluster.
- Result: the line was corrected. It was observed in the Phase 6b report on `compose stop`; no committed result file records it (ROADMAP, Phase 6 open items).
- Decision: the item is carried to Phase 9 as "to be measured".
- Deviations: none.

## 7b. UC1 analysis of existing logs

- Question: why does UC1 lag by about 7 s and why does its container reach 2,014 of 2,048 MiB at 5 stations?
- Setup: no cluster, nothing rerun. Logs of the runs `p6-lat-m71-a`, `p6-lat-m64-b`, `p6-live-dev-a` and `p4-live-dev-a`, each named with its SHA-256.
- Source: [`p7b-uc1-analysis.json`](p7b-uc1-analysis.json) (ROADMAP, Phase 7b results).

| Figure | M7.1 hour (`p6-lat-m71-a`) | M6.4 hour (`p6-lat-m64-b`) |
|---|---|---|
| Batch duration, median | 5,274.5 ms | 6,094 ms |
| Messages per batch, median | 90 | 102 |
| Lag over batch duration, median / p95 | 1.35 / 1.46 | 1.06 / 1.24 |
| Memory peak | 2,014.2 MiB | 2,004.0 MiB |
| Idle memory before the data, median | 850 MiB | 933 MiB |
| Floor slope after the first 30 % | 1.07 MiB/min (r2 0.008) | 1.11 MiB/min (r2 0.010) |

- Reading: the logs show no memory trend (the Phase 7 plan's reading of a late growth is withdrawn). They cannot say which component holds the memory, where the seconds of a batch go, or how the cost grows with stations. The cost-per-message fit is confounded (correlation of a batch's messages with the previous batch's duration 0.84 and 0.87).
- Decision: design the 7c probe (hypotheses H1 to H7 with a reading that confirms or rules out each).
- Deviations: none.

## 7c. UC1 probe

- Question: where do a UC1 batch's seconds and the container's memory go?
- Setup: scratch only (`p6-p7c-*` run ids, `p6.p7c-*` topics, `/spike/phase7`). 35 more station files of 2019-07-06 (516,358,144 bytes) give the 40-station hour 02:45-03:45: 135,000 chunks, 178,200 messages, 49.5 messages/s (17.0 at 5 stations). Batch sizes 17, 136, 500 and 1,000 messages; 5, 10, 20 stations; one 30-minute real-speed run at 5 stations. Code `279b7ec` plus instrumentation, which is off by default.
- Source: [`p7c-probe.json`](p7c-probe.json) (ROADMAP, Phase 7c results).

| Batch size (messages) | 17 | 136 | 500 | 1,000 |
|---|---|---|---|---|
| Batch duration, median (ms) | 3,762 | 2,708 | 4,036 | 3,736 |

| Hypothesis | Verdict |
|---|---|
| H1 tmpfs `/tmp` | ruled out (+8 MiB from idle) |
| H2 driver heap retention | open |
| H3 Python workers | open (worker RSS up to 326 MiB but flat) |
| H4 RocksDB native memory | confirmed by its reading, but it points at glibc allocator arenas (157-160 blocks of 64 MiB hold 593-683 MiB resident) |
| H5 page cache | ruled out (0.1 MiB) |
| H6 fixed cost per batch | confirmed (0.7 % between 17 and 1,000 messages; `addBatch` is 89.6 % or more of the duration) |
| H7 state per station | ruled out (Python work per batch 1,645, 1,609, 1,620 ms at 5, 10, 20 stations) |

- Other figures: real speed at 5 stations, batch median 6,828 ms (p95 8,299 ms); memory at the 1,804 MiB peak: JVM anonymous 1,464, Python 266, tmpfs 64 MiB; container peaks 1,691-1,968 MiB of 2,048. The sampler added +4.1 % to the median batch (limit 10 %).
- Flag-off proof: the bounded replay of 61,200 messages gives identical rows on `279b7ec` and on the instrumented code (460 triggers, 295 health rows, 230 feature records, 24 clocks).
- Decision: candidates for 7d in order of evidence: cap the allocator arenas, a smaller driver heap, cheaper state commits.
- Deviations: the first baseline run stopped at start (runner path error) and was repeated; a short event-log session was added.

## 7d. UC1 fix candidates

- Question: which of the candidate fixes lowers memory and lag without changing results?
- Setup: scratch only (`p6.p7d-*` topics). 12-minute real-speed slice at 5 stations per candidate; gate runs of 5 idle minutes then 30 minutes of data at speed 1, at 5 and 40 stations. Code `0922dd6` plus the 7d changes.
- Source: [`p7d-fixes.json`](p7d-fixes.json) (ROADMAP, Phase 7d results).

| Candidate (5 stations, 12 min) | Batch median / p95 (ms) | State commit (ms, summed) | Container peak (MiB) | Lag median / p95 (s) |
|---|---|---|---|---|
| baseline `l0` | 6,125 / 8,045 | 2,810 | 1,767 | 8.00 / 11.09 |
| F1 2 arenas | 5,391 / 6,493 | 1,946 | 1,525 | 6.50 / 9.98 |
| F1 4 arenas | 5,666 / 6,706 | 2,339 | 1,573 | 5.65 / 9.25 |
| F2a 2 arenas + changelog checkpointing | 5,218 / 6,238 | 1,362 | 1,460 | 6.65 / 9.01 |
| F2b + 4 shuffle partitions | 4,098 / 5,012 | 464 | 1,339 | 4.86 / 6.87 |
| F2b + fetch wait 10 ms (diagnostic) | 1,689 / 2,564 | 850 | 1,557 | 1.97 / 3.14 |

- Cause of the real-speed slowness: the Kafka read stage takes 2,779 ms at real speed and 45 ms prefilled; with `fetch.max.wait.ms` 10 (default 500) it takes 111 ms.
- Correctness: the bounded replay of the kept 61,200 messages on the new defaults gives the same rows as the 7c replay (460 triggers, 295 health rows, 230 feature records, 24 clocks), with 4 state partitions against 12.
- Decision: keep 2 arenas, changelog checkpointing and 4 shuffle partitions as UC1 defaults (F3, a smaller heap, was not needed in 7d); adopt `fetch.max.wait.ms=10` as a default on 2026-12-17 (flipped in 7e).
- Deviations: the literal 20-minute slope of the gate does not suit a sawtooth of 100-300 MiB; the 3-minute minima slope is reported beside it.

## 7e. Full-tier readiness

- Question: do the defaults hold at 40 stations, and how long do the experiments take?
- Setup: scratch only (`p6.p7e-*` topics, `/spike/phase7/p7e-*`). Data: 40 files of 2019-07-04 (465.7 MB). Throughput at `--speed max` on the hour 2019-07-06 02:45-03:45 (178,200 messages) and on four hours 2019-07-04 17:00-21:00 (712,607 messages); a gate run at real speed 02:55-03:25 (89,100 messages, 49.5/s). Code `1ad7c57` plus the 7e changes.
- Source: [`p7e-measure.json`](p7e-measure.json) (ROADMAP, Phase 7e results).

| Measurement | One hour | Four hours |
|---|---|---|
| Producers | 85 s (2,097 msg/s) | 160 s (4,454 msg/s) |
| UC1 bounded msg/s (without first batch) | 6,638 (10,222) | 9,194 (10,532) |
| UC1 bounded batch median / p95 (ms) | 4,249 / 4,283 | 4,466 / 5,199 |
| UC1 peak (bounded) | 1,279 MiB | 1,462 MiB |

| Gate at real speed, 40 st | Value | Limit |
|---|---|---|
| UC1 peak | 1,476 MiB | 1,800 |
| Literal slope, last 20 min | -34 MiB per 10 min | |
| Minima slope | -93 (a fall) | one-sided, rise above +20 fails |
| Lag median / p95 | 1.54 / 2.88 s | 3.0 / 5.0 |
| UC2+UC4 peak | 1,714 MiB | 1,900 |

- Hour-boundary pause: UC1 is idle 37 s from 302 s after the wall zero (the hour boundary is at 300 s); the reference producer loads the next hour of all stations then. The 24.9 s lag maximum of 7d is not UC1: it comes from the burst after a pause.
- Decisions (2026-12-17): one-sided slope reading (a fall after the warm-up passes); Experiment 1 runs 4 days; no remedy for the pause, one diagnostic run in 7f; `fetch.max.wait.ms=10` is the default.
- Deviations: none beyond the decisions above.

## 7f. Gate runs at 5 and 40 stations, run C

- Question: does the full chain pass the gate for an hour at real speed with 40 stations, and does a whole day at max speed complete?
- Setup: 2019-07-06 02:45-03:45, 40 st, speed 1 (runs A, A2, A3; run B 02:55-03:25); run C 2019-07-04, 40 st, `--speed max`, UC3 over the full catalog feed (797,911 messages), Hive, reconcile, scorer. Run C ran on code `900203b`.
- Source: [`p7f-measure.json`](p7f-measure.json) (ROADMAP, Phase 7f results).
- Gate: UC1 peak <= 1,800 MiB with a flat (one-sided) last 20 minutes, lag median <= 3.0 s and p95 <= 5.0 s, UC2+UC4 peak <= 1,900 MiB, stack < 5.5 GiB without producers, 0 OOM, no restart.

| Run | Setting | UC1 peak (MiB) | Lag median / p95 (s) | Result |
|---|---|---|---|---|
| A | producers 512m, HiveServer2 on | 1,560 | 2.07 / 66.8 | slowdown, cause unproven |
| B | 02:55-03:25, producers 768m, no HiveServer2 | 1,591 | 1.54 / 2.97 | passes (strict slope reading fails by the fall) |
| A2 | producers 768m | 1,826 | 1.49 / 2.62 | fails UC1: peak above 1,800, minima slope +188 per 10 min |
| A3 | + UC1 heap 640m | 1,603 | 1.34 / 2.37 | fails the minima slope only (+96); accepted as a documented deviation |

- Decision (2026-12-17): producers 768m by default; UC1 driver heap 640m by default; the gate is unchanged. A3 accepted as a documented deviation (heap flat, JVM native growth about +150 MiB an hour, peak 1,603 of 2,048, no rerun).
- Pause at the hour boundary: 255 s (run A), 37 s (7e), 13.3 s (B), 13.5 s (A2), 10.6 s (A3).
- Run C results (day 2019-07-04, live then bounded): 4,276,481 waveform messages, UC1 live chain 401 s, bounded UC1 383 s; UC3 live 633 s and bounded 381 s; reconcile 0 differences for the chain and for UC3. Scorer on the live chain run: UC1 17,405 triggers, precision 0.219, recall 0.370; UC2 1,845 candidates, catalog recall 0.749; UC4 MAE 0.728 (4 hits, 12 misses, 42 false alarms); UC3 skill 0.288 (2018) and 0.262 (2019), n 204,400 each.
- Deviations: the `$hive` variable bug of the serve stage (first attempt stopped by hand, fixed with a test); the first `MSCK REPAIR TABLE` of the 730-partition UC3 table raised `RetryException` after registering all partitions (as in Phase 5d); the events file lost lines when a `tail -f` held it (A3).

## 7g. Experiment 1: reconciliation of live and bounded, 4 days (with Experiment 6, provenance)

- Question: do the live run and the bounded run (same code, canonical input) give the same logical state, and what does the scorer say at 40 stations?
- Setup: days 2019-07-04 to 2019-07-07, 40 st, `--speed max`, one live session then one bounded session per day (split sessions after the first start was aborted), UC3 over the full period; run ids `p7-exp1b-0704` to `p7-exp1b-0706` and `p7-exp1c-0707` (each `-live` and `-bounded`), `p7-exp1c-uc3-live` / `-bounded`. Into `/seismic`. Code `0d1f4a4` (plus the periodic GC default for 07-07).
- Source: ROADMAP, Phase 7g sections ("7g Experiment 1 with split sessions", "7g revision 2, step 2", "7g DONE"). There is no separate result file for this experiment.

| Day | Triggers | Candidates | Matches | UC1 precision | UC1 recall | UC2 recall (M2.5, 100 km) | UC4 MAE | UC4 hits |
|---|---|---|---|---|---|---|---|---|
| 2019-07-04 | 34,810 | 1,845 | 413 | 0.219 | 0.370 | 0.749 | 0.728 | 4 |
| 2019-07-05 | 67,486 | 3,200 | 1,487 | 0.385 | 0.327 | 0.917 | 1.197 | 1 |
| 2019-07-06 | 84,831 | 4,112 | 2,083 | 0.252 | 0.425 | 0.715 | 0.675 | 24 |
| 2019-07-07 | 74,216 | 3,817 | 1,227 | 0.219 | 0.508 | 0.974 | 0.753 | 1 |

- Reconcile: 0 differences per day and for UC3; the scorer gives the same result for the live and the bounded run of every day; Hive counts equal the exports; `experiment_runs` has 10 rows. UC3: Brier skill 0.288 (2018) and 0.262 (2019), n 204,400 each.
- `/seismic` over the whole experiment: 8,317 new files, 1,492 new folders, nothing removed, nothing changed (size, time, HDFS checksum).
- Cluster time: days 07-04 to 07-06 49 minutes in 6 sessions (UC1 peaks 1,611-1,842 MiB, guard never fired); 07-07 live 28.1 and bounded 17.1 minutes; UC3 22.1 minutes; serve session 134.8 minutes (6,000 s of it scoring on a busy host).
- Decisions: 4 days instead of 14 (2026-12-17); split live and bounded sessions after the aborted first start; `spark.cleaner.periodicGC.interval` 1 minute as the UC1 default (way back in the defaults table below); the 40-minute session cap applies to cluster stages, host scorer time is excluded.
- Deviations (aborted runs listed in the table below): the bounded UC1 of day 1 was stopped by the memory guard at 1,907.7 MiB; the live session of 07-07 died with `No space left on device` in a 512 MiB tmpfs (block files 479 MiB); diagnostic D1 located the mechanism (tmpfs block files cleaned late, driver GC behaviour unexplained for that one sample).
- Open (carried): the scorer figures at 40 stations (UC1 precision 0.219-0.385, UC4 MAE 0.675-1.197) are day-scale figures of live runs and still need to be interpreted in the report.

## 7h. Experiment 5: performance

- Question: how do parallelism and the output format change throughput?
- Setup: one 40-station hour 2019-07-06 02:45-03:45 (178,200 waveform messages, 681 catalog messages) produced once at `--speed max` (28 s); UC1 at `local[1]`, `local[2]`, `local[4]`, live (Avro) and bounded (Parquet), 3 repeats in rotated order; UC3 backtest over 797,911 messages (live at `local[1]`, bounded at 1, 2, 4, one run each); format: HDFS bytes of the four days of Experiment 1, Hive aggregates per table, library-level write and read of 84,831 trigger rows. Code `39888da` plus the harness. Scratch only.
- Source: [`p7h-performance.json`](p7h-performance.json) (ROADMAP, Phase 7h results).

| UC1 setting | Wall (s) | msg/s of wall time | msg/s over the span | Batch median (s) | UC1 peak (MiB) |
|---|---|---|---|---|---|
| `local[1]` | 46-50 | 3,550-3,890 | 4,630-5,120 | 6.3-7.7 | 993-1,107 |
| `local[2]` | 35-40 | 4,420-5,050 | 6,140-7,310 | 3.8-5.2 | 1,135-1,276 |
| `local[4]` | 33-41 | 4,400-5,320 | 7,250-8,280 | 3.7-4.2 | 1,362-1,506 |

| Format, four days | Triggers | Station health | Candidates | Predictions |
|---|---|---|---|---|
| Avro (MB) | 6.13 | 1.12 | 1.23 | 10.64 |
| Parquet (MB) | 11.50 | 1.68 | 1.04 | 12.70 |
| Hive aggregate, Avro (s) | 13.35 | 12.88 | 10.94 | |
| Hive aggregate, Parquet (s) | 7.71 | 8.80 | 6.38 | |

- Reading: from 1 to 2 threads +26 % messages per second of wall time; from 2 to 4 threads +6 %, inside the repeat spread (about 25 s of JVM, Spark and Python start-up dominate a 4-batch hour). UC3 shows no thread effect (single runs). Avro against Parquet shows no difference end to end; Parquet is larger on disk for three of four tables (TIMESTAMP twin columns and a footer per micro-batch file) and the Hive read is 1.8-2.6 times faster net of the 3.52 s client cost.
- Row equality: 22 of 22 comparisons equal against the parallelism-1 Avro baseline.
- Decision: no default changes (`local[2]` stays); `SPARK_LOCAL_CORES` is a switch only.
- Deviations: UC3 live only at `local[1]`; the 4-hour slice was not run; host CPU at the start of the sessions 31-78 %, cause unknown; write time only through a Python-library stand-in.
- Figures: ![UC1 throughput by parallelism](../figures/p7h/uc1_throughput_by_parallelism.png) ![UC1 memory peak by parallelism](../figures/p7h/memory_peak_by_parallelism.png) ![UC3 wall time by parallelism](../figures/p7h/uc3_wall_time_by_parallelism.png) ![Avro against Parquet](../figures/p7h/avro_against_parquet.png)

## 7i. Experiment 4: fault tolerance

- Question: after a kill or a stop of a live job during the M7.1 burst and a restart with the same run id, is any trigger, candidate, alert or forecast lost or duplicated, and how long is the recovery?
- Setup: 2019-07-06 02:45-03:45, 40 st, speed 20, baseline cell jitter 0 and L 1 s; 9 planned cases (kill -9, graceful stop, kill during the table write, each on UC1 and on UC2+UC4) plus a rerun of `uc1killcommit`; run ids `p7x4-<tag>-<case>`; scratch only, nothing in `/seismic`. Code `b590565` plus the harness. Verification by HDFS exports and the course reconcile tool (as in 1b/3d/6b), no Hive query.
- Source: [`p7x4-fault-tolerance.json`](p7x4-fault-tolerance.json) (ROADMAP, "7i DONE").

| Result | Value |
|---|---|
| Runs row-equal to the uninterrupted run, 9 tables | all 12 |
| Reconcile differences | 0 |
| Kill -9: kill to first output | 26-29 s |
| Restart to caught up | 31-44 s |
| Graceful stop takes | 12 s (UC1), 36 s (UC2+UC4) |
| Repeated trigger-topic messages | 5 (`uc1killfile`), 137 (`uc1killcommit`), 0 elsewhere |

- Guarantee named: exactly-once in all tables (source offsets and the sink's commit log in the checkpoint); at-least-once on the trigger topic (UC1 publishes a batch before it is committed, so a kill between the two repeats that batch's messages; UC2+UC4 absorbs the repeats); nothing missing against the uninterrupted run.
- Deviations: session a aborted (log redirect delay); 2 missed kills in session b kept as uninterrupted controls; `uc1killcommit` (d) missed, (e) hit; `uc1kill9r2` is a repeat run with rows equal but the stage not proven (the killed batch held no burst trigger), not rerun; cluster time about 110 minutes (estimate 81-100).
- Figures: ![Recovery times](../figures/p7x4/recovery_times.png) ![UC1 lag around the interruption](../figures/p7x4/uc1_lag_around_the_interruption.png) ![Rows and repeats](../figures/p7x4/rows_and_repeats.png)

## 7j. Experiment 2: late-data sensitivity

- Question: how do replay jitter and the reorder lateness L change counts, scores and lag?
- Setup: 2019-07-06 02:45-03:45, 40 st (178,200 waveform messages), speed 20; jitter 0 and 5 s times L 1 s and 5 s; 2 repeats per cell (repeat 2 row-identical to repeat 1, repeat 1 scored). The deliverable said one day; a day at speed 20 is 72 minutes a cell, so one hour was used. Code `7ad9e2d` plus the harness. Scratch only.
- Source: [`p7i-late-data.json`](p7i-late-data.json) (ROADMAP, Phase 7j results).

| Cell (jitter / L) | Late chunks | Triggers ON / OFF | Candidates | Predictions | UC1 P / R | UC2 catalog recall | UC4 MAE |
|---|---|---|---|---|---|---|---|
| 0 / 1 s | 0 | 1,571 / 1,568 | 149 | 149 | 0.228 / 0.330 | 0.561 | 0.683 |
| 0 / 5 s | 0 | 1,570 / 1,560 | 149 | 148 | 0.228 / 0.330 | 0.561 | 0.683 |
| 5 / 1 s | 42,470 (31.5 % of 134,966) | 71 / 52 | 0 | 0 | 0.141 / 0.109 | 0 | none |
| 5 / 5 s | 0 | equal to baseline | 149 | 149 | 0.228 / 0.330 | 0.561 | 0.683 |

- Reading: with L smaller than the jitter a third of the chunks arrive behind the reorder buffer and are dropped and counted, which removes 95 % of the triggers and with them every candidate and prediction. L = 5 s covers the whole jitter and the output equals the no-jitter baseline (only `mean_delay_ms`, 1,994 ms on average, differs). At jitter 0 the 9 triggers that L = 5 s lacks lie at the end of the slice (the buffer holds the last L seconds back; an end-of-stream effect, not late data). The lag cost of L is not visible at speed 20.
- Baseline equality: jitter 0 / L 1 s equals the 7h rows of the same slice.
- Deviations: one hour instead of one day; speed 20, so the lag is not comparable with the real-time 6e/7f figures; host CPU at the start of the sessions 49-95 %, cause unknown; the 150 s lead was longer than needed.
- Figures: ![Late chunks and counts](../figures/p7i/late_chunks_and_counts.png) ![Scorer by cell](../figures/p7i/scorer_by_cell.png) ![Lag and memory by cell](../figures/p7i/lag_and_memory_by_cell.png)

## 7k. Experiment 3: reprocessing with v2

- Question: what changes when the detector rule and one model are replaced by v2 and the day is reprocessed from the earliest offset beside v1?
- Setup: 2019-07-06, 40 st. v2 runs read the baseline's own topics `p6.p7g-c-0706.waveform.chunks` (4,234,578 messages) and `p6.p7g-c-0706.catalog.feed` (8,185) from the earliest offset in live mode; run `p7k-b-v2` (rules v2 + `eew_magnitude` v2) and `p7k-b-r2` (rules v2 + `eew_magnitude` v1, to separate the two effects); baseline v1 is the committed Experiment 1 run `p7-exp1b-0706-live`, not rerun. Scratch only (`/spike/phase7/p7k-b`), nothing in `/seismic`. Code `d1d0acb` plus the 7k harness.
- v2 definitions: rules v2 = `conf/rules.v2.json` (ON threshold 3.5, v1: 4.0). `eew_magnitude` v2 = the v1 estimate stretched around the training mean magnitude (s = 1.75, chosen on the 2018 validation by the balanced MAE over magnitude bins from the grid 1.0, 1.25, 1.5, 1.75, 2.0; no 2019 data); one new defaulted prediction field `calibration` (default "uncalibrated"), active only through the `prediction_field` key of the model JSON (v1 schema and outputs unchanged; motivated by course section 5.3). Training is host NumPy and reproduces the v1 MLlib fit to 5.5e-13.
- Source: [`p7k-reprocessing-v2.json`](p7k-reprocessing-v2.json) and [`p7k-v2-training.json`](p7k-v2-training.json).

| 2018 validation of the stretch (32 rows) | MAE | Balanced MAE |
|---|---|---|
| s = 1.0 (v1) | 0.251 | 0.345 |
| s = 1.25 | 0.249 | 0.293 |
| s = 1.5 | 0.254 | 0.248 |
| s = 1.75 (v2) | 0.265 | 0.214 |
| s = 2.0 | 0.292 | 0.217 |

| 2019-07-06 | Baseline v1 | r2 (rules v2) | v2 (rules v2 + model v2) |
|---|---|---|---|
| Trigger rows (ON + OFF) | 84,831 | 95,424 | 95,424 |
| UC1 precision / recall | 0.252 / 0.425 | 0.237 / 0.449 | 0.237 / 0.449 |
| UC2 candidates | 4,112 | 4,483 | 4,483 |
| UC2 catalog recall (M2.5, 100 km) | 0.715 | 0.744 | 0.744 |
| UC2 false candidates per day | 1,344 | 1,610 | 1,610 |
| UC4 predictions | 4,100 | 4,470 | 4,470 |
| UC4 MAE (matched) | 0.675 | 0.686 | 0.713 |
| UC4 hits / misses / false alarms | 24 / 48 / 95 | 21 / 51 / 105 | 40 / 32 / 454 |
| M7.1 estimate (catalog 7.1) | 4.76 | 4.76 | 6.09 |
| UC1 / UC2+UC4 container peak (MiB) | 1,660 / not recorded in the ROADMAP | 1,605 / 1,621 | 1,656 / 1,790 |

- Row level: station health (57,560 rows) and late triggers equal the baseline; triggers, candidates, transitions, features, unscored and predictions differ (the rule-affected tables); v2 against r2 differs in `predictions_avro` only (4,470 values, 368 alert flags). Both runs consumed their topics completely (4,234,578 of 4,234,578; 152,358 of 152,358 on the UC2+UC4 side). Reconcile against the baseline is not zero by design (the rule changes the logic).
- Reading: the stretch raises the large-event estimates (M7.1 4.76 to 6.09, hits 21 to 40) but overestimates every bin below magnitude 4 by about +0.4, false alarms rise 105 to 454 and the MAE 0.686 to 0.713.
- Decision: v2 is a documented trade-off and is not adopted; defaults stay rules v1 and `eew_magnitude` v1; no further tuning. Lesson: the 2018 validation (matched events only, one row at magnitude 4 or above) could not see the false-alarm cost.
- Deviations: no bounded v2 run (live-against-bounded reconcile not run; full topic consumption shown instead); tag a aborted (argument split, nothing written); the M6.4 (2019-07-04) is outside the day; v2 latencies come from a backlog read and are not comparable; the 2018 4.0+ bin is one row.

## Aborted runs, not evidence

| Run id | What happened | Files left behind |
|---|---|---|
| `p6-lat-m64-a` | host went on battery and slept during the replay; UC1 failed with a Kafka timeout (Phase 6e) | 86 files in `/seismic`, no `experiment_runs` row |
| `p7-exp1-0704-live` | first start of Experiment 1; the live chain ran through but the bounded UC1 of the same session was stopped by the memory guard | 86 files in each of 6 tables and 2 segment files in `/seismic`, no `experiment_runs` row |
| `p7-exp1-0704-bounded` | stopped by the UC1 memory guard at 1,907.7 MiB after 59 of 86 batches | 59 files each in `bounded/triggers_avro` and `bounded/station_health_avro`, no `experiment_runs` row |
| `p7-exp1b-0707-live` | UC1 died with `No space left on device` (512 MiB tmpfs full) after 46 of 86 batches | 281 files in `/seismic`, no `experiment_runs` row |
| 7i session a | log redirect delay; scratch only | nothing in `/seismic` |
| 7k tag a | script argument split, nothing started; scratch only | nothing in `/seismic` |

The files in `/seismic` stay there (append-only); the aborted run ids are not exported, registered, reconciled or scored. Source: ROADMAP (Phase 6e results; Phase 7g sections; Phase 7i and 7k deviations).

## Current defaults after Phase 7

| Setting | Default now | Way back | Introduced |
|---|---|---|---|
| Reference producers memory | 768m | `REPLAY_MEMORY=512m` (`scripts/replay.ps1`) | 7f |
| UC1 driver heap | 640m (other jobs 896m) | `SPARK_DRIVER_MEMORY=896m` | 7f (F3 of 7d) |
| glibc malloc arenas of UC1 | 2 (`MALLOC_ARENA_MAX=2`) | `SPARK_MALLOC_ARENA_MAX=default` | 7d |
| RocksDB changelog checkpointing | on | `--no-changelog-checkpointing` | 7d |
| UC1 shuffle (state) partitions | 4 | `--shuffle-partitions 12` | 7d |
| Kafka consumer `fetch.max.wait.ms` | 10 | `--kafka-fetch-max-wait-ms 500` | 7e |
| `spark.cleaner.periodicGC.interval` | 1 minute | `--cleaner-periodic-gc-interval 30min` | 7g |
| Detector rules | `conf/rules.v1.json` (ON threshold 4.0), byte-identical | v2 only via `--config /work/conf/rules.v2.json` | 7k decision: v2 not adopted |
| `eew_magnitude` | v1 | v2 only via `--model /work/conf/models/eew_magnitude.v2.json` | 7k decision: v2 not adopted |
| Local task threads | `local[2]` | `SPARK_LOCAL_CORES` (1 to 99) | 7h: switch only, default unchanged |

Source: ROADMAP (Phase 7d, 7e, 7f, 7g, 7h and 7k sections).

## Reading guide and limits

- Experiment 1 gives the numbers for the final tables; its scorer figures are day-scale figures of live runs at 40 stations (see the open item under 7g).
- Experiments 2, 3 and 4 use one 40-station hour or day; Experiment 5 uses one hour per cell (4 batches), which hides the gain from 2 to 4 threads under the start-up cost.
- Scorer latencies at `--speed max` or from a backlog are not real-time figures.
- The plan said 14 days for Experiment 1 and the performance day set; 4 days were run (decision of 2026-12-17).
