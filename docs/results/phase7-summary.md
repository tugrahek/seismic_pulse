# Phase 7 summary: scorer integration and evaluation

Scope: steps 7a to 7k of Phase 7 (and, since Phase 8f, the section "14 days" for Experiment 1) (plan approved 2026-12-16), the five experiments of course section 5 that were run in this phase, and the defaults the pipeline has after it.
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
| 8f | Experiment 1 at 14 days (section "14 days") | [`p8e-14day.json`](p8e-14day.json), figures in [`../figures/p8e/`](../figures/p8e/) | done |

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

## 14 days (Phase 8d to 8f): Experiment 1 completed

- Question: the plan of Experiment 1 asked for 14 days; 4 were run in 7g. Phase 8 ran the other 10 days, so that the 40-station Kappa pipeline now has one live and one bounded run for each of the 14 days 2019-07-04 to 2019-07-17, plus the UC3 runs.
- Setup: per-day runs into `/seismic` (run ids `p7-exp1b-<MMDD>`, `p7-exp1c-0707`, `p8-<MMDD>`, `p8b-<MMDD>`, each `-live` and `-bounded`), UC3 `p7-exp1c-uc3-live` / `-bounded`: 30 evidence run ids. One serve session (tag `k`: one export of `/seismic`, Hive registration, counts and reconcile), then scoring with the unmodified course scorer on the host with the cluster stopped (`--uc 1,2,4`, one window per day).
- Source: [`p8e-14day.json`](p8e-14day.json) (made by `scripts/p8f_results.py` from the scorer JSONs, the reconcile JSONs and the serve logs; it lists the SHA-256 of all 44 source files) and the ROADMAP sections 8d to 8f. Figures: [`../figures/p8e/`](../figures/p8e/), made by `scripts/p8f_figures.py` from that file only.

### The 14 live runs

UC1 triggers, picks and matched are the scorer's figures (triggers are the `TRIGGER_ON` rows; 841,196 rows of `triggers_avro` in Hive over the 14 live runs also hold the OFF rows). Precision = matched / triggers, recall = matched / picks. UC2 matched rate = candidates matched to an official event / candidates that are not discarded; false candidates per day = the others; M2.5 recall = catalog events of magnitude 2.5 or more within 100 km of the array centre that a matched candidate found / all such events; time to match is the median in seconds. UC4 hits, misses and false alarms are defined in the note below the table.

| Day | Run id | UC1 triggers | UC1 picks | UC1 matched | UC1 precision | UC1 recall | UC2 candidates | UC2 matched rate | UC2 false candidates per day | UC2 M2.5 recall | UC2 time to match, median s | UC4 predictions | UC4 MAE | UC4 hits | UC4 misses | UC4 false alarms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2019-07-04 | `p7-exp1b-0704-live` | 17,405 | 10,316 | 3,817 | 0.219 | 0.370 | 1,845 | 0.377 | 700.0 | 0.749 | 420 | 1,845 | 0.728 | 4 | 12 | 42 |
| 2019-07-05 | `p7-exp1b-0705-live` | 33,743 | 39,693 | 12,984 | 0.385 | 0.327 | 3,200 | 0.587 | 1,075.0 | 0.917 | 554 | 3,200 | 1.197 | 1 | 3 | 3 |
| 2019-07-06 | `p7-exp1b-0706-live` | 42,431 | 25,175 | 10,699 | 0.252 | 0.425 | 4,112 | 0.611 | 1,344.0 | 0.715 | 542 | 4,100 | 0.675 | 24 | 48 | 95 |
| 2019-07-07 | `p7-exp1c-0707-live` | 37,118 | 15,998 | 8,125 | 0.219 | 0.508 | 3,817 | 0.393 | 1,926.0 | 0.974 | 577 | 3,812 | 0.753 | 1 | 1 | 2 |
| 2019-07-08 | `p8-0708-live` | 35,070 | 17,004 | 8,394 | 0.239 | 0.494 | 3,832 | 0.351 | 2,074.0 | 0.963 | 519 | 3,832 | 0.874 | 0 | 0 | 0 |
| 2019-07-09 | `p8-0709-live` | 32,527 | 18,569 | 8,638 | 0.266 | 0.465 | 3,633 | 0.457 | 1,609.0 | 0.944 | 544 | 3,633 | 1.099 | 0 | 0 | 0 |
| 2019-07-10 | `p8-0710-live` | 32,653 | 18,716 | 8,743 | 0.268 | 0.467 | 3,740 | 0.448 | 1,686.0 | 0.962 | 522 | 3,740 | 1.114 | 0 | 4 | 6 |
| 2019-07-11 | `p8-0711-live` | 30,484 | 14,680 | 7,461 | 0.245 | 0.508 | 3,485 | 0.419 | 1,648.0 | 0.922 | 538 | 3,485 | 1.104 | 0 | 5 | 2 |
| 2019-07-12 | `p8-0712-live` | 29,339 | 13,964 | 7,184 | 0.245 | 0.514 | 3,494 | 0.436 | 1,525.0 | 0.868 | 567 | 3,494 | 1.154 | 1 | 0 | 3 |
| 2019-07-13 | `p8-0713-live` | 26,631 | 9,691 | 5,868 | 0.220 | 0.606 | 3,243 | 0.295 | 1,765.0 | 0.969 | 538 | 3,243 | 1.068 | 0 | 0 | 0 |
| 2019-07-14 | `p8-0714-live` | 26,456 | 8,496 | 5,380 | 0.203 | 0.633 | 3,216 | 0.265 | 1,831.0 | 1.000 | 534 | 3,216 | 1.077 | 0 | 0 | 6 |
| 2019-07-15 | `p8b-0715-live` | 25,963 | 8,339 | 5,257 | 0.202 | 0.630 | 3,278 | 0.259 | 1,826.0 | 1.000 | 534 | 3,278 | 1.042 | 0 | 1 | 0 |
| 2019-07-16 | `p8-0716-live` | 24,959 | 7,755 | 4,992 | 0.200 | 0.644 | 3,192 | 0.249 | 1,793.0 | 0.974 | 507 | 3,192 | 1.085 | 0 | 1 | 0 |
| 2019-07-17 | `p8-0717-live` | 25,852 | 8,167 | 4,986 | 0.193 | 0.611 | 3,411 | 0.242 | 1,934.0 | 0.970 | 486 | 3,411 | 1.132 | 0 | 1 | 1 |
| **14 days, derived** | `p8-14d-live` | 420,631 | 216,563 | 102,528 | 0.244 | 0.473 | 47,498 | 0.394 | 1,624.0 | 0.806 | 534 | 47,481 | 0.994 | 31 | 76 | 160 |
The last row is **derived from 14 per-day runs, no state across midnight**: the Avro rows of the 14 live runs with `run_id` relabelled to `p8-14d-live`, scored once for the window 2019-07-04 to 2019-07-18 (nothing written to HDFS, no `experiment_runs` row). It is not a continuous 14-day run (see the limits). Its counts equal the sums of the 14 days exactly: UC1 triggers, picks and matched, UC2 candidates, UC4 predictions, hits, misses and false alarms, station-health rows, duplicates and gap seconds, and the false candidates per day (22,736 / 14); the 14 checks have 0 differences ("consistency_checks" in the result file). The 47,498 candidate ids of the set occur in one day each. Its ratios are pooled over all events, so the days with more events weigh more than in the mean of the 14 daily ratios.

Note on UC4: a *hit* is a catalog event of magnitude 4.0 or more that a matched, non-discarded candidate raised an alert for; a *miss* is such an event within 100 km of the array centre without a hit; a *false alarm* is an alert that is not a hit. On 07-08, 07-09 and 07-13 hits and misses are both 0: the catalog has no magnitude 4.0 event within 100 km on those days (by the definition), so these days say nothing about the alerts except that none was false.

### UC3 (full period, 7g result, not changed)

UC3 uses the same two run ids as before (`p7-exp1c-uc3-live` and `-bounded`; the scorer result is identical for both): 204,400 forecasts for each of the years 2018 and 2019, Brier skill **0.288** for 2018 (Brier 0.01113 against 0.01563 for the base rate) and **0.262** for 2019 (0.01477 against 0.02000), 0 forecasts without a label.

### Live against bounded

The scorer JSON of the live and the bounded run was compared field by field for 07-14, 07-15 and 07-17: 30 fields each, 26 equal, and the other 4 are the UC4 latency fields (scoring and end-to-end latency, median and p95). Those are left out of the comparison on purpose: the live run measures the pipeline in flight (median scoring latency 3.2 to 4.3 s and end-to-end 3.7 to 4.8 s in these three days) and the bounded run replays stored data in one pass (median 213 to 217 s), so the two cannot be equal. `run_id` differs by design and is also left out. The row-level reconcile of live against bounded (Hive tables, `not_compared`: `run_id`, `*_wall_ms`, `*_ts`) has 0 differences for all 14 days and UC3.

### Serve session (tag `k`), acceptance figures

| Check | Result |
|---|---|
| /seismic listing before the session against the end of block j | 20,631 files, 0 removed, 0 changed, 0 foreign, 0 new files after the session |
| whole experiment, listing before the first 7g day (4,559 files) against the end | 20,631 files, 16,072 new, 1,592 new folders, 0 removed, 0 changed, 0 foreign |
| export of `/seismic` (once) | 20,631 files, 1,716 s (limit 5,400 s), no unknown run id; the aborted ids are "aborted, ignored" |
| partitions registered = in the export | 14 for the three Avro tables, the three Parquet tables and the transitions, 744 for predictions; every `MSCK REPAIR` ended without an error |
| Hive rows per evidence run id = export | 0 unequal in all 9 tables: triggers 841,196, candidates 155,065, station health 800,325, predictions 456,281, transitions 310,130, the three Parquet copies equal their Avro tables, `experiment_runs` 30 rows for the 30 ids |
| reconcile live against bounded | 0 differences for 14 days and UC3 |
| time | export 1,716 s, subsets 10 s, Hive registration and counts 380 s, reconcile 5 to 8 s per day and 51 s for UC3; 39.4 min of cluster time |
| memory | HiveServer2 cgroup peak 1,506.4 MiB of 1,536 MiB with 0 `max` events and 0 OOM; metastore 920.5 MiB of 1,024; the sampler peaks (88 samples): HiveServer2 1,351.7 MiB, Kafka 900.7, DataNode 611.9, NameNode 557.7 |
| safety | 0 OOM, no restart, 0 `seis.*` topics before and after, rules hash unchanged, the cluster stopped with `compose stop` |

The 1,506 MiB peak of HiveServer2 is a risk for the demo, not a failure: it is 98 % of its limit, and the limit is unchanged (owner decision).

### Limits

- **Per-day runs, not one continuous run.** Each day was replayed from its own start, so detector and candidate state does not cross midnight. The derived 14-day set only adds up per-day rows; the check that no candidate id occurs in two days shows that nothing was merged across midnight, not that a continuous run would give the same result. A continuous run could differ near 00:00 UTC; this was not measured.
- **3 missing station-days of `CI.CLC..HHZ`** (07-12, 07-13, 07-14; the files are missing at the source, ROADMAP 8b). The station-health rows of those days are 56,121 instead of 57,560, that is 1,439 rows (one station) fewer.
- **Tiebreak wrapper for 07-15.** The course waveform producer fails on 07-15 (14 duplicate chunk starts in the `CI.CLC..HHZ` file make it compare two dicts in its heap). `p8b-0715-live` / `-bounded` used a wrapper (`src/replay/waveform_tiebreak.py`; the course file is untouched) that keeps the 14 duplicate chunks; on 07-14 it was shown offline to give the same messages as the course producer. 07-15 is therefore not a run of the unmodified course producer.
- **Aborted runs, not evidence** (their files stay in `/seismic`, they are not exported, registered or scored): `p8-0714-bounded` (stopped by the free-space rule of C:, 140 files), `p8-0715-live` (producer crash above, 458 files), and from Phase 7 `p7-exp1-0704-live`, `p7-exp1-0704-bounded`, `p7-exp1b-0707-live`. The bounded run of 07-14 is `p8b-0714-bounded`, run alone on the topics of the live session.
- Live against bounded was compared in the scorer for 3 of the 10 new days (plus the 4 days of 7g); all 14 days were compared by the row-level reconcile. All scoring is at `--speed max`: live latencies are not real-time figures.
- The result files are summaries of one pass; there is no repeat of any day, so there is no figure for run-to-run spread.

### An honest reading

- **UC4 is weak in this data.** Over the 14 days: 31 hits, 76 misses, 160 false alarms. Hits + misses = 107, so 31 / 107 = 0.29 of the magnitude 4.0+ events had an alert, and 31 of the 191 alerts (0.16) were hits. 28 of the 31 hits, 60 of the 76 misses and 137 of the 160 false alarms are on 07-04 and 07-06 (the days of the M6.4 and M7.1 mainshocks); 07-08 to 07-17 together have 1 hit, 12 misses and 18 false alarms. The magnitude error (MAE) is 0.675 to 0.874 on 07-04, 07-06, 07-07 and 07-08 and 1.04 to 1.20 on the other days (0.994 pooled). The scorer's counts are small (107 events), so single events move these figures. Why the alerts miss is not shown by any committed result. Hypotheses: the alert threshold of `eew_magnitude` v1 is too high for events of magnitude 4 to 5; the later, smaller events are harder for a model whose features come from the first seconds; the sequence decays so that late days have few events to hit. None of these was tested.
- **UC1 finds about half of the picks and most triggers are not matched.** Precision 0.244 and recall 0.473 pooled. Precision is 0.385 on 07-05 and 0.193 to 0.203 on 07-14 to 07-17, with a downward drift from 07-12; recall rises from 0.37 (07-04) to 0.61 to 0.64 (07-13 to 07-17). What the files show: from 07-08 to 07-17 the triggers fall from 35,070 to 25,852 (−26 %) but the picks fall from 17,004 to 8,167 (−52 %), so the unmatched triggers fall only from 26,676 to 20,866. Hypothesis (not proven): the number of real events, and so of reference picks, decays with the aftershock sequence while the noise-driven triggers, or triggers of events missing from the reference pick list (the 7b hypothesis), stay roughly constant; that would lower precision and, because the denominator (picks) shrinks with the weak picks, raise recall. The scorer matches within 2 s, one trigger to one pick, and only picks at stations that triggered at all.
- **UC2: the matched rate falls towards the last days.** It is 0.611 on 07-06 and 0.242 on 07-17 (0.295 or less from 07-13, 0.394 pooled), while the number of candidates per day stays between 3,192 and 3,832 from 07-07 and the false candidates per day are 1,525 to 2,074. Hypothesis (not proven): the candidates per day are driven mainly by the noise-triggered station groups, which do not decay, while the official events that can be matched do; the result files do not give the number of catalog events per day, so this cannot be checked from them. The share of discarded candidates rises slowly from 0.16 to 0.25 over the same days.
- **Why the M2.5 recall of UC2 is higher than the recall of UC1.** They measure different things. UC1 recall is a count of *picks*: every P pick of the reference pick list at a station in the 14 days, including weak ones at far stations, is a case that a trigger within 2 s of it must find (0.473 pooled). UC2's M2.5 recall is a count of *events*: a catalog event of magnitude 2.5 or more within 100 km counts as found when at least one candidate is matched to it, however many of its picks UC1 missed (0.806 pooled, 0.87 to 1.0 on 07-07 to 07-17). One matched candidate is enough for an event, while every pick is a separate case for UC1, and the event set is restricted to M2.5+ near the array while the pick list is not restricted by magnitude. So the two ratios cannot be compared with each other.
- **M2.5 recall is lowest on the busy days** (0.749 on 07-04, 0.715 on 07-06) and the pooled value (0.806) is lower than 12 of the 14 daily values. The pooled value weights the days by their number of events, so the busy days dominate it (consistent with the two days of the mainshocks having the most events; the number of events per day is not in the result file). Overlapping events may merge into one candidate or exceed the candidate capacity; this is a hypothesis.

Source: [`p8e-14day.json`](p8e-14day.json); definitions: `course-assets-v1/scorer/scorer.py` (read, never edited); ROADMAP 8b, 8d, 8e, 8f.

![UC1 precision and recall per day](../figures/p8e/uc1_precision_recall_per_day.png)

![UC2 matched rate and M2.5 recall per day](../figures/p8e/uc2_matched_rate_and_m25_recall_per_day.png)

![UC4 hits, misses and false alarms per day](../figures/p8e/uc4_hits_misses_false_alarms_per_day.png)

## Aborted runs, not evidence

| Run id | What happened | Files left behind |
|---|---|---|
| `p6-lat-m64-a` | host went on battery and slept during the replay; UC1 failed with a Kafka timeout (Phase 6e) | 86 files in `/seismic`, no `experiment_runs` row |
| `p7-exp1-0704-live` | first start of Experiment 1; the live chain ran through but the bounded UC1 of the same session was stopped by the memory guard | 86 files in each of 6 tables and 2 segment files in `/seismic`, no `experiment_runs` row |
| `p7-exp1-0704-bounded` | stopped by the UC1 memory guard at 1,907.7 MiB after 59 of 86 batches | 59 files each in `bounded/triggers_avro` and `bounded/station_health_avro`, no `experiment_runs` row |
| `p7-exp1b-0707-live` | UC1 died with `No space left on device` (512 MiB tmpfs full) after 46 of 86 batches | 281 files in `/seismic`, no `experiment_runs` row |
| `p8-0714-bounded` | stopped by the free-space rule of C: (a drop of 1.32 GB inside one session, cause external) | 140 files in `/seismic`, no `experiment_runs` row |
| `p8-0715-live` | the course waveform producer crashed after 560 s on 14 duplicate chunk starts of `CI.CLC..HHZ` (Phase 8d4) | 458 files in `/seismic`, no `experiment_runs` row |
| 7i session a | log redirect delay; scratch only | nothing in `/seismic` |
| 7k tag a | script argument split, nothing started; scratch only | nothing in `/seismic` |

The files in `/seismic` stay there (append-only); the aborted run ids are not exported, registered, reconciled or scored. Source: ROADMAP (Phase 6e results; Phase 7g sections; Phase 7i and 7k deviations; Phase 8d3 and 8d4).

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
- The plan said 14 days for Experiment 1 and the performance day set; 4 days were run (decision of 2026-12-17). Phase 8 then ran the 14 days of Experiment 1 (section "14 days" above).
