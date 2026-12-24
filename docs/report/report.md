# Seismic Pulse: a Kappa pipeline for earthquake detection, forecasting and early magnitude estimation

High Performance Data Processing, term project (course document v4), Track A (Spark).

Group members and student numbers:

- Tuğra Hekimoğlu, 05230000391
- Burak Efe Yıldız, 05240000812

Submission: 30 December 2026.

All times are UTC. Every number in this report comes from a committed file of the repository (named next to it, mostly under
`docs/results/`) or from `docs/ROADMAP.md`, the project's run log; a reference such as "ROADMAP 5e" names the phase (1 to 9) and the
step (a letter) under which the log records the result. Every run writes its rows with its own run identifier (`run_id`), and each
number names the `run_id` it comes from. A cause that was not proven is called a hypothesis.

---

## 1. Summary

**What was built.** Seismic Pulse reads the recordings of 40 seismic stations and the official earthquake catalog of the 2019
Ridgecrest sequence in California (an M6.4 on 4 July, an M7.1 on 6 July) as data streams that arrive as if live. It detects the
arrival of earthquake waves at each station (UC1), groups the arrivals into candidate earthquakes and matches them with the official
catalog, which arrives late and is revised (UC2), forecasts every 6 hours the chance of an earthquake of magnitude 3 or more within
7 days in 140 map cells (UC3), and estimates the magnitude of a new earthquake from the first 3 seconds of its waves to decide on an
alert (UC4). One code base serves both the live stream and a replay of the stored stream, and both give the same result: a Kappa
architecture. Everything runs on one laptop (Windows 11, Docker Desktop, 8 GB for the Docker VM): Kafka carries the streams, Spark
4.0.2 (PySpark Structured Streaming) runs the jobs, HDFS stores the results under `/seismic` and Hive serves them as tables; the course
scorer, the grading program supplied with the assignment, reads them. A *live* run reads the stream as it arrives and writes Avro; a
*bounded* run reads the same stored stream once to its end (`Trigger.AvailableNow`) and writes Parquet. All four use cases, the shared
ML platform and the six experiments were run; a three-command live demo replays the M7.1 at real speed and queries it in Hive.

**Main results.**

| Area | Result | run_id |
|---|---|---|
| UC1 triggers, 14 days, 40 stations | precision 0.244, recall 0.473, trigger minus pick median 120 ms (p95 1,470 ms) | `p8-14d-live` (the 14 day runs scored together) |
| UC2 candidates, 14 days | matched rate 0.394 (0.611 on 07-06, **0.242 on 07-17**), 1,624 false candidates per day, catalog recall of M2.5+ events 0.806 | `p8-14d-live` |
| UC3 forecasts | Brier skill 0.288 (2018) and 0.262 (2019) against the base rate; **AUC below the base rate** in both years | `p5-backtest-d1`, `p7-exp1c-uc3-live` |
| UC4 early magnitude, 14 days | **31 hits, 76 misses, 160 false alarms**, MAE 0.994 | `p8-14d-live` |
| UC4, the M7.1 at real speed | estimate **M 4.76** for the M7.1; alert row 18.56 s after the origin; Ridgecrest and Trona in the blind zone (strong shaking before the alert) | `p6-lat-m71-a` |
| Kappa: live against bounded | 0 differences in all tables for 14 days and UC3 (row-by-row comparison) | 28 day runs, `p7-exp1c-uc3-*` |
| Fault tolerance | 12 interrupted runs row-equal to the uninterrupted run; kill to first new output 26-29 s | `p7x4-*` |

**Main limits.** The 14-day figures come from 14 runs of one day each, scored together; no state crosses midnight and no continuous
14-day run was made. UC4 is weak: the model saturates near M 4.8 and most alerts are false. UC2's matched rate falls as the
aftershock sequence decays. Experiments 2 and 4 used one 40-station hour; Experiment 5 compared its settings on that hour and on one
full day (4 threads did not fit the day into the 2 GiB container) and gives the 14 days at the default setting only. Experiments 3 and
4 were checked on copies of the HDFS files with the project's comparison tool and again in Hive (sections 12 and 13). The input topics carried a project
prefix (`p*.*`) with the fixed partitioning instead of the course's `seis.*` names. Section 18 lists every deviation.

---

## 2. Track choice

We chose **Track A, Spark** (PySpark, Structured Streaming 4.x) for three reasons, and the project relied on each of them:

- **The course helpers run unchanged.** The course supplies its signal helpers (band-pass filter, STA/LTA, Pd and tau_c in
  `seismohelpers`) in Python; PySpark runs them as they are inside `transformWithStateInPandas`, and the UC1 core gives the helpers'
  trigger times exactly (ROADMAP 2a, 2c).
- **One streaming query serves live and bounded.** A bounded run is the same streaming query started with `Trigger.AvailableNow`,
  which reads what the topics hold and stops; live against bounded is then a property of one code path (Experiment 1: 0 differences).
- **HDFS and MLlib without extra components.** Spark writes Avro and Parquet to HDFS directly, Hive reads them as external tables
  (ROADMAP 1a), and both models are trained with Spark MLlib in a bounded job: no connector and no separate training system.

**The cost: micro-batch latency and memory.** At real speed a UC1 micro-batch of 1 s interval took about 5-6 s in the real-speed
latency run `p6-lat-m71-a`, and the UC1 container reached 2,014 of 2,048 MiB at 5 stations before the memory fixes (sections 9 and 16).

---

## 3. Technology spike

The course asks to prove first that the engine can carry keyed state, fire an event-time timer on a quiet partition, run one
stateful job live and bounded with identical output, and write Avro that Hive reads (ROADMAP 1a and 1b). Data: the course's
development tier, called **Dev** in this report (5 stations close to the M7.1), on 2019-07-06 03:00-04:00; Kafka topics `p1.*`,
removed after the spike.

| Check | Result |
|---|---|
| Keyed state | `transformWithStateInPandas` (Spark 4.0 operator v2, RocksDB state store), key = Kafka partition |
| Event-time timer on a quiet partition | the 8 heartbeat-only partitions fired their timer in the first batch whose watermark passed it, not before; the 4 chunk partitions never fired |
| Live == bounded | identical output; a graceful stop and a `docker kill` with timers pending, then a resume, gave the identical rows |
| Avro read by Hive | Avro with the contract schemas (arrays, maps, nullable unions, partition folders) returned unchanged by Hive and read by the course scorer's loader |
| Recovery | live chunk index (18,000 rows): graceful stop and `docker kill` mid-batch, both 0 lost and 0 duplicates |

Lesson for the design: the watermark is global to a query, so quiet partitions are advanced by busy ones; UC1 therefore uses no
watermark and advances event time per partition through chunks and heartbeats (section 6). Limits: the spike outputs were removed
in the cleanup after the spike; the timer proof is a local log (`out/logs/timer_probe_proof.txt`), not a committed result file.

---

## 4. Architecture and deployment

Two course producers (Linux containers) write the source topics; one module (`src/seismic/`, jobs in `src/jobs/`) runs each job
live or bounded; results go to HDFS under `/seismic/live` (Avro), `/seismic/bounded` (Parquet) and `/seismic/side` (side tables);
Hive declares external tables over them. Every job runs in its own container of the `spark` service.

```mermaid
flowchart LR
  subgraph host["laptop: WSL VM, 8 GB"]
    subgraph prod["producers"]
      W["waveform producer<br/>2 s chunks + heartbeats<br/>seismic-replay:1, 768 MiB"]
      C["catalog producer<br/>publications, revisions, slot ticks<br/>seismic-replay:1, 768 MiB"]
    end
    K["Kafka 4.1 (KRaft)<br/>1,280 MiB<br/>waveform topic 12 partitions,<br/>catalog 1, derived triggers 1"]
    subgraph spark["Spark 4.0.2 job containers (service spark, 2,048 MiB each)"]
      U1["UC1 triggers (+ UC4 features)"]
      U24["UC2 candidates + UC4 magnitude"]
      U3["UC3 forecasts"]
    end
    NN["HDFS NameNode 3.4.1<br/>768 MiB"]
    DN["HDFS DataNode<br/>640 MiB"]
    MS["Hive metastore 4.0.1<br/>1,024 MiB"]
    HS["HiveServer2 4.0.1<br/>1,536 MiB"]
    HC["throwaway clients:<br/>Hive (512 MiB), HDFS"]
    SC["course scorer (host Python)"]
  end
  W --> K
  C --> K
  K --> U1
  U1 -- "derived trigger topic" --> K
  K --> U24
  K --> U3
  U1 --> DN
  U24 --> DN
  U3 --> DN
  NN --- DN
  HS --- MS
  HS --> DN
  HC --> HS
  HC --> NN
  DN -- "export" --> SC
```

The outer box is the Windows 11 laptop with Docker Desktop; every container runs in its WSL VM, capped at 8 GB. The two producers
run from the image `seismic-replay:1` with 768 MiB each.

Memory limits are those of `docker/compose.override.yml` (services, 5,248 MiB together) and of the job and client scripts
(`scripts/replay.ps1` 768m, `scripts/hive.ps1` 512m). HiveServer2 is not started while the streaming jobs run in the demo
(section 15), because the whole stack has to fit into the 8 GB VM.

Topics: `seis.waveform.chunks` (12 partitions, key SEED id, timestamp chunk start) and `seis.catalog.feed` are the fixed names of the
assignment. **This project wrote scratch topics with the same partitioning and the unchanged producers instead** (`p1.*` to `p6.*`,
for example `p6.p7g-c-0706.waveform.chunks`), on purpose: `seis.*` were never written, so no run could corrupt the canonical set.
UC1 publishes its triggers and one progress record per input partition to a derived topic with one partition, which UC2 reads.

---

## 5. Storage, tables and the ML platform

**Tables.** The six contract tables are EXTERNAL Hive tables under `/seismic` (course `contract.hql`), partitioned by `dt` plus
`rule_version` (UC1-UC3) or `model_name` and `model_version` (predictions), registered with `MSCK REPAIR TABLE`. Live runs write
Avro with BIGINT epoch milliseconds; bounded runs write Parquet with a TIMESTAMP twin `*_ts` beside every `_ms` column (ROADMAP 4d).
Beside the contract: `side/candidate_transitions_avro` (every step of every candidate with its event time), `side/late_triggers`,
`side/uc4_features`, `side/uc4_unscored`, `side/uc3_labels`, `side/uc3_evaluation`, `side/experiment_run_segments`, and a serving
layer (`sql/serving.sql`: `triggers_pq`, `candidates_pq`, `station_health_pq`, views with UTC TIMESTAMPs, `experiment_runs_by_run`).

**Writer.** Tables are not written by Spark's file sink: each micro-batch is staged outside the table and every file renamed to
`part-<run_id>-b<batch>`; a batch processed again after a crash keeps the existing files after comparing their rows, so nothing in a
table is ever deleted or overwritten (`src/seismic/sinks.py`, ROADMAP 2 deviations). This made several runs share one table
directory, and it is the basis of the exactly-once guarantee of section 13.

**`/seismic` is append-only.** Every run that writes there is followed by a full listing with HDFS checksums; the experiment ended
with 20,631 files, 0 removed, 0 changed (ROADMAP 8e; `docs/results/phase7-summary.md`, "Serve session").

**The shared ML platform.**

| Course requirement | How it is met | Status |
|---|---|---|
| One JSON model format, one scoring function | `src/seismic/mlplatform.py` (`model_name`, `model_version`, `type`, `feature_version`, `features`, `coefficients`; `score()` returns a value for `linear`, a probability for `logistic`); models in `conf/models/` | met |
| Shared tables with `model_name` | `predictions_avro` (partition `model_name`, both models), `side/uc3_evaluation` (column `model_name`), `side/uc3_labels`, the UC3 training sets `uc3_train_features` / `uc3_train_labels` (scratch, month partitions), the registry table `report.model_registry` | met with a deviation: the registry table was generated from the versioned model files in `conf/models/` after the runs, not written by them; the UC4 training rows are host files |
| One delayed-label join | UC3: a forecast is evaluated when its label is decided at `t + 14 days` and again when a late revision changes the label (`src/seismic/uc3.py`) | met for UC3; UC4 is evaluated by the course scorer, not by a join in the pipeline |
| Same feature functions in training and live | UC3: the training-set job runs the same core (`uc3.Uc3`) in the same query as the forecast job; UC4: the training rows go through the same UC1 hook, UC2 core and UC4 join, and 393 training windows equal the helpers on the unchunked trace (difference 0.0) | met |
| Point-in-time training sets | UC3 uses only catalog versions with `available_at` not later than the slot; UC4 rows come from the course training windows, picks only confirm the P wave | met |
| Training as a bounded job, Spark MLlib in Track A | UC3 `LogisticRegression`, UC4 `LinearRegression` (normal equations); two fits bit-identical; NumPy agrees to 5.5e-13 (`docs/results/p6c-uc4-training-c1.json`) | met |

**Model registry.** One row per model file: name, version, type, feature version, features, coefficients, training years, source file,
SHA-256 of the file and status. It was **generated from the versioned JSON model files after the runs** (`scripts/p9_model_registry.py`,
`docs/results/p9-model-registry.tsv`); no run wrote it. It is an external table of the Hive database `report`, which holds only tables
made for this report over files that exist already (nothing in it writes to `/seismic`). Status "default" marks the two models the runs
used (`eew_magnitude` v1, `forecast_m3_7d` v1), "tested, not adopted" `eew_magnitude` v2 (section 12) and the alternative parameter
set `forecast_m3_7d` v1-5a (ROADMAP 5c), "probe" two hand-set models of the plumbing tests. In Hive the table returns the 6 rows of
the file (`docs/results/p9-hive-pass.json`).

![Hive query ml-registry](../figures/hive/ml-registry.png)

*Hive query `ml-registry`: the rows of `report.model_registry`, one per model file, with type, feature version, number of features,
training years, status and the first 12 characters of the SHA-256. No run_id: the table was generated from the model files in
`conf/models/`.*

---

## 6. UC1: station triggers

**Question.** Does the detector find the P arrivals at the stations, and how fast?

**Method.** Per channel, chunks are reordered with an allowed lateness L (1 s by default, 5 s compared); duplicates are dropped and
counted, too-late chunks counted and treated as gaps; heartbeats move event time forward. The course band-pass filter and recursive
STA/LTA run with their state carried from chunk to chunk; `TRIGGER_ON` above 4.0, `TRIGGER_OFF` below 1.5, reset and 30 s of silence
after a gap over 1 s; one station-health row per minute. The operator is `transformWithStateInPandas` keyed by Kafka partition, the
state of a partition one value in RocksDB (`src/seismic/uc1.py`, `src/jobs/uc1_triggers.py`).

**Acceptance: the ordering fixtures.** All five course fixtures (in order, reversed, duplicated, jittered, gapped) give the expected
triggers, duplicate counts and too-late counts for L = 1 s and 5 s, in the core and through Kafka and Spark (ten runs; ROADMAP 2a,
2b; unit tests in `tests/`). The Spark fixture runs are scratch runs without a result file.

**Results.**

| Run | Window | Triggers (ON) | Picks | Matched | Precision | Recall | Trigger minus pick, median / p95 |
|---|---|---|---|---|---|---|---|
| `p2-uc1-live-dev-a` | Dev day 2019-07-06, 5 stations | 5,727 | 5,972 | 2,295 | 0.401 | 0.384 | 100 ms / 1,639 ms |
| `p8-14d-live` (derived) | 14 days, 40 stations | 420,631 | 216,563 | 102,528 | 0.244 | 0.473 | 120 ms / 1,470 ms |

Sources: `docs/results/p2-uc1-live-dev-a.json`, `docs/results/p8e-14day.json` (per day in Appendix A).

![UC1 precision and recall per day](../figures/p8e/uc1_precision_recall_per_day.png)

**Scorer output.** `docs/results/p2-uc1-live-dev-a.json` (and `p2-uc1-bounded-dev-a.json`, identical); per day in `p8e-14day.json`.

**Hive.** Query `uc1-counts`: trigger rows (`TRIGGER_ON` and `TRIGGER_OFF`) and station-health rows per run_id in the contract
tables, for the Dev day `p2-uc1-live-dev-a` and the 14 live day runs `p7-exp1b-0704-live` ... `p8-0717-live`.

![Hive query uc1-counts](../figures/hive/uc1-counts.png)

**L = 1 s against 5 s.** On the Dev day with no jitter, L = 5 s (`p2-uc1-bounded-dev-L5`) gives identical rows: no chunk was late.
With jitter the difference is large (Experiment 2, section 11).

**What it means.** Triggers come about 0.1 s after the pick at the median. On the Dev day recall is 0.54-0.63 in the three hours
before the M7.1 and 0.24-0.33 after it; of the missed picks 57 % have a ratio below 1.5 within 2 s of the pick (the 30 s average is
still high from earlier shaking, or the arrival is weak) (ROADMAP 2d analysis). Over the 14 days precision drifts down from
07-12 and recall rises; hypothesis (not proven): real events and reference picks decay with the sequence while noise triggers stay
roughly constant.

**Limits.** No tuning; the official 2 s window stays. Rule v2 (ON 3.5) was tested in Experiment 3 and not adopted.

---

## 7. UC2: candidates and catalog matching

**Question.** Which triggers are earthquakes, and do they match the official catalog that arrives late and changes?

**Method.** Triggers of different stations within 15 s and 150 km of the first station form a candidate; `PRELIMINARY` at the 3rd
station, `CONFIRMED` at the 4th, `DISCARDED` if 4 are never reached; `candidate_id` hashes the first trigger time and station.
Matching follows the course rule (0-30 s after the origin, 150 km, score = time term + distance term, greedy one-to-one, re-matching
within 60 s of a revised event). The core (`src/seismic/uc2.py`) runs in `src/jobs/uc2_candidates.py` over the derived trigger
topic and the catalog feed; every state change goes to `side/candidate_transitions_avro`.

**Results.**

| Run | Window | Candidates | Matched rate | False candidates per day | Share DISCARDED | Time to match (scorer), median | Catalog recall M2.5+, 100 km |
|---|---|---|---|---|---|---|---|
| `p3-live-dev-a` | Dev day, 5 stations | 986 | 0.898 | 72 | 0.281 | 57,953 s | 0.260 |
| `p8-14d-live` (derived) | 14 days, 40 stations | 47,498 | 0.394 | 1,624 | 0.210 | 534 s | 0.806 |

Sources: `docs/results/p3-live-dev-a.json`, ROADMAP 3e; `docs/results/p8e-14day.json`. On the Dev day the time from a candidate to
its first match has a median of 303 s (p95 565 s); the scorer's figure uses the version of the row it keeps (ROADMAP 3e).

![UC2 matched rate and M2.5 recall per day](../figures/p8e/uc2_matched_rate_and_m25_recall_per_day.png)

**Examples (Dev day, `p3-live-dev-a`, from the history table).**
- `REVISED`: candidate `000f7c910e147c86`, event 38459199 version 1 -> 2. Hive query `uc2-revised`, the history rows of the
  candidate in `candidate_transitions_avro` (run `p3-live-dev-a`, rule v1):
  ![Hive query uc2-revised](../figures/hive/uc2-revised.png)
- Late `UNMATCHED` -> `MATCHED`: candidate `5e3d001466157a75`, event 38456279. Hive query `uc2-late-match`, the history rows of the
  candidate (run `p3-live-dev-a`, rule v1):
  ![Hive query uc2-late-match](../figures/hive/uc2-late-match.png)

**Busy aftershock hour.** The M7.1 hour 2019-07-06 03:00-04:00 (Dev stations): live (replay at 20x), bounded and every interrupted and
resumed run (graceful stop, three kill positions, injected failure) hold the same 182 candidate and 182 history rows for 41
candidates; across the Dev day no catalog event is held by two candidates, the M7.1 hour included (ROADMAP 3c, 3d, 3e). The hour
runs are scratch runs (no Hive table); the day is in Hive.

**Hive.** Query `uc2-counts`: candidate rows per state and run_id in `candidates_avro`, for the Dev day `p3-live-dev-a` and the 14
live day runs. The `PRELIMINARY` rows are the candidates of the table above (986 on the Dev day, 47,498 over the 14 days).

![Hive query uc2-counts](../figures/hive/uc2-counts.png)

**What it means.** On the Dev day 9 of 10 non-discarded candidates match an official event. At 40 stations over 14 days the
matched rate falls from 0.611 (07-06) to **0.242 (07-17)** while candidates per day stay at 3,192-3,832 from 07-07. Hypothesis (not
proven): candidates are driven mainly by noise-triggered station groups that do not decay, while matchable events do. The M2.5
recall (0.806) is higher than UC1 recall because it counts events, not picks: one matched candidate finds an event.

**Limits.** The scorer keeps the highest `(state rank, catalog_version)` row of a candidate, not the latest; on the Dev day this
hides 4 replaced matches (`99061fe580f06c66`, `3b36c09fb31cb387`, `a4883ab759696d09`, `4f68be506e6f16f5`; ROADMAP 3a, listed again in the Phase 9 section).

---

## 8. UC3: regional profiles and 7-day forecasts

**Question.** Every 6 hours, what is the probability of an M >= 3 earthquake within 7 days in each of the 140 cells, and is it
better than the base rate?

**Method.** A latest-version map of all catalog events (a revision replaces its entry, also in another cell); features at every
slot tick from versions with `available_at` not later than the slot (`n_1d`, `n_7d`, `n_30d`, `n_m3_30d`, `max_mag_7d`,
`hours_since_m3`, `rate_ratio_7d`, `fault_km`, course-literal definitions); the reference logistic model `forecast_m3_7d` v1
(trained 2001-2017 on a bounded run, regularization chosen on 2018, nothing tuned on 2019) and the base rate stored beside it;
labels decided at `t + 14 days`, `PENDING_LABEL` before (`src/seismic/uc3.py`, `src/jobs/uc3_forecast.py`).

**Acceptance checks.**
- `n_30d` at the first live slot (2019-07-04 00:00) equals an independent Hive query on the course CSV: 3 in cell `35.5_-118.0`,
  0 in `33.5_-118.5`, 19 in `34.0_-117.5` (ROADMAP 5b; scratch run `p5b-live-b`). Hive query `uc3-n30d`, recomputed from the
  course CSV (`report.catalog_csv`) with the latest version of each event available at the slot:
  ![Hive query uc3-n30d](../figures/hive/uc3-n30d.png)
- Revision fixtures through Kafka and Spark: M2.9 -> M3.1 changes `n_m3_30d` by +1 from the 18:00 slot, the event moving between
  `35.0_-118.0` and `35.5_-118.0` counts once, a repeated publication counts once; all other cells unchanged (ROADMAP 5b).

**Results** (`p5-backtest-d1`, 140 cells x 2,920 slots = 408,800 forecasts; scorer `docs/results/p5d-score-p5-backtest-d1.json`,
host metrics `p5d-metrics-p5-backtest-d1.json`):

| Year | Brier | Brier, base rate | Brier skill | Log loss | Log loss, base rate | AUC | AUC, base rate |
|---|---|---|---|---|---|---|---|
| 2018 | 0.01113 | 0.01563 | 0.288 | 0.0541 | 0.0649 | 0.793 | 0.839 |
| 2019 | 0.01477 | 0.02000 | 0.262 | 0.0646 | 0.0763 | 0.880 | 0.902 |

The same skill comes from the UC3 runs of Experiment 1, `p7-exp1c-uc3-live` / `-bounded` (`p8e-14day.json`).

![Reliability 2019](../figures/uc3/fig1_reliability_2019.png)

![Ridgecrest cell 2019](../figures/uc3/fig4_ridgecrest_cell_2019.png)

**What the model saw.** In the Ridgecrest cell the forecast is 0.017 at 2019-07-04 12:00 (base rate 0.046): it saw nothing of the
M6.4 before it (its largest forecast from 2019-01-01 to then was 0.055). At 18:00, the first slot after the M6.4, it is 0.574 (base
rate 0.071), 0.835 at the next slot and 0.93 by 2019-07-06 00:00, before the M7.1, while the base rate has reached only 0.144 there:
the forecast was already high when the M7.1 came (ROADMAP 5e).

![Ridgecrest cell, 4 to 17 July 2019](../figures/p9/ridgecrest_cell_0704_0717.png)

Forecast and base rate of cell `35.5_-118.0` for every slot of 4 to 17 July 2019, with the M6.4 and the M7.1 as vertical lines at
their origin times in the course catalog. Slot values: `docs/results/p9-ridgecrest-cell-0704-0717.json`, taken after the run from the
rows of `p5-backtest-d1` (`scripts/p9_ridgecrest_figure.py`).

**Hive.** Query `uc3-forecasts`: forecast and base rate of cell `35.5_-118.0` in `p5-backtest-d1` for the slots from 2019-07-04
00:00 to 2019-07-06 06:00, rounded to three decimals; the values are those of the paragraph "What the model saw".

![Hive query uc3-forecasts](../figures/hive/uc3-forecasts.png)

**What it means.** The model beats the base rate in Brier score and log loss in both years, and it reacts to the sequence within one
slot. It ranks cells **worse than the base rate (AUC 0.793 against 0.839 in 2018, 0.880 against 0.902 in 2019)**: the course
features carry a cell's long-term rate only through `rate_ratio_7d`. 2019 is close to calibrated up to 0.2 and under-forecasts in
the highest bins (the Ridgecrest year).

**Limits.** The base rate is exactly 0 in 36 of the 140 cells with the course-literal definition (its log loss is clipped at 1e-15).
The 2019 figure marks the slots whose next 7 days contain an M >= 3; the figure of 4 to 17 July draws the two events as lines. `region_profiles_pq` was
written only by scratch runs; `/seismic` holds the live predictions and the side tables of UC3.

---

## 9. UC4: early magnitude and alert latency

**Question.** From the first 3 s of P wave at the first three stations, how large is the earthquake, should we alert, and how fast?

**Method.** On each `PRELIMINARY` candidate, once the 3 s window of its third station is complete: log10 Pd and tau_c averaged over
the three stations (each from its own trigger) and the mean log10(1 + d) of the distances from the first station to stations 2 and
3; nothing from the catalog. Reference model `eew_magnitude` v1: M = 4.906333 + 0.571466 mean_log_pd + 0.091253 mean_tauc +
0.933402 mean_log_dist, alert at M >= 4.0, trained on 501 rows of 2010-2017 (catalog magnitudes 2.5 to 4.45), 32 rows of 2018 for
validation, no 2019 data (`conf/models/eew_magnitude.v1.json`, `docs/results/p6c-uc4-training-c1.json`).

**Training rows and exclusions** (row set `c1` of `docs/results/p6c-uc4-training-c1.json`): 7,962 windows -> 8,811 `TRIGGER_ON` ->
871 `PRELIMINARY` -> 60 with an incomplete window -> 811 with three valid windows -> 278 excluded -> 533 usable (501 train, 32
validation). Exclusions by reason (corrected in ROADMAP 6d): 269 member trigger not within 1 s of a pick, 8 event within 90 s of
another event, 1 members confirm different events. **By magnitude bin** (`docs/results/p9-uc4-exclusions.json`, counted after the run
from the local training rows; a candidate without a confirmed event takes the bin of the catalog event of its training window):
154 in 2.5-3.0, 69 in 3.0-3.5, 28 in 3.5-4.0, 6 in 4.0-4.5 and 21 from windows that hold
several events; the pick-tolerance exclusions touch 127, 52, 18 and 4 catalog events in the four bins. The 60 incomplete
candidates: 33 / 16 / 6 / 1 in the four bins and 4 from windows of several events. **By first station** 34 of
the 40 stations have at least one exclusion; most fall on `CI.JRC2..HHZ` (34), `CI.ISA..HHZ` (29), `CI.WOR..HHZ` (27), `CI.CCC..HHZ` (20), `CI.SPG2..HHZ` (18) and `CI.TEH..HHZ` (18)
(per reason and per member station in the result file). The incomplete candidates record no station.

**Results.**

| Run | Window | Predictions | MAE | Hits / misses / false alarms (M >= 4) | Scoring latency median / p95 | End to end median / p95 |
|---|---|---|---|---|---|---|
| validation 2018 (rows, no run) | 2018 | 32 | 0.251 | not scored; the one M >= 4 row (M4.2) is predicted 3.61 and not alerted | n/a | n/a |
| `p6-lat-m71-a` | 2019-07-06 02:45-03:45, speed 1 | 40 | 0.598 | 5 / 35 / 4 | 2.94 / 7.49 s | 7.58 / 10.33 s |
| `p6-lat-m64-b` | 2019-07-04 17:00-18:00, speed 1 | 26 | 0.435 | 1 / 4 / 0 | 3.14 / 8.63 s | 3.84 / 9.56 s |
| `p8-14d-live` (derived) | 14 days, speed max | 47,481 | 0.994 | **31 / 76 / 160** | not real-time | not real-time |

Sources: `p6c-uc4-training-c1.json`, `p6e-scorer-p6-lat-m71-a.json`, `p6e-scorer-p6-lat-m64-b.json`, `p8e-14day.json`. Alerts on
`DISCARDED` candidates count as false (scorer definition).

**The two large events.** M7.1: first trigger 1.04 s and third trigger 3.49 s after the origin, **estimate 4.76**, alert row emitted
18.56 s after the origin. M6.4: estimate 4.84, alert row 18.58 s after the origin (`p6e-m71-a-latency.json`, `p6e-m64-b-latency.json`).

Lead time per city (L = 1 s measured; the S arrival from the catalog hypocentre at 3.5 km/s):

| City | M7.1 (s) | M6.4 (s) |
|---|---|---|
| Ridgecrest | -13.02 | -12.71 |
| Trona | -12.29 | -13.70 |
| Barstow | 13.13 | 10.21 |
| Lancaster | 18.82 | 18.03 |
| Bakersfield | 20.30 | 22.08 |
| San Bernardino | 34.90 | 32.54 |
| Los Angeles | 38.59 | 37.43 |
| Las Vegas | 45.98 | 44.07 |

**Blind zone: Ridgecrest and Trona** for both events (the S wave arrives before the alert). With L = 5 s every lead time is 4 s
shorter (analytic) and no other city changes sign.

![Lead time per city](../figures/uc4/fig1_lead_time_per_city.png)

**Latency budget** (third trigger to row emitted, median / p95): L = 1 s measured 14.5 / 17.5 s (M7.1) and 14.6 / 17.5 s (M6.4);
L = 5 s analytic (+4 s) 18.5 / 21.5 s and 18.6 / 21.5 s. Parts: the fixed 3 s window; chunk remainder 0.85 / 1.85 s (M7.1);
chunk sent to ready in UC1 7.1 / 9.6 s; ready to row emitted 2.9 / 7.5 s. The lag from chunk send to UC1 ready is the largest part.

![Latency parts](../figures/uc4/fig2_latency_breakdown.png)

**Underestimation.** Yes, clearly. Bias by catalog bin on the Dev day (`p6-live-dev-a`, `docs/results/p6d-dev-day-bias-a.json`):
-0.10 (3.5-4.0), -0.30 (4.0-4.5), -0.57 (4.5-5.0), -1.34 (5.0+). In the 5-station runs (the Dev day `p6-live-dev-a` and the
real-speed windows `p6-lat-m71-a` and `p6-lat-m64-b`) every M >= 5 event is estimated between 4.45 and 4.84, above the training
maximum of 4.45 and far below the catalog. In the 40-station run `p7-exp1b-0706-live` the two M5 events got less: M5.5 4.35
(alerted), M5.44 3.99 (no alert), and the M7.1 4.76 (alerted); with rule v2 and the same model (`p7k-b-r2`) the M5.44 got 3.63
(`docs/results/p7k-reprocessing-v2.json`, `events_m5_plus`).

![Estimate against catalog magnitude](../figures/uc4/fig3_estimate_vs_catalog.png)

![UC4 per day](../figures/p8e/uc4_hits_misses_false_alarms_per_day.png)

**Hive.** Query `uc4-m71`: the 40 predictions of `p6-lat-m71-a` split by alert flag, with the largest estimate (4.76) and the
median latencies per flag from the wall-clock fields. The alerted rows are the hits and false alarms of the results table; that
table gives the medians over all 40 rows.

![Hive query uc4-m71](../figures/hive/uc4-m71.png)

**What it means.** The pipeline delivers an estimate within about 15 s of the third trigger at real speed, but the reference model
saturates: a linear fit on 3 s features of M 2.5-4.45 events cannot see an M7. Over 14 days 31 of the 107 M >= 4 events got an
alert (0.29) and 31 of 191 alerts were hits (0.16); 28 hits, 60 misses and 137 false alarms fall on 07-04 and 07-06. Hypotheses
(not tested): the 4.0 threshold is too high for events of M 4-5; the later, smaller events are harder for 3 s features; the decaying
sequence leaves few events to hit.

**Limits.** The 2018 MAE comes from the offline training rows; the pipeline run `p6-val2018-a` was not made. The latency windows ran
on the 5 Dev stations. A stretched v2 model was tested and not adopted (section 12).

---

## 10. Experiment 1: reconciliation of live and bounded

**Question.** Do the live run and the bounded run, same code and canonical input, give the same logical state?

**Method.** For each of the 14 days 2019-07-04 to 2019-07-17 (40 stations, `--speed max`): one live run, then one bounded run of the
same topics; UC3 over the whole catalog feed live and bounded. `src/replay/reconcile.py` compares by deterministic keys (triggers,
station health, the latest state of every candidate, matches, UC4 predictions, UC3 slot features and forecasts), ignores wall-clock
and `_ts` columns and file order, and classifies every difference as `only_live`, `only_bounded`, `value_differs` or `duplicate`.

**run_id.** 28 day runs (`p7-exp1b-0704` ... `p8-0717`, each `-live` and `-bounded`, list in Appendix B) and `p7-exp1c-uc3-live` /
`-bounded`: 30 run ids in `/seismic`, the evidence runs of this report (runs that broke off are not evidence: Appendix C).

**Results.** **0 differences for all 14 days and for UC3.** The scorer gives the same result for live and bounded on the first 4 days
(ROADMAP 7g); for 07-14, 07-15 and 07-17, compared field by field, 26 of 30 fields are equal and the other 4 are the UC4 latencies,
which differ by nature (live in flight, bounded in one pass). Hive rows per run id equal the export in all 9 tables (triggers 841,196, candidates 155,065, station health 800,325,
predictions 456,281, transitions 310,130; `experiment_runs` 30 rows) (`docs/results/p8e-14day.json`; `docs/results/phase7-summary.md`, section "14 days").

**Hive.** Query `exp1-counts`: trigger, station-health and candidate rows of `p7-exp1b-0706-live` (Avro tables) beside
`p7-exp1b-0706-bounded` (Parquet tables); the counts are equal.

![Hive query exp1-counts](../figures/hive/exp1-counts.png)

**What it means.** The Kappa property holds at day scale at 40 stations: the same streaming code on bounded input rebuilds the same
state.

**Limits.** **Per-day runs, not one continuous 14-day run**: each day starts from an empty state, so detector and candidate state
does not cross midnight; the 14-day figures (`p8-14d-live`) are derived by relabelling and pooling the per-day rows, labelled
derived. A continuous run could differ near 00:00; not measured. Station `CI.CLC..HHZ` is missing at the source on 07-12 to 07-14;
07-15 was replayed with a tiebreak wrapper around the course producer (14 duplicate chunk starts make the course producer fail).

---

## 11. Experiment 2: late-data sensitivity

**Question.** How do replay jitter and the allowed lateness L change counts and too-late chunks?

**Method.** One 40-station hour, 2019-07-06 02:45-03:45 (178,200 waveform messages), speed 20; jitter 0 and 5 s crossed with L = 1 s
and 5 s; two repeats per cell (repeat 2 row-identical to repeat 1). **The course asks for one day; one hour was used** (a day at speed
20 is 72 minutes per cell).

**run_id.** `p7i-a-j0l1r1`, `p7i-a-j0l5r1`, `p7i-b-j5l1r1`, `p7i-b-j5l5r1` (repeats `p7i-c-*`, `p7i-d-*`).

| Cell (jitter / L) | Late chunks | Triggers ON / OFF | Candidates | Predictions | UC1 picks counted by the scorer | UC1 P / R | UC2 catalog recall | UC4 MAE |
|---|---|---|---|---|---|---|---|---|
| 0 / 1 s | 0 | 1,571 / 1,568 | 149 | 149 | 1,084 | 0.228 / 0.330 | 0.561 | 0.683 |
| 0 / 5 s | 0 | 1,570 / 1,560 | 149 | 148 | 1,084 | 0.228 / 0.330 | 0.561 | 0.683 |
| 5 / 1 s | 42,470 (31.5 % of 134,966) | 71 / 52 | 0 | 0 | **92** | 0.141 / 0.109 (not comparable, see below) | 0 | none |
| 5 / 5 s | 0 | equal to the baseline | 149 | 149 | 1,084 | 0.228 / 0.330 | 0.561 | 0.683 |

Source: `docs/results/p7i-late-data.json`; picks: `docs/results/p9-recall-denominators.json`.

![Late chunks and counts](../figures/p7i/late_chunks_and_counts.png)

**Scorer output.** In the result file per cell. **Hive.** Query `exp2-cells`: `TRIGGER_ON` rows, distinct candidates and
too-late chunks of repeat 1 of the four cells, read through the database `report`; the values are those of the table above.

![Hive query exp2-cells](../figures/hive/exp2-cells.png)

**What it means.** With L smaller than the jitter a third of the chunks arrive behind the reorder buffer and are dropped and counted,
which removes 95 % of the triggers and every candidate. L = 5 s covers the whole jitter and the output equals the no-jitter baseline
(only `mean_delay_ms` differs, 1,994 ms on average). At jitter 0 the 9 triggers that L = 5 s lacks lie at the end of the slice (the
buffer holds the last L seconds back; an end-of-stream effect).

**Why the recall 0.109 is not comparable.** It is 10 matched picks of only 92, while the other cells count 1,084 picks. The course
scorer counts only the picks of stations that have at least one `TRIGGER_ON` in the run (`course-assets-v1/scorer/scorer.py`,
function `uc1`, lines 107-108). In this cell only 5 of the 40 stations triggered (`CI.AVM`, `CI.DAW`, `CI.FDR`, `CI.POR`,
`CI.WBM`); their picks in the hour are the 92, and the 35 stations whose chunks were dropped as too late leave the denominator. On the
basis of the other cells, all 1,084 picks of the 40 stations, the recall is 10 / 1,084 = 0.009 (**our own calculation, not a scorer
figure**). The same rule changes no other recall of this report: for the Dev day, the 14 days, the other three cells and the three
runs of Experiment 3 the scorer's pick count equals the picks of all stations of the run (22 runs checked,
`docs/results/p9-recall-denominators.json`); the UC2 catalog recall and the UC4 event counts use a fixed set of catalog events, not
stations.

**Limits.** One hour, not a day; speed 20, so the lag cost of L is not visible.

---

## 12. Experiment 3: reprocessing with v2

**Question.** What changes when one detector rule and one model are replaced by v2 and the day is reprocessed from the earliest
offset beside v1, and how are switch and roll-back done?

**Method.** Rules v2 = `conf/rules.v2.json` (`TRIGGER_ON` 3.5 instead of 4.0, `rule_version=v2`). `eew_magnitude` v2 = the v1
estimate stretched around the training mean magnitude (s = 1.75, chosen on the 2018 validation), with **one new defaulted
prediction field `calibration`** (default "uncalibrated"). Both v2 runs read the baseline's own topics of 2019-07-06 (4,234,578
waveform messages) from the earliest offset with their own checkpoints (Spark's equivalent of a new consumer group), beside v1.

**run_id.** `p7k-b-v2` (rules v2 + model v2), `p7k-b-r2` (rules v2 + model v1, to separate the two effects); baseline v1
`p7-exp1b-0706-live` (Experiment 1, not rerun).

| 2019-07-06 | v1 | r2 (rules v2) | v2 (rules v2 + model v2) |
|---|---|---|---|
| Trigger rows (ON + OFF) | 84,831 | 95,424 | 95,424 |
| UC1 precision / recall | 0.252 / 0.425 | 0.237 / 0.449 | 0.237 / 0.449 |
| UC2 candidates | 4,112 | 4,483 | 4,483 |
| UC2 false candidates per day | 1,344 | 1,610 | 1,610 |
| UC4 MAE (matched) | 0.675 | 0.686 | 0.713 |
| UC4 hits / misses / false alarms | 24 / 48 / 95 | 21 / 51 / 105 | 40 / 32 / 454 |
| M7.1 estimate | 4.76 | 4.76 | 6.09 |

Source: `docs/results/p7k-reprocessing-v2.json`, `p7k-v2-training.json`. Station health equals the baseline; only the
rule-affected tables differ; v2 against r2 differs in `predictions_avro` only.

**Compared in Hive.** The table above was made on copies of the HDFS files with the project's comparison tool `src/replay/reconcile.py`; the same runs
were then compared in Hive (`docs/results/p9-hive-pass.json`): v1 `p7-exp1b-0706-live` 84,831 trigger rows
(rule v1), 4,100 predictions (model v1), 119 alerts; `p7k-b-r2` 95,424 (rule v2),
4,470 (model v1), 126 alerts; `p7k-b-v2` 95,424 (rule v2), 4,470 (model v2), 494 alerts. The trigger counts equal
the table above, the prediction counts the result file, and the alerts are its hits plus false alarms (24 + 95, 21 + 105, 40 + 454). v1 is read in the contract tables; the v2 runs, which
wrote only to scratch folders, are read through external tables of the separate Hive database `report` (section 5).

![Hive query exp3-v1-v2](../figures/hive/exp3-v1-v2.png)

*Hive query `exp3-v1-v2`: trigger rows per rule version and prediction rows and alerts per model version, for v1
`p7-exp1b-0706-live` beside `p7k-b-r2` and `p7k-b-v2`.*

**Switch and roll-back.** v1 and v2 never overwrite each other: they are separate partitions (`rule_version=v1|v2`,
`model_version=v1|v2`) of the same tables. Readers use a view that selects one version; switching to v2 and rolling back to v1 is a
`CREATE OR REPLACE VIEW` with no data change. Shown on the Dev hour (ROADMAP 4f): view `spike.triggers_current` 476 rows (v1) -> 526
(v2) -> 476 (v1) (`p4f-v2-live-a`).

**Schema resolution.** The v2 prediction rows carry `calibration`; the v1 files do not. Hive reads both through one table whose Avro
reader schema has `calibration` with a default: shown on synthetic files (ROADMAP 4f) (`spike.predictions_evo`: all 40 rows come back,
the 25 old rows with `calibration` NULL after `ALTER TABLE ... ADD COLUMNS`), and in this experiment through Spark's Avro reader with the real
writer (`src/jobs/p7k_schema_probe.py`). **On the real files of this experiment, in Hive:** one table, `report.predictions_v2`, whose
Avro reader schema adds `calibration` with the default "uncalibrated", reads the 4,470 v1 predictions of `p7k-b-r2` (files
without the field) as "uncalibrated" and the 4,470 v2 predictions of `p7k-b-v2` as "stretch" (`docs/results/p9-hive-pass.json`).

![Hive query exp3-schema](../figures/hive/exp3-schema.png)

*Hive query `exp3-schema`: prediction rows of `report.predictions_v2` per run, model version and `calibration`, for `p7k-b-r2`
(v1 files) and `p7k-b-v2` (v2 files).*

**What it means.** The stretch raises the large-event estimates (M7.1 4.76 -> 6.09, hits 21 -> 40) but overestimates every bin below
magnitude 4 by about +0.4: false alarms rise from 105 to 454. **v2 is not adopted**; defaults stay v1. The 2018 validation (matched
events, one row at M >= 4) could not show that cost.

**Limits.** No bounded v2 run (full topic consumption shown instead); switch and roll-back were shown on the Dev hour only (a view
switched v1 -> v2 -> v1), not on the runs of this experiment; schema resolution is shown in Hive on the real files.

---

## 13. Experiment 4: fault tolerance

**Question.** If a live job is killed during the M7.1 burst and restarted with the same run id, is any trigger, candidate, alert or
forecast lost or duplicated, and how long is the recovery?

**Method.** 2019-07-06 02:45-03:45, 40 stations, speed 20; 9 planned cases (kill -9, graceful stop, kill during the table write, on
UC1 and on UC2+UC4) plus a rerun; each resumed with the same run id and compared with the uninterrupted reference run in 9 tables.

**run_id.** `p7x4-b-*` to `p7x4-e-*` (Appendix B); reference `p7i-a-j0l1r1`.

| Result | Value |
|---|---|
| Runs row-equal to the uninterrupted run, 9 tables | all 12 |
| Reconcile differences | 0 |
| Kill -9: kill to first new output | 26-29 s |
| Restart to caught up | 31-44 s |
| Graceful stop takes | 12 s (UC1), 36 s (UC2+UC4) |
| Repeated trigger-topic messages | 5 (`uc1killfile`), 137 (`uc1killcommit`), 0 elsewhere |

Source: `docs/results/p7x4-fault-tolerance.json`.

![Recovery times](../figures/p7x4/recovery_times.png)

![Rows and repeats](../figures/p7x4/rows_and_repeats.png)

**Guarantee.** **Exactly-once in all tables** (source offsets and the sink's commit log in the checkpoint; a batch processed again
keeps the files already written after comparing their rows) and **at-least-once on the derived trigger topic** (UC1 publishes a batch
before it commits it, so a kill between the two repeats that batch; UC2+UC4 absorbs the repeats). Nothing missing. The failure drills
on the demo (ROADMAP 8j) add a Kafka broker restart during the live part: producers and both jobs waited and continued, 0 duplicate rows and 0
duplicate messages (`docs/results/p8j-drills.json`).

**Hive.** The check above was made on copies of the HDFS files with the project's comparison tool; in Hive (`docs/results/p9-hive-pass.json`)
all 12 interrupted runs and the reference `p7i-a-j0l1r1` hold 3,139 trigger rows, 514 candidate rows and 149 predictions each, with 0
duplicates in every table (rows minus distinct keys: `trigger_id`; the whole candidate row; the candidate of a prediction).

![Hive query exp4-duplicates](../figures/hive/exp4-duplicates.png)

*Hive query `exp4-duplicates`: rows and duplicates per table for the reference `p7i-a-j0l1r1` and the 12 interrupted runs
`p7x4-b-*` ... `p7x4-e-*`, read through the database `report`.*

**Limits.** Speed 20 and scratch output (read in Hive through the database `report`).

---

## 14. Experiment 5: performance

**Question.** How do parallelism and the output format change throughput, and what are the latencies at real speed?

**Method.** One 40-station hour 2019-07-06 02:45-03:45 (178,200 waveform messages) produced once at `--speed max`; UC1 at
`local[1]`, `local[2]`, `local[4]` on the 12 partitions, live (Avro) and bounded (Parquet), 3 repeats each in rotated order; UC3 over
797,911 catalog messages; HDFS bytes and one Hive aggregate per table over the four days of Experiment 1. **The course asks for the
14 days; the settings were compared on one hour and on one full day, and the 14 days are given at the default setting only (below).**

**run_id.** `p7h-a-avro1r1` ... `p7h-a-parquet4r3`, `p7h-c-uc3*` (Appendix B); format: `p7-exp1b-0704` ... `p7-exp1c-0707`.

| UC1 setting | Wall (s) | msg/s of wall time | Batch median (s) | UC1 peak (MiB) |
|---|---|---|---|---|
| `local[1]` | 46-50 | 3,550-3,890 | 6.3-7.7 | 993-1,107 |
| `local[2]` | 35-40 | 4,420-5,050 | 3.8-5.2 | 1,135-1,276 |
| `local[4]` | 33-41 | 4,400-5,320 | 3.7-4.2 | 1,362-1,506 |

| Format, four days | Triggers | Station health | Candidates | Predictions |
|---|---|---|---|---|
| Avro (MB) | 6.13 | 1.12 | 1.23 | 10.64 |
| Parquet (MB) | 11.50 | 1.68 | 1.04 | 12.70 |
| Hive aggregate, Avro (s) | 13.35 | 12.88 | 10.94 | |
| Hive aggregate, Parquet (s) | 7.71 | 8.80 | 6.38 | |

Source: `docs/results/p7h-performance.json`.

![UC1 throughput by parallelism](../figures/p7h/uc1_throughput_by_parallelism.png)

![Avro against Parquet](../figures/p7h/avro_against_parquet.png)

**Throughput over the 14 days at the default parallelism.** The bounded UC1 run of each evidence day ran at the code's default,
`local[2]` (2 task threads) on the 12 partitions, 40 stations; the time runs from the start of the UC1 container to its exit,
start-up included (`docs/results/p9-14day-uc1-throughput.json`, read from the run logs after the runs):

| Day | run_id | Messages | UC1 (s) | Messages/s | Batches |
|---|---|---|---|---|---|
| 2019-07-04 | `p7-exp1b-0704-bounded` | 4,276,481 | 397 | 10,772 | 86 |
| 2019-07-05 | `p7-exp1b-0705-bounded` | 4,276,365 | 418 | 10,230 | 86 |
| 2019-07-06 | `p7-exp1b-0706-bounded` | 4,234,578 | 406 | 10,430 | 85 |
| 2019-07-07 | `p7-exp1c-0707-bounded` | 4,245,808 | 818 | 5,190 | 85 |
| 2019-07-08 | `p8-0708-bounded` | 4,274,344 | 529 | 8,080 | 86 |
| 2019-07-09 | `p8-0709-bounded` | 4,276,800 | 452 | 9,462 | 86 |
| 2019-07-10 | `p8-0710-bounded` | 4,276,800 | 459 | 9,318 | 86 |
| 2019-07-11 | `p8-0711-bounded` | 4,193,668 | 443 | 9,466 | 84 |
| 2019-07-12 | `p8-0712-bounded` | 4,189,476 | 451 | 9,289 | 84 |
| 2019-07-13 | `p8-0713-bounded` | 4,188,353 | 466 | 8,988 | 84 |
| 2019-07-14 | `p8b-0714-bounded` | 4,189,724 | 408 | 10,269 | 84 |
| 2019-07-15 | `p8b-0715-bounded` | 4,204,448 | 416 | 10,107 | 85 |
| 2019-07-16 | `p8-0716-bounded` | 4,234,669 | 452 | 9,369 | 85 |
| 2019-07-17 | `p8-0717-bounded` | 4,239,935 | 446 | 9,507 | 85 |

In total 59,301,449 messages in 6,561 s of UC1; per day a median of 448.5 s and
9,464 messages per second. 07-07 ran on a busy host (ROADMAP 7g). One run per day: no spread is given. A day runs at
about twice the rate of the hour at `local[2]` (4,420-5,050 per second); hypothesis: the start-up of about 25 s weighs less in a run of
7 minutes.

**One full day at 1, 2 and 4 threads.** UC1 bounded with the defaults of the code on 2019-07-06, 40 stations, from the existing topic
of Experiment 1 (`p6.p7g-c-0706.waveform.chunks`, 4,234,578 messages, read only), one fresh container per setting, in the order
`local[2]`, `local[4]`, `local[1]`, output in scratch folders only (`docs/results/p9-exp5-day.json`, harness `scripts/p9-exp5-day.ps1`).
Unlike the hour runs and the 14 days above, the defaults of the code have no UC4 hook and no triggers topic, so these rates are compared
with each other only. "Span" is the time from the start of the first batch to the end of the last one (without the start-up).

| Setting | run_id | Result | Wall (s) | Messages/s, wall | Messages/s, span | Batches; median (s) | UC1 peak (MiB) | Host CPU before / during, mean (%) |
|---|---|---|---|---|---|---|---|---|
| `local[1]` | `p9-exp5-day-b-local1` | completed; rows equal | 562.3 | 7,531 | 7,720 | 85; 6.40 | 1,542 | 8 / 19.9 |
| `local[2]` | `p9-exp5-day-b-local2` | completed; rows equal | 371 | 11,414 | 11,859 | 85; 4.15 | 1,664 | 17 / 13.7 |
| `local[4]` | `p9-exp5-day-b-local4` | **not possible within the 2 GiB container**: the memory guard stopped it at 1,916.9 MiB after 65 batches (3,249,536 of 4,234,578 messages) | 235.6 (to the stop) | 13,793 (to the stop) | 14,730 (to the stop) | 65; 3.26 | 1,918 | 70 / 19.6 |

Both completed runs consumed every message, and their triggers (84,831 rows) and station-health rows (57,560) equal those of
`p7-exp1b-0706-bounded` apart from `run_id` and the wall-clock fields. One run per setting: no spread is given.

![UC1 on one day by parallelism](../figures/p9/exp5_day_parallelism.png)

On the day, 2 threads give 52 % more messages per second of wall time than 1 (on the hour: +26 %); the start-up before the first
batch is about 12 s of a run of 371 to 562 s. **4 threads do not fit a full day into the 2 GiB container** at the defaults: the UC1
memory rose to the guard after 65 of 85 batches (on the hour it peaked at 1,362-1,506 MiB). Hypothesis (not tested): more task
threads hold more state and buffers in memory at the same time. The host CPU before the `local[4]` run was 70 % (one reading).

**Latencies at real speed** (the two `--speed 1` windows, 5 Dev stations): see section 9 (scoring 2.94 / 7.49 s and 3.14 / 8.63 s,
end to end 7.58 / 10.33 s and 3.84 / 9.56 s). At 40 stations and speed 1 the UC1 lag was 1.34-1.49 s median (the 40-station real-speed check runs of ROADMAP 7f,
`docs/results/p7f-measure.json`).

**Hive.** Query `exp5-formats`: the same aggregate (trigger rows and mean `peak_ratio` per run) over `triggers_avro` for the four
`-live` runs and `triggers_pq` for the four `-bounded` runs of Experiment 1 (`p7-exp1b-0704` ... `p7-exp1c-0707`); both formats give
the same values. The time in the last line is that of the whole query through `scripts/hive.ps1`, both formats together; it is not
comparable with the per-format times of the format table above.

![Hive query exp5-formats](../figures/hive/exp5-formats.png)

**What it means.** From 1 to 2 threads +26 % messages per second; from 2 to 4 +6 %, inside the spread of the repeats (about 25 s of
JVM, Spark and Python start-up dominate a 4-batch hour). Parquet is larger on disk for three of four tables (TIMESTAMP twins and one
footer per micro-batch file) and the Hive read is 1.8-2.6 times faster net of the 3.52 s client cost. All 22 row comparisons equal.

**Limits.** Settings compared on one hour and on one day (one run per setting; `local[4]` did not fit the day); the 14 days only at
`local[2]`; UC3 single runs; write time only through a Python-library stand-in.

---

## 15. Experiment 6: provenance, and the live demo

**Provenance.** Every run writes one row to `experiment_runs` (Parquet) with `track`, `run_kind`, `assets_version`, `code_commit`,
`source_offsets`, `replay_speed`, `replay_offset_ms`, `reorder_lateness_ms`, the rule, feature and model versions, and start and end
time: each job writes a segment to `side/experiment_run_segments` and `finalize_run` writes the run's single row (ROADMAP 4d). The 30
evidence run ids have 30 rows (ROADMAP 8e); runs before 4d have one row per job, shown as one row per run by the view
`experiment_runs_by_run`. Aborted runs have no row by design (Appendix C). An example row is in `docs/results/p2-uc1-live-dev-a.json`
(`run` block).

![Hive query exp6-runs](../figures/hive/exp6-runs.png)

*Hive query `exp6-runs`: the `experiment_runs` rows of the 30 evidence run ids with track, run kind, code commit, rule version,
model versions, replay speed and allowed lateness.*

Five of the 30 evidence runs record a commit with uncommitted changes (`-dirty`, visible in the Hive output): `p7-exp1c-0707-live` /
`-bounded` and `p7-exp1c-uc3-live` / `-bounded` (`0d1f4a4-dirty`: the periodic GC default was not yet committed, ROADMAP 7g) and
`p8b-0714-bounded` (`319cf7b-dirty`: a harness change, scripts only, ROADMAP 8d4). Outside the evidence runs, both real-speed latency
runs record `2afd895-dirty`, and the model `eew_magnitude.v1` records `0477731-dirty`.

**The live demo** (runbook section 8). `demo-run.ps1` starts the cluster without Hive, both jobs, and the producers on the window
2019-07-06 03:17:00-03:22:00 (5 Dev stations, speed 1, two minutes of warm-up sent at once); the screen shows each trigger and the
candidate and magnitude as they appear; `demo-hive.ps1` starts Hive and queries the same rows; `demo-stop.ps1` stops the cluster.
In the two accepted rehearsals (all containers stopped before, Docker Desktop running): first trigger on screen 186.9 / 188.5 s
after the start, candidate and magnitude 20.0 / 17.9 s after the origin, prediction M 4.739 (runbook 8.3; ROADMAP 8i).

![Hive query demo-hive](../figures/hive/demo-hive.png)

*Hive query `demo-hive`: rows per table of the database `demo` at the time of the screenshots. It served `demo-20261223-005003`,
the run of the Kafka-restart drill (ROADMAP 8j, `docs/results/p8j-drills.json`), not one of the two rehearsals above; its counts
equal those of the drill file.*

---

## 16. Hardest data problems

1. **The detector's own history.** STA/LTA keeps a 30 s average: a station still loud from earlier shaking misses the next P
   arrival (57 % of the missed picks on the Dev day) and the start of a replay window changes the triggers (a demo window starting at
   03:19:00 gave an extra trigger 9.6 s before the M7.1 and an estimate of 4.12; with two minutes of warm-up the triggers equal a
   run from 03:17).
2. **Late, revised catalog.** The matching must be redone on revisions, and the scorer reads the highest-ranked row, not the latest
   (4 hidden replacements on the Dev day). Time to match depends on which version one counts (303 s to the first match, 57,953 s
   by the scorer's row).
3. **Duplicate chunks in the source.** The 07-15 file of `CI.CLC..HHZ` holds 14 duplicate chunk starts; the course producer crashes
   on them (a tie in its heap). A wrapper keeps both chunks and leaves the course file untouched.
4. **Memory on one laptop.** UC1 reached 2,014 of 2,048 MiB at 5 stations (ROADMAP 6e); the cause was glibc allocator arenas and
   RocksDB state commits (ROADMAP 7c, 7d), fixed by 2 arenas, changelog checkpointing and 4 state partitions. HiveServer2 runs close to
   its limit (1,506 of 1,536 MiB while the 14 days were registered and counted in Hive).
5. **Missing and gapped data.** `CI.CLC..HHZ` is missing at the source on 07-12 to 07-14; health rows show the gap (56,121 instead of
   57,560 rows on those days).

---

## 17. What Kafka Streams or Flink would have done differently

This section is **reasoning, not measurement**: neither track was run.

- **Latency.** Flink processes record by record; the micro-batch cost that dominates our latency budget (chunk sent to UC1 ready
  7.1 s median at real speed) would likely be much smaller. Kafka Streams also processes per record.
- **Timers on quiet partitions.** Spark has one global watermark per query, so we drove event time per partition by hand (chunks and
  heartbeats, no timers). Flink's per-partition watermarks with `withIdleness` and keyed timers, or Kafka Streams'
  `max.task.idle.ms` and punctuators, would express the reorder buffer more directly.
- **Exactly-once to the outputs.** Our exactly-once tables needed an own writer (staging, rename, compare on replay). Flink's
  `FileSink` with checkpoints gives this for files; Kafka Streams with `exactly_once_v2` gives it for topics but needs an HDFS writer
  (Connect or own code), and the derived trigger topic would become exactly-once instead of at-least-once.
- **Bounded runs.** Flink's bounded `KafkaSource` in STREAMING mode is the closest equivalent of our `AvailableNow`; Kafka Streams has
  no bounded mode (stop at recorded end offsets by hand).
- **Python helpers.** Both would need the Java helpers of the course package; our core reuses the Python helpers unchanged.

---

## 18. Limits and deviations

The report states every item below; the detail is in the named sections and in the ROADMAP (the items carried into the report phase).

1. **14-day completion:** per-day runs with a derived 14-day aggregate, no state across midnight; the 4 days of Experiment 1
   reused after a reuse proof (ROADMAP 8c); `CI.CLC..HHZ` missing on 07-12 to 07-14; 07-15 with the tiebreak producer; the SHA-256 values of
   one earlier download lost and the manifest regenerated from the files on disk; `p8-0710` marked aborted by a false alarm of a row
   check (it counted each listed path twice) and kept as evidence after review; slow live producers on 07-08, 07-13 and 07-17 with the host CPU busy, cause unknown;
   a drop of free space on C: during one block (external, not identified) and a repartition of the drives before the last block; the
   export folders of the Hive registration session moved after it.
2. **Aborted runs, not evidence** (Appendix C).
3. **Demo:** a warm-up window; the M7.1 estimate 4.739 in the demo against 4.76 in `p6-lat-m71-a` (different trigger times, the
   features were not compared); the stack guard counts the producers; the full demo was shown from stopped containers with Docker
   Desktop running, not after a restart of Docker Desktop or the machine; engine kill and late data were cited, not drilled;
   `demo-hive` restarts HiveServer2 by itself; HiveServer2 memory was not sampled in one drill (only raw cgroup peaks of 1,398 and
   1,299 MiB); Kafka ends with exit code 137 at every stop (0 records lost on the next start).
4. **HiveServer2 memory margin:** 1,275 of 1,280 MiB in the first Hive stages (ROADMAP 2, 3; limit raised to 1,536 MiB); raw cgroup at the limit in two
   earlier Hive stages (36 and 12 `max` events, 0 OOM); peaks 1,396-1,506 MiB later with 0 `max` events; at the limit again in the Hive
   pass of this report (16 queries: raw cgroup peak 1,536 MiB, 288 `max` events, 0 OOM, no restart;
   `docs/results/p9-hive-pass.json`).
5. **UC4 underestimation** (section 9) and **v2 not adopted** (section 12); **UC1 rule v2 not adopted** (section 12).
6. **Scorer rank rule** hides 4 replaced matches (section 7).
7. **UC1 minima-slope deviation** of one 40-station gate run (+96 MiB per 10 minutes against +20; heap flat; peak 1,603 MiB),
   accepted; **hour-boundary pause** of UC1 (10.6 s in that run), cause not isolated.
8. **Scorer figures over 14 days:** read as in sections 6, 7 and 9; the counts are small for UC4 (107 events).
9. **Reduced scope of the experiments:** Experiment 1 at 14 days (per-day runs); Experiments 2, 4 and 5 on one hour of 2019-07-06
   (speeds 20, 20 and max), Experiment 5 also on one full day (one run per setting, 4 threads stopped by the memory guard) and over
   the 14 days at the default setting only; Experiment 3 on one day.
10. **Provenance with uncommitted changes:** five evidence runs (section 15: four with the periodic GC default not yet committed, one
    with a harness change), both real-speed latency runs and the model `eew_magnitude.v1`.
11. **`p6-val2018-a` not run:** the 2018 MAE comes from training rows.
12. **UC3:** AUC below the base rate; base rate 0 in 36 cells; `region_profiles_pq` written only by scratch runs; one `MSCK REPAIR`
    of 730 partitions failed with `RetryException` and passed on repeat; the Spark container at its 2 GiB limit during the MLlib fits.
13. **Host load and items not investigated:** host CPU 31-95 % at the start of sessions; HiveServer2 and the stack higher in the
    second cold start than in the first; 10 mixed GC pauses in one bounded run against hundreds in the others.
14. **Source topics:** scratch topics `p*.*` with the fixed partitioning and producers, not `seis.*` (section 4).

---

## 19. How to run

The full operating guide is `docs/runbook.md`: requirements (section 1), first-time setup from a clean clone (section 2; tested from a
fresh clone on 2026-12-24 up to the tests, without starting the cluster, with the Dev download only and on the development
computer), daily start and stop with
`scripts/demo-start.ps1` and `scripts/demo-stop.ps1` (3), running UC1 to UC4 live and bounded, the scorer and Hive (4), stop and
resume (5), checks after a run (6), troubleshooting (7), the demo (8). The demo in three commands:

```powershell
.\scripts\demo-run.ps1
.\scripts\demo-hive.ps1
.\scripts\demo-stop.ps1
```

---

## 20. Data citations

- Southern California Earthquake Data Center (SCEDC), Caltech: waveforms, phase picks, catalog and station metadata,
  doi:10.7909/C3WD3xH1; served from the AWS Open Data bucket `s3://scedc-pds`.
- Southern California Seismic Network (SCSN, network code CI), Caltech/USGS: doi:10.7914/SN/CI.
- California Geological Survey, Fault Activity Map of California (fault lines of the course package).
- The catalog publication delays and revisions are simulated by the course package.

---

## Appendix A. The 14 live runs (scorer, `docs/results/p8e-14day.json`)

| Day | run_id | UC1 precision | UC1 recall | UC2 candidates | UC2 matched rate | UC2 false per day | UC4 MAE | UC4 hits / misses / false alarms |
|---|---|---|---|---|---|---|---|---|
| 2019-07-04 | `p7-exp1b-0704-live` | 0.219 | 0.370 | 1,845 | 0.377 | 700 | 0.728 | 4 / 12 / 42 |
| 2019-07-05 | `p7-exp1b-0705-live` | 0.385 | 0.327 | 3,200 | 0.587 | 1,075 | 1.197 | 1 / 3 / 3 |
| 2019-07-06 | `p7-exp1b-0706-live` | 0.252 | 0.425 | 4,112 | 0.611 | 1,344 | 0.675 | 24 / 48 / 95 |
| 2019-07-07 | `p7-exp1c-0707-live` | 0.219 | 0.508 | 3,817 | 0.393 | 1,926 | 0.753 | 1 / 1 / 2 |
| 2019-07-08 | `p8-0708-live` | 0.239 | 0.494 | 3,832 | 0.351 | 2,074 | 0.874 | 0 / 0 / 0 |
| 2019-07-09 | `p8-0709-live` | 0.266 | 0.465 | 3,633 | 0.457 | 1,609 | 1.099 | 0 / 0 / 0 |
| 2019-07-10 | `p8-0710-live` | 0.268 | 0.467 | 3,740 | 0.448 | 1,686 | 1.114 | 0 / 4 / 6 |
| 2019-07-11 | `p8-0711-live` | 0.245 | 0.508 | 3,485 | 0.419 | 1,648 | 1.104 | 0 / 5 / 2 |
| 2019-07-12 | `p8-0712-live` | 0.245 | 0.514 | 3,494 | 0.436 | 1,525 | 1.154 | 1 / 0 / 3 |
| 2019-07-13 | `p8-0713-live` | 0.220 | 0.606 | 3,243 | 0.295 | 1,765 | 1.068 | 0 / 0 / 0 |
| 2019-07-14 | `p8-0714-live` | 0.203 | 0.633 | 3,216 | 0.265 | 1,831 | 1.077 | 0 / 0 / 6 |
| 2019-07-15 | `p8b-0715-live` | 0.202 | 0.630 | 3,278 | 0.259 | 1,826 | 1.042 | 0 / 1 / 0 |
| 2019-07-16 | `p8-0716-live` | 0.200 | 0.644 | 3,192 | 0.249 | 1,793 | 1.085 | 0 / 1 / 0 |
| 2019-07-17 | `p8-0717-live` | 0.193 | 0.611 | 3,411 | 0.242 | 1,934 | 1.132 | 0 / 1 / 1 |
| 14 days, derived | `p8-14d-live` | 0.244 | 0.473 | 47,498 | 0.394 | 1,624 | 0.994 | 31 / 76 / 160 |

On 07-08, 07-09 and 07-13 hits and misses are both 0: the catalog has no M >= 4 event within 100 km on those days.

## Appendix B. Run lists

- Experiment 1 bounded twins: the same ids with `-bounded` (`p8b-0714-bounded` was run alone on the topics of the live session);
  UC3 `p7-exp1c-uc3-live`, `p7-exp1c-uc3-bounded`.
- Experiment 2: `p7i-a-j0l1r1`, `p7i-a-j0l5r1`, `p7i-b-j5l1r1`, `p7i-b-j5l5r1`, `p7i-c-j5l1r2`, `p7i-c-j5l5r2`, `p7i-d-j0l1r2`,
  `p7i-d-j0l5r2`.
- Experiment 3: `p7k-b-v2`, `p7k-b-r2`; baseline `p7-exp1b-0706-live`.
- Experiment 4: `p7x4-b-uc1grace`, `p7x4-b-uc1kill9`, `p7x4-b-uc4kill9`, `p7x4-c-uc1kill9`, `p7x4-c-uc4grace`, `p7x4-c-uc4kill9`,
  `p7x4-d-uc1killcommit`, `p7x4-d-uc1killfile`, `p7x4-d-uc4killfile`, `p7x4-e-uc1kill9r2`, `p7x4-e-uc1killcommit`,
  `p7x4-e-uc4kill9r2`; reference `p7i-a-j0l1r1`.
- Experiment 5: `p7h-a-avro1r1` ... `p7h-a-avro4r3`, `p7h-a-parquet1r1` ... `p7h-a-parquet4r3`, `p7h-c-uc3live1r1`,
  `p7h-c-uc3bounded1r1`, `p7h-c-uc3bounded2r1`, `p7h-c-uc3bounded4r1`.
- Dev stations: `p2-uc1-live-dev-a`, `p2-uc1-bounded-dev-a`, `p3-live-dev-a`, `p3-bounded-dev-a`, `p4-live-dev-a`, `p4-bounded-dev-a`,
  `p6-live-dev-a`; UC3 `p5-backtest-d1`; latency windows `p6-lat-m71-a`, `p6-lat-m64-b`.

## Appendix C. Aborted runs (not evidence)

Their files stay in `/seismic` (append-only); they are not exported, registered, reconciled or scored and have no `experiment_runs`
row (`scripts/p8_serve.py`, `ABORTED`; `docs/results/phase7-summary.md`).

| run_id | What happened | Files in `/seismic` |
|---|---|---|
| `p6-lat-m64-a` | the host went on battery and slept during the replay; UC1 failed with a Kafka timeout | 86 |
| `p7-exp1-0704-live` | the live chain ran through, the bounded UC1 of the same session was stopped by the memory guard | 518 |
| `p7-exp1-0704-bounded` | stopped by the UC1 memory guard at 1,907.7 MiB after 59 of 86 batches | 118 |
| `p7-exp1b-0707-live` | UC1 died with `No space left on device` (512 MiB tmpfs) after 46 of 86 batches | 281 |
| `p8-0714-bounded` | stopped by the free-space rule of C: (external drop of 1.32 GB) | 140 |
| `p8-0715-live` | the course waveform producer crashed on 14 duplicate chunk starts | 458 |

`p8-0715-bounded` was never started. Aborts that wrote nothing to `/seismic`: the first attempt of Experiment 4 and the first attempt of Experiment 3.
