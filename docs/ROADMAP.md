# Seismic Pulse: project roadmap

References such as "§4" point to sections of the course project document (Seismic Pulse, Term Project v4).
Submission deadline: 30 December 2026.

## 1. Goal and architecture

Seismic Pulse is a Kappa pipeline for earthquake detection, forecasting and early magnitude estimation. Two weeks of 2019
Ridgecrest seismometer data (4-18 July 2019, about 40 HHZ stations) are replayed through Kafka as if they were live, processed
by one code base that runs both as a live stream and as a bounded rebuild, written to HDFS behind Hive tables, and checked by
the course scorer against the official catalog and phase picks.

```
 producers (Linux containers)        engine (PySpark, Track A)            storage / serving            evaluation
 -----------------------------       ---------------------------------    -------------------------    --------------
 waveform chunks  -> seis.waveform.chunks --+                             /seismic/live/*    (Avro)
                                            +-> Spark Structured Streaming -> /seismic/bounded/* (Parquet) -> course scorer
 catalog feed     -> seis.catalog.feed    --+   live: continuous query        Hive external tables          (JSON metrics,
                                                bounded: Trigger.AvailableNow, same code                    one run_id per run)
```

- One replayable event log (Kafka) and one code base. The live run reads the topics as a stream; the bounded run reads a closed
  offset range of the same topics as fast as possible and stops (§5). There is no separate batch pipeline for stateful logic.
- Track A (Spark, PySpark, Structured Streaming 4.x). Kafka 4.1, HDFS 3.4 and Hive 4.0.1 are the course cluster (§6).
- Two clocks are never mixed: `_event_ms` fields are on the 2019 time line, `_wall_ms` fields record when the system acted
  (§3.2). All times are UTC.
- Output contract: six tables fixed by the course (§7): `triggers_avro`, `candidates_avro`, `station_health_avro`,
  `predictions_avro`, `region_profiles_pq`, `experiment_runs`.
- Every result must be rebuildable from the replay set: waveform chunks, catalog feed, static files, and versioned rules and
  models (§3.3).

## 2. Phase overview

| Phase | Scope | Status |
|---|---|---|
| 0 | Environment and cluster | Done |
| 1 | Replay into Kafka, Spark runtime, speed-layer skeleton (includes the technology spike, §6) | Done (real topics not yet filled, owner decides) |
| 2 | UC1 station triggers | Done |
| 3 | UC2 candidates and catalog matching | Done |
| 4 | Batch and serving layer in Hive | Done (`predictions_avro` and `region_profiles_pq` empty until Phases 5 and 6) |
| 5 | UC3 7-day forecasts (`forecast_m3_7d`) | Done (5a-5e) |
| 6 | UC4 early magnitude (`eew_magnitude`) | Done (6a-6f) |
| 7 | Scorer integration and evaluation | Done (7a-7l, see `docs/results/phase7-summary.md`) |
| 8 | 8A 14-day completion (8b-8f) and 8B demo hardening (8g-8k) | 8A done (8a-8f, 14 of 14 days, evidence 07-04 to 07-17, results in `docs/results/p8e-14day.json`); 8B done (8g clean start, 8h runbook, 8i demo replay, 8j failure drills, 8k close); **Done (8a-8k, 2026-12-23)** |
| 9 | Report and submission | In progress (9a coverage, 9b report draft and 9c Hive evidence pack done; 9d Hive session and screenshots, 9e clean-clone check and archive, 9f slides and full rehearsal open) |

Grading weights (§8.3): UC1 15, UC2 15, UC3 15, UC4 10, Kappa 15, Robustness 20, Report and demo 10.

## 3. Phases

### Phase 0: Environment and cluster

- **Status:** Done.
- **Goal:** a reproducible local cluster and Python environment that survive restarts without data loss.
- **Prerequisites:** course package verified against its checksums.
- **Deliverables / facts established:**
  - Course package verified: 8020 of 8020 files match `SHA256SUMS`. It is read-only input and is not tracked.
  - Repository, Windows virtual environment with pinned requirements, cluster wrapper `scripts/compose.ps1` and
    `docker/compose.override.yml` (project name `seismic`, course file plus override).
  - HDFS format fix: the stock course compose runs `hdfs namenode -format -force` on every start because the name directory it
    guards is never the one in use. The override puts the name directory and the guard on the same path inside a volume, so the
    NameNode is formatted once.
  - Persistence: Kafka logs, NameNode metadata, DataNode blocks and the Hive metastore DB live in four named volumes. Four
    stop/start cycles left Kafka topics, HDFS files and Hive tables identical (16 compared values, no differences). No anonymous
    volumes remain.
  - Start and stop behaviour: healthchecks with ordered start; the Hive services run their JVM as PID 1 so `stop` finishes in
    about 3 s with exit code 143; `start --wait` takes about 34 s on a warm machine.
  - Memory: container limits total 4992 MiB (idle use about 2 GiB), inside an 8 GB WSL VM cap.
  - Hive 4.0.1 schema is initialised with `-initOrUpgradeSchema`, which is safe on every start. The six contract tables were
    applied once (the DDL is not idempotent).
  - Windows Smart App Control blocks ObsPy's native `mseed` extension on the host. ObsPy-dependent code (producers, helper
    tests) therefore runs only in Linux containers from a pinned `python:3.12-slim` image digest. The scorer, `fastavro` and
    `pyarrow` run on the host.
  - Smoke tests passed for Kafka (produce/consume) and HDFS (write/read after restart).
- **Exit criteria (met):** five services healthy; state identical across stop/start cycles; memory within limits; contract
  tables exist in Hive.
- **Deviations:** none from the course document. Carried into Phase 1: an Avro row read back through Hive, behaviour under load,
  and the fact that the DataNode port is not published (engines that write to HDFS must run inside the compose network).

### Phase 1: Replay into Kafka, Spark runtime, speed-layer skeleton

- **Status:** Done (1a and 1b, 2026-12-09/10). Not done on purpose: the real topics `seis.waveform.chunks` and
  `seis.catalog.feed` have not been written; the owner decides when the code is stable (§3.3).
- **Phase 1a results:**
  - Engine: image `seismic-spark:4.0.2` (official Spark 4.0.2 distribution and Java 17 from a pinned `apache/spark` digest, on
    the pinned `python:3.12-slim`; Kafka and Avro jars baked in, listed in `docker/spark/jars.lock`). Compose service `spark`
    (profile, 2048 MiB limit, `init: true`) inside the cluster network. Measured peak memory of the whole stack during a run:
    3.65 GiB (the engine itself 865 MiB); no container was OOM-killed.
  - Replay: reference producers run in a Linux image with a shared `--wall-zero` (one replay offset is logged) into scratch
    topics `p1.seis.waveform.chunks` (12 partitions) and `p1.seis.catalog.feed` (1 partition), retention unlimited. Dev window
    2019-07-06 03:00-04:00: 18,000 chunks plus 43,200 heartbeats (61,200 messages); catalog day: 7,670 messages. The consumed
    content has the same fingerprint as the producers' dry runs. The real topics were not written.
  - Bounded skeleton (`src/jobs/phase1_chunk_index.py`, `Trigger.AvailableNow`): 18,000 Parquet rows on HDFS equal the chunks in
    Kafka and in the dry run (per-station counts, sample sums and time ranges identical), queried through a Hive external
    table; one `experiment_runs` row per run.
  - Avro written by Spark with the contract schemas (arrays, maps, nullable unions, partition folders) is returned unchanged by
    Hive, and the course scorer's loader reads the files.
- **Phase 1b results:**
  - Live mode (processing-time trigger, 10 s) ran end to end against a topic that a replay filled at 60x: 18,000 Avro rows in
    Hive, equal to the producer dry run (per-station counts, sample sums, `(seed_id, start_event_ms)` unique).
  - Graceful stop between two micro-batches and restart from the checkpoint: 18,000 rows, 0 lost, 0 duplicates.
  - `docker kill` during a micro-batch and restart: 18,000 rows, 0 lost, 0 duplicates. In the run that hit the window the
    killed batch had left one uncommitted Avro file in the sink directory (listed on HDFS, absent from the sink's commit
    log); the resume deleted it before Spark rewrote that batch. Other kills landed before the write (nothing to clean) or
    after the commit-log entry (Spark skips the rewrite), also with exact counts.
  - Guarantee achieved: exactly-once for committed output (source offsets and sink commit log in the checkpoint; a replayed
    batch is idempotent for readers of the commit log), made true for directory readers (Hive, the scorer) by
    `reconcile_sink` on every resume (since Phase 4a only with `--reconcile-delete`). Between a kill and the restart the directory can hold an uncommitted (possibly
    truncated) file; no consumer should read the live tables in that window.
  - Stateful probe: `transformWithStateInPandas` (Spark 4.0 operator v2, RocksDB state store; chosen over
    `applyInPandasWithState`, which has one state value and one timeout per key and is superseded). Key = Kafka partition,
    one event-time timer per key. The 8 heartbeat-only partitions fired their timer in the first batch whose watermark
    passed it, not before; the 4 chunk partitions never fired. Live and bounded output are identical; a graceful stop and a
    `docker kill` with the timers pending, then a resume, give the identical rows (`out/logs/timer_probe_proof.txt`).
    Observation: the watermark is global to the query, so quiet partitions are advanced by the busy ones; heartbeats keep it
    moving only when all data stops. `multipleWatermarkPolicy` matters when two streams (waveform and catalog) are
    combined (Phase 3).
  - Memory: engine container peak 1,227 MiB (probe, RocksDB and the Python worker) and 996 MiB (live chunk index) against
    its 2,048 MiB limit; whole stack peak 3.90 GiB (budget 6.5 GiB); no container was OOM-killed (`docker events`).
  - Cleanup: the nine `p1.*` topics, the Hive table `spike.chunk_index_pq` (definition only, files stay) and the abandoned
    checkpoint of the first failed run were removed.
- **Goal:** prove that the chosen engine can carry the whole design (the technology spike, §6) and put the skeleton of the
  live/bounded code base on the cluster.
- **Prerequisites:** Phase 0.
- **Deliverables:**
  - Phase 1a: runtime, replay, bounded skeleton.
    - Spark 4.x engine container inside the compose network, within the remaining memory budget.
    - Reference producers run in Linux containers with a shared `--wall-zero`; the replay offset of each run is logged (§3.2).
    - Dev-tier replay (stations CLC, TOW2, SRT, JRC2, SLA; 2019-07-06 only, §2.3) into scratch topics named `p1.*`.
    - Shared module with live and bounded launchers, so the bounded run is the same query on bounded input
      (`Trigger.AvailableNow`, §5); configuration file tagged `rule_version=v1` (§4); an `experiment_runs` row written for every
      run (§5 experiment 6); file sinks that roll by size or time to avoid tiny HDFS files (§9).
    - Avro written by the engine and read through a Hive table.
  - Phase 1b: recovery and timers.
    - Graceful stop and hard kill of the live job followed by restart, with no lost and no duplicated output.
    - Stateful event-time timer probe: keyed state, and a timer that fires on a quiet partition (heartbeats plus
      `spark.sql.streaming.multipleWatermarkPolicy`, §6).
    - Cleanup of the scratch `p1.*` topics, done only with explicit owner approval.
  - Replay set: the real topics `seis.waveform.chunks` and `seis.catalog.feed` are filled once, as the clean replay set, only
    after the code is stable (§3.3). Retention choice (keep both topics, or archive chunks in HDFS and replay with original
    timestamps) is made after measuring size on the Dev tier; the full tier is about 24 million messages and 19 GB raw before
    replication and checkpoints.
  - Technology spike write-up for the report (graded within the Kappa points, §6).
- **Exit criteria:**
  1. The same stateful job produces identical output live and bounded on Dev-tier data.
  2. A timer fires on a quiet partition; the probe shows the firing in the output.
  3. A killed and restarted live job produces no missing and no duplicate rows, checked with Hive queries; the guarantee
     achieved is named.
  4. Avro written by the engine is readable through its Hive table (count and one row compared with the source).
  5. The engine runs within the memory budget next to the cluster; peak memory is recorded.
  6. The `p1.*` scratch topics are removed (with approval); the real topics hold the clean replay set with offsets recorded.
- **Deviations:** if the spike fails, the first response is a reduced scope within Track A (for example fewer stations,
  simpler state, smaller micro-batches). A switch of track happens only if the failure is fundamental, and is recorded in the
  change log. Adjustment required by the course document: the spike comes first (§6), so it is part of this phase.
  Deviations found in Phase 1a:
  - Python: the official Spark image ships Python 3.10 and no pandas/pyarrow, below the course's 3.11+. The engine image is
    therefore built on the pinned `python:3.12-slim` with the official Spark distribution copied in.
  - File sink commit log: Spark's file sink keeps `_spark_metadata` in its output directory and silently skips a batch that the
    directory has already committed, so a second run with a fresh checkpoint wrote nothing. The skeleton now writes each run
    to its own `run_id=<id>` folder and fails a bounded run that read zero rows. How the shared contract table locations
    (`/seismic/live/<table>/`, no run folder) avoid the same trap is open and is decided in Phase 4.
  - Avro codec: Spark's default (snappy) cannot be read by `fastavro`, which the course scorer uses; Avro is written with
    `deflate`.
  - Reference chunker: these stations' samples sit 8 ms off the 2 s grid, so every window yields a 199-sample chunk and a
    1-sample chunk, twice the nominal number of chunks. All groups feed identical records; Phase 2 must handle 1-sample chunks
    and the full-tier message estimate (about 24 million chunks, §3.3) is roughly doubled.
  - The reference producers hard-code their topic names; a wrapper replaces the topic and refuses anything but `p1.*`.
  - tmpfs `/tmp` of the engine container needs `exec` (JVM native libraries such as Snappy are extracted there).
  - Phase 1b: the engine image gained `protobuf` (needed by `transformWithStateInPandas`), and a launcher that
    stops gracefully between micro-batches and removes uncommitted sink files on resume (see the results above). A first
    version of that cleanup read the commit log with Spark's text reader, which treats paths below `_spark_metadata` as hidden,
    found no committed files and deleted one committed output file of a scratch run; it now reads the log with the Hadoop API
    and refuses to delete when it cannot read it.
  - One `experiment_runs` row is written per process segment, so a resumed run has several rows with the same `run_id`
    (none for a killed segment); since Phase 4d the segments go to `side/experiment_run_segments` and `finalize_run`
    writes the run's single row.
  - Known scratch rows and leftovers (kept): the `experiment_runs` row of the run that wrote nothing (`...T182409`,
    `input_rows` 0) and rows of the 1b test runs; HDFS scratch under `/spike/**` (run folders, checkpoints, the files of the
    dropped table `chunk_index_pq`, an empty run folder `p1-live-a` and the probe output of `p1-probe-restart` whose one file
    was deleted by the bug above); Kafka topic `smoke.test`.

### Phase 2: UC1 triggers

- **Status:** Done (2a core without Spark, 2b streaming operator and table writer, 2c one Dev hour with restart tests and
  offline references, 2d full Dev day and scorer).
- **Phase 2a results:**
  - Trigger core in `src/seismic/uc1.py`. All five ordering fixtures give the expected triggers, duplicate counts, too-late
    counts and resets for L = 1 s and L = 5 s; the output does not change when the state is stored and reloaded at random
    points or when the signal is cut into other chunk sizes. The course helper vector tests pass (6/6, Linux container).
  - One real hour (2019-07-06 03:00-04:00, five Dev stations): ON/OFF times equal to the helpers run over the unchunked
    trace (477 trigger events). Core time 0.23 s per station-hour on one core, about 28 s for the Dev day, so the pure
    Python helpers are kept (no vectorised rewrite).
  - Definitions used: a chunk is too late when later audio of its channel has already entered the filter; `peak_ratio` is
    the ratio at onset for `TRIGGER_ON` and the largest ratio of the episode for `TRIGGER_OFF`; `mean_delay_ms` is how far
    the partition's event-time clock was past the chunk's end when it arrived.
- **Phase 2b results:**
  - Job `src/jobs/uc1_triggers.py`: `transformWithStateInPandas` keyed by Kafka partition (12 shuffle partitions), the
    state of a partition as one value in RocksDB, records processed in offset order. Probe: without a watermark the
    processor receives every row; with one, rows older than it are dropped before the processor, so too-late chunks could
    not be counted.
  - The ten fixture runs (five orders, L = 1 s and 5 s) through Kafka and Spark give the expected triggers, duplicate and
    too-late counts, and the same rows as the core run directly on the files.
  - One real hour: bounded, live (other micro-batches), and a bounded run that failed between two renames and was resumed
    hold the same 476 triggers and 295 health rows. They lack one `TRIGGER_OFF` of the helper reference, in the last
    seconds of the replay (open tail, below). Engine peak 1,371 MiB, whole stack 3.60 GiB.
  - The course scorer gives the same UC1 result for a run with or without the other run's twin in the export (it filters
    by `run_id` in `load()` before matching).
- **Phase 2c results** (one real hour, 2019-07-06 03:00-04:00, five Dev stations):
  - Offline references: the run's ON/OFF times equal the course helpers run over the unchunked trace, and a detector
    built from ObsPy only gives the same events with 0 ms difference, up to the unreleased end of the replay (one
    `TRIGGER_OFF` of the helpers lies in it).
  - Bounded and live runs with different micro-batches hold the same rows.
  - Live job interrupted while the replay (20x) was arriving, then resumed: graceful stop between batches, `docker kill`
    during a batch, and `docker kill` after the batch's trigger file was in place but not its health file. Each time 476
    of 476 triggers and 295 of 295 health rows, none lost, extra or repeated, also checked in Hive. An injected failure
    between two renames gives the same result. Guarantee: exactly-once output in the tables.
  - Health: 295 rows, no duplicates, no late chunks, no gaps. Engine peak 1,484 MiB (limit 2,048), whole stack
    3.81 GiB, no OOM.
- **Phase 2d results** (Dev day 2019-07-06, five stations, code commit `8dcb16d`):
  - Replay into `p2.dev.waveform.chunks`: 432,000 chunks, 1,468,800 messages, same fingerprint as the producer dry run.
  - Live run `p2-uc1-live-dev-a` (Avro) and bounded run `p2-uc1-bounded-dev-a` (Parquet) under `/seismic`: 11,454 trigger
    rows (5,727 `TRIGGER_ON`) and 7,195 health rows (every station, every minute 00:00-23:58), identical, no repeated
    rows. Hive counts equal the file rows (live tables; the bounded copies have no Hive table yet).
  - Course scorer, whole day: precision 0.401, recall 0.384, F1 0.392, median trigger minus pick +100 ms, p95 1.6 s; the
    same for both runs, with or without the other run's copy in the export. L = 5 s (run `p2-uc1-bounded-dev-L5`, under
    `/spike`) gives identical rows. Result files in `docs/results/`.
  - Wall time: dry run, replay and verification 2 min 50 s; live run 5 min, bounded run 2 min. Engine peak 1,746 MiB
    (limit 2,048), whole stack 4.48 GiB, no OOM. HiveServer2 peaked at 1,275 of 1,280 MiB.
- **Why recall is low** (analysis only, nothing tuned; `src/replay/diagnose_uc1.py`):
  - Recall is 0.54-0.63 in the three hours before the M7.1 and 0.24-0.33 in the six hours after it: picks rise to 360-540
    an hour while triggers stay near 250. The hour used in 2b and 2c is the worst of the day.
  - Of 3,676 missed picks: 57% have a ratio below 1.5 within 2 s of the pick (the 30 s average is still high from earlier
    shaking, or the arrival is weak); 26% get a trigger 2-10 s later (at 10-40 km about 60% of these are within 1 s of
    the expected S arrival, so the S wave probably triggered); 14% reach 1.5-4; 3% arrive while the station is still
    triggered; under 1% share a trigger with another pick. The replay tail and the warm-up cost 3 picks.
  - All five stations are scored (recall 0.35-0.41 each). A wider pick window would give recall 0.44 at 3 s and 0.49 at
    5 s; the official window stays 2 s.
  - 2,422 triggers have no catalog pick within 10 s. 46% of them coincide with triggers at two or more other stations
    (probably events missing from the pick list); at CLC and JRC2 they are two to six times more frequent in local
    daytime (probably noise). Both readings are inferences from one day.
  - Candidate changes for a v2 rule, none applied: a shorter long-term window or a higher pass band (aimed at the large
    first group and the late triggers; effect unknown, and the course helpers fix both values, so it needs its own
    STA/LTA); ON threshold 3.5 (142 missed picks have a peak ratio above 3.5, about 2.4 points of recall, probably at
    some cost in precision; an estimate, since a lower threshold also changes when a station is already triggered).
    v1 stays the reference.
- **Goal:** turn waveform chunks into station trigger events and per-minute station health (§4 UC1).
- **Prerequisites:** Phase 1 (engine, replay, shared module).
- **Deliverables:**
  - Per-channel reordering with allowed lateness L (compared at 1 s and 5 s): duplicates dropped and counted, too-late chunks
    sent to a side output and treated as gaps, heartbeats advance time but never enter the signal.
  - Band-pass filter and recursive STA/LTA from the provided helpers, with state carried between chunks; helpers reproduce the
    shared test vectors.
  - `TRIGGER_ON` above 4.0 and `TRIGGER_OFF` below 1.5; reset after a gap longer than 1 s and a 30 s silent warm-up.
  - Station health every minute: chunks, duplicates, too-late chunks, gap seconds, mean delay.
  - Thresholds in the rule file, tagged `rule_version=v1`.
  - Writers for `triggers_avro` and `station_health_avro`.
- **Exit criteria:**
  - All five ordering fixtures (in order, reversed, duplicated, jittered, gapped) give the expected triggers, duplicate counts
    and too-late counts for L = 1 s and L = 5 s.
  - Scorer UC1 output (precision, recall and trigger latency against the official P picks, one-to-one within 2 s) is produced
    for the Dev tier and stored with its `run_id`.
  - Both tables are queryable in Hive for that run.
- **Deviations:**
  - Sink: the contract tables are written from `foreachBatch` by `src/seismic/sinks.py` (staging outside the tables, then
    rename to a name made of run id and batch id), not by Spark's file sink: one stateful query feeds several tables, a
    shared table directory with a file-sink commit log silently skips a new run, and no file in a table is ever deleted.
    `run_id` stays a data column, with only the partitions of the contract DDL.
  - UC1 uses no watermark and no timers: event time advances through the chunks and heartbeats of the same partition. The
    final L + 2 s of a replay are therefore not processed and the last health minute stays open.
  - The Dev day has no late chunks, so the `late_chunks` side output holds no rows and no table was registered for it.
  - Each micro-batch writes one file per table that has rows (30 per table for the day at 50,000 messages a batch). A
    live run at `--speed 1` would write up to one per table every 10 s; since Phase 4d `--live-trigger-seconds` sets that
    interval, and compaction is an optional item of Phase 9.

### Phase 3: UC2 candidates and catalog matching

- **Status:** Done (2026-12-10/11). Steps: 3a core without Spark, 3b UC1 publishes triggers and partition clocks to a derived
  topic, 3c Spark job and catalog replay on one hour, 3d recovery, 3e full Dev day and scorer.
- **Phase 3e results** (Dev day 2019-07-06 into the contract tables, code commit `881193d`; runs `p3-live-dev-a` and
  `p3-bounded-dev-a`, UC1 and UC2 under one run id each; results in `docs/results/`):
  - Both runs: 986 candidates, 709 confirmed, 637 matched, 4,324 candidate rows and 4,324 history rows, equal to each
    other and to the offline core; no repeated row, no late trigger, no catalog event held by two candidates (the M7.1 hour
    included). UC1 rows equal Phase 2's (11,454 triggers, 7,195 health rows).
  - Course scorer (`--uc 1,2`, identical for both runs): matched rate 0.898, 72 false candidates a day, discarded share
    0.281, catalog recall (M >= 2.5 within 100 km) 0.260, agreement with its own matching 0.994. UC1 unchanged (F1 0.392).
  - Time to match: to the first match median 303 s, p95 565 s; the scorer's figure (version of its row) median 57,953 s,
    p95 477,418 s. 237 matches (207 candidates) were later replaced by another event; the scorer shows 4 of those
    candidates their older event (Phase 9 lists them).
  - `/seismic` was only added to: the 122 files that existed keep their size, time and checksum.
  - Hive: `count(*)` per run equals the rows of the files for `candidates_avro`, `candidate_transitions_avro`,
    `triggers_avro` and `station_health_avro`. A `REVISED` example (candidate `000f7c910e147c86`, event 38459199 v1 -> v2)
    and a late `UNMATCHED` -> `MATCHED` example (`5e3d001466157a75`, event 38456279) are shown from the history table.
  - Memory peaks: UC1 1,776 MiB, UC2 1,493 MiB, whole stack 4.63 GiB with Hive stopped; 3.12 GiB during the Hive queries,
    HiveServer2 at 1,275 of 1,280 MiB; no OOM.
  - Scorer behaviour confirmed by a fixture (`scripts/check_scorer_rank.py`): it reads
    `candidates_avro/rule_version=v1/dt=` and keeps the highest `(state rank, catalog_version)` row, the first read on a tie.
- **Phase 3a results:**
  - Core in `src/seismic/uc2.py`; 130 unit tests (association edges, matching against `scorer.official_matches` on 100
    random scenarios, lifecycle, course catalog fixtures through the course producer, 200 random interleavings of the two
    inputs with state reloads).
  - Offline on the Dev day (triggers of `p2-uc1-live-dev-a`, catalog 07-06 to 07-14): 986 candidates, 709 confirmed, 277
    discarded, 637 matched; the latest rows equal the scorer's matching over the final catalog.
  - 237 matches (207 candidates) were later replaced by another event, none removed without a replacement. The scorer keeps
    the highest-ranked row of a candidate, so 4 candidates show it another event than the latest one.
  - Time to match: first match median 303 s, p95 565 s; the scorer's figure, which uses the version of the last revision,
    median 57,953 s.
- **Phase 3b results** (UC1 publishes triggers and partition clocks; scratch output under `/spike/phase3`):
  - Dev hour and Dev day, live and bounded: the UC1 rows with publishing, without it and of the Phase 2 runs are identical
    row by row (hour 476 trigger and 295 health rows, day 11,454 and 7,195).
  - Day topic: 11,454 triggers (exactly the table rows, none repeated) and 360 progress records of the 12 partitions; no
    trigger at or below the frontier; the UC2 core fed from it counts 0 late triggers and 986 candidates, as in 3a.
  - Peak memory: engine 1,731 MiB, whole stack 3.23 GiB with the Hive services stopped, no OOM.
- **Phase 3c results** (UC2 Spark job; catalog replayed by the course producer into `p3.catalog.feed`, equal to its dry
  run; output under `/spike/phase3`):
  - Fixtures through Kafka and Spark (three course catalog fixtures and a lifecycle case, 6-7 micro-batches each): the rows
    equal the core's and the expected rows.
  - Dev hour 03:00-04:00: live (replay at 20x, UC1 and UC2 side by side) and bounded give 182 rows each for 41 candidates,
    equal to the offline core and to each other; 0 late triggers.
  - History side table through Hive with fetch-only queries: 364 rows, equal to the files.
  - Memory peaks: UC1 1,465 MiB, UC2 1,276 MiB (driver 768 MiB), whole stack 4.10 GiB with Hive stopped; no OOM. Largest
    state 1.8 MB (catalog read ahead of the triggers), 16 KB at the end.
  - The first hour run stopped when the host went into standby (on battery) and was repeated under a new tag.
- **Phase 3d results** (interruption tests, scratch output under `/spike/phase3`; no change under `src/`):
  - UC2 in live mode over the topics of the Dev hour, interrupted and resumed with the same run id: graceful stop,
    `docker kill` at the start of a batch (before any file), mid-batch, between the renames of a batch, the same in the
    last batch, and an injected failure. Each run holds exactly the 182 candidate and 182 history rows of an uninterrupted
    run: none missing, extra or repeated.
  - UC1 killed after it published a batch and before it committed it (NameNode paused for seconds): the trigger topic held
    30 repeated messages, UC1's tables equal the uninterrupted run (476 triggers, 295 health rows) and UC2 over that topic
    gives the same rows.
  - Guarantee: exactly-once rows in the tables; the derived trigger topic is at-least-once.
- **Design choices (3c):**
  - The side tables live under `<root>/side/` (`side/candidate_transitions_avro`, `side/late_triggers`), not `aux/`:
    Windows reserves the name `aux`, so the HDFS export to the host failed.
- **Design choices (3a):**
  - A first trigger whose window passes below three stations is dropped alone and the later ones stay eligible; groups below
    three stations are not written.
  - Matching is recomputed on the connected component of eligible pairs, which contains the +-60 s of the course rule.
  - The course catalog fixtures state UC3 cell counts; Phase 3 uses them as input with its own expected rows, the counts
    belong to Phase 5.
- **Goal:** associate triggers into candidate earthquakes and confirm them against a catalog that arrives late and changes
  (§4 UC2).
- **Prerequisites:** Phase 2; the catalog feed topic from Phase 1.
- **Deliverables:**
  - Association: triggers from different stations within 15 s and within 150 km of the first station form a candidate;
    `PRELIMINARY` at the 3rd station, `CONFIRMED` at the 4th, `DISCARDED` if 4 stations are never reached; deterministic
    `candidate_id` (hash of first trigger time and first station).
  - Catalog consumption that uses only versions with `available_at` not later than the processing time (§3.2).
  - Matching with the reference rule (0-30 s after origin, 150 km, score = time term + distance term, greedy one-to-one,
    stated tie-breaks); re-matching within 60 s of a revised event and retraction of replaced matches.
  - Lifecycle: `PRELIMINARY` -> `CONFIRMED` -> `PENDING_VALIDATION` -> `MATCHED` or `UNMATCHED` (no catalog event within 24 h);
    `MATCHED` -> `REVISED`; `UNMATCHED` -> `MATCHED` on a late entry.
  - Writer for `candidates_avro`.
- **Exit criteria:**
  - Catalog revision fixtures give the expected result.
  - Scorer UC2 output: matched rate, false candidates per day, share of `DISCARDED`, time-to-match.
  - One `REVISED` example and one late `UNMATCHED` -> `MATCHED` example are shown in Hive.
  - One busy aftershock hour is one-to-one and identical after a replay.
- **Deviations:** none.

### Phase 4: Batch and serving layer in Hive

- **Status:** Done 2026-12-11 (4a-4d, 4f, 4g); the two tables of Phases 5 and 6 are still empty.
- **Steps:**
  - 4a: README status; `reconcile_sink` made safe.
  - 4b: reconciliation tool for live against bounded (triggers, health, final candidate states, matches; slot features and
    forecasts are added by Phases 5 and 6), and proof that reconciliation and scoring select by `run_id`, so that runs
    under `/seismic` never mix.
  - 4c: Hive serving layer: HiveServer2 limit, tables over the bounded Parquet copies, views, one registration script,
    every Hive query in a throwaway client container and in a UTC session.
  - 4d: writer changes: `*_ts` columns, one `experiment_runs` row per run, a live trigger interval option; the Dev hour
    through them under `/spike/phase4`.
  - 4f: v2 and schema evolution, kept minimal: v1 against v2 counts, a view switch and roll-back, a scratch table with old
    and new schema files, all under `/spike`. The v2 rule's ON threshold is 3.5 (v1: 4.0); `conf/rules.v1.json` stays
    byte-identical. Anything more belongs to Phase 7.
  - 4g: Dev-day acceptance run into `/seismic` (run ids `p4-*`), after 4c, 4d and 4f are committed. Prepared first (4g prep):
    every HDFS command of the harnesses moved out of the NameNode's container into `scripts/hdfs-client.ps1` (also the export),
    `scripts/p4-day.ps1` and `scripts/check_p4g.py` written; checked on `/seismic` without writing (listing and export equal to
    those of Phase 3e and 4c, NameNode at most 370 MiB).
  - There is no 4e: compaction moved to Phase 9 as an optional item.
- **Decisions:**
  - HiveServer2 memory limit 1,280 -> 1,536 MiB (4c), with the queries run from a separate client container.
  - `_ms` columns stay BIGINT, which the scorer needs; new bounded Parquet also gets `*_ts` TIMESTAMP columns, and Hive
    views derive them for older files.
  - `reconcile_sink` only lists uncommitted files unless `--reconcile-delete` is given.
  - New runs write one finished `experiment_runs` row each; a view consolidates the older rows.
  - No compaction in this phase: the largest folder holds 60 files, which meets the small-file exit criterion.
  - Phase 4 counts as done while `predictions_avro` and `region_profiles_pq` are still empty (Phases 5 and 6 fill them).
- **4a results:** the cleanup is in `src/seismic/sink_cleanup.py`; by default it only lists, it refuses to delete below
  `/seismic`, and it refuses altogether when the commit log is missing, not fully readable or names files that are not
  there. Unit tests run it against a stand-in file system; it has not run on the cluster since the change.
- **4g results** (the Dev day 2019-07-06 into `/seismic`, run ids `p4-live-dev-a` and `p4-bounded-dev-a`, code commit `d7c0957` with a
  clean tree; evidence `out/logs/p4g_a_*`, verdict `out/logs/p4g_a_verdict.json`, 24 of 24 checks; scores and reconcile report in
  `docs/results/p4-live-dev-a.json`, `p4-bounded-dev-a.json`, `reconcile-p4-dev-a.json`):
  - Rows per run: 11,454 triggers, 7,195 health rows, 4,324 candidate rows (history the same), 986 candidates, 709 confirmed, 637
    matched; no repeated row, no late trigger, UC1 rows equal the Phase 2 reference run. Live UC1 took 5 min 19 s, bounded UC1 2 min
    37 s, bounded UC2 27 s.
  - The course scorer gives the same output for both runs as for the Phase 3e runs (matched rate 0.8984, 72 false candidates a day,
    237 retractions); the reconcile report of live against bounded has 0 differences (triggers, health, candidates, matches).
  - One `experiment_runs` row per run (finalized, commit `d7c0957`, no "-dirty") and two segment rows each. The `*_ts` columns of the
    bounded files equal `_ms` in every row, read by Hive in a UTC session as well; a Los Angeles session fails the same check for
    every row. Hive counts equal the files; `SHOW PARTITIONS` equals the HDFS leaf folders of all 9 partitioned tables.
  - `/seismic`: the 312 old files kept their size, time and checksum; 192 new files (123 live, 69 bounded), all of the two run ids;
    no topic `seis.*`. Files per folder: at most 90 in a leaf folder (live and bounded triggers and health, all runs together), at
    most 30 of one run (live batches every 10 s).
  - Memory: project peak 4.49 GiB (UC1 1,646, UC2 1,418, Kafka 759, NameNode 393, DataNode 381 MiB at the peak; UC1 1,757 MiB at
    most); HiveServer2 1,318 MiB (cgroup peak 1,459 of 1,536 MiB), metastore 563 MiB; NameNode 404 MiB at most, sampled five times a
    second from inside (the `hdfs` commands ran in client containers); no OOM kill, no other container on the daemon.
- **4f results** (evidence `out/logs/p4f_a_*`, `p4f_a_hive_*`; run `p4f-v2-live-a`, output `/spike/phase4/hour-f-a`):
  - `conf/rules.v2.json` is `rules.v1.json` with `rule_version` "v2" and `uc1.on_threshold` 3.5 (v1: 4.0); nothing else
    differs. `rules.v1.json` has the same SHA-256 before and after (83a631c1...86eb3).
  - UC1 with the v2 rules read the Dev hour 03:00-04:00 from the earliest offset of `p3.p4d.a.waveform.chunks` (61,200
    messages), live, new run id and checkpoint, no trigger topic, 36 s. v1 against v2 (v1 = live run `p4d-live-a`):
    triggers 476 (239 ON, 237 OFF) against 526 (264 ON, 262 OFF); station health 295 against 295 (independent of the
    threshold); 5 stations in both; lowest ON ratio 4.003 against 3.500. 173 of the 476 v1 triggers have no v2 trigger at the
    same station, kind and time and 223 v2 triggers have no v1 counterpart: a lower threshold moves the ON and OFF instants,
    so the counts do not say which rule is better (Phase 7).
  - `spike.triggers_current` (view): v1 476 rows, switched to v2 526 rows, switched back 476 rows (ON/OFF counts as above at
    each step). `ALTER VIEW ... AS` does it in one statement.
  - Schema evolution (`spike.predictions_evo`, synthetic rows from `scripts/p4_evo.py`, no real predictions): 3 partitions;
    old files have the contract schema (20 + 5 rows), new files the same record plus `calibration` `["string","null"]`,
    default "uncalibrated" (10 + 5 rows, one of them null), one folder holding an old and a new file. With plain DDL
    (`ALTER TABLE ... ADD COLUMNS (calibration STRING)`) all 40 rows come back and the 25 old rows have `calibration` NULL:
    columns alone give no default. After `ALTER TABLE ... SET TBLPROPERTIES ('avro.schema.literal'=<new schema>)` all 40 rows
    come back and the 25 old rows read "uncalibrated" while the new null stays null. So a new field needs a default in the
    schema literal, and the contract tables would need that literal too.
  - Unchanged: the 456 files of `/spike/phase4` (size, time and checksum); `/seismic` 312 files and checksums; no topic `seis.*`.
  - NameNode (investigated before any Spark job): idle after a restart 423 MiB (docker stats), JVM heap 85 of 512 MiB used,
    16,479 files, 14,212 blocks; earlier runs idle 372-490 MiB with bursts to 570-642 MiB. The 708 MiB of 4d was not heap: a
    listing of `/seismic` run inside the container (`docker exec seismic-namenode-1 hdfs dfs ...`, `list-hdfs.sh`) started
    client JVMs in the NameNode's cgroup, which went from 425 to 680 MiB (docker stats formula; the raw usage reached the
    768 MiB limit and page cache was reclaimed, 470 `max` events, no OOM kill) while the NameNode's own heap stayed at 87 MiB
    with one more young collection; the peak lined up with the listings at the end of 4d. The same listing from a throwaway
    client container (`scripts/hdfs-client.ps1`, 384 MiB, `-Xmx128m`) keeps the NameNode at 468-475 MiB. In the 4f runs the
    NameNode stayed at 477-491 MiB except for one second at 634 MiB, which was a single `hdfs dfs -test` inside it (now also
    run in the client container). Limit unchanged; before 4g every HDFS command goes through the client container.
  - Memory: Spark stage 2.61 GiB (UC1 1,297 MiB); Hive stage 3.33 GiB, HiveServer2 1,219 MiB, metastore 553 MiB; no OOM
    kill (`memory.events`), no foreign containers. Under-replicated blocks: 3 old ones, not from 4f (the client's put of the
    synthetic files used replication 3 and was set to 1; the script now passes `dfs.replication=1`).
  - The harness scripts were changed after their run to move the three `hdfs dfs -test` calls out of the NameNode and to set
    the replication; they were parsed and the helper was run alone, but not repeated end to end.
- **4d results** (Dev hour 2019-07-06 03:00-04:00 under `/spike/phase4/hour-a`, runs `p4d-live-a` and `p4d-bounded-a`, scratch
  topics `p3.p4d.*`, code `e793eb0-dirty`; evidence `out/logs/p4d_a_*`, verdict `p4d_a_verdict.json`):
  - Both modes hold 476 triggers, 295 health rows and 182 candidate rows of 41 candidates, equal to the offline core;
    `reconcile.py` live against bounded: no difference (28 matches).
  - Bounded Parquet files hold `*_ts` (timestamp in microseconds, UTC) beside every point in time, equal to `_ms` in every row
    (`src/seismic/timecols.py`; a duration, `mean_delay_ms`, has none); the `_ms` stay int64; the live Avro files have exactly
    the contract's schema. Through Hive in a UTC session `unix_timestamp(*_ts)` equals `_ms DIV 1000` and the milliseconds
    match in every row; a session set to another zone fails that check for every row.
  - Provenance: each job wrote a row to `side/experiment_run_segments`; `finalize_run` merged them into one
    `experiment_runs` row per run (`part-<run_id>.parquet`). A second call kept the file (folder listing and checksums
    identical). Conflicting segment values make the merge fail (unit tests). Hive: 2 rows, 4 segment rows.
  - `--live-trigger-seconds 15` put the batches of live UC1 on a 15 s grid (live UC2 stayed on 10 s); a batch that overruns the
    interval is followed at once by the next ones, so only the first gaps are shorter.
  - Phase 1 sink folders, list-only (`jobs/sink_report.py`): 7 folders, 0 orphans, 0 refusals, nothing changed (listing and
    checksums of `/spike/phase1` identical). `/seismic` (312 files) unchanged, no topic `seis.*`.
  - serving.sql now declares the `*_ts` columns of the three Parquet tables (NULL in older files) and the views fill them in;
    all 29 serving checks of 4c pass again on `/seismic` (HiveServer2 1,330 MiB).
  - Memory: Spark stage 4.02 GiB for the containers of this project (4.12 GiB with another session's); UC1 1,428 MiB, UC2
    1,315 MiB, bounded job 1,363 MiB, NameNode 708 of 768 MiB (the listings that ran inside its container, see 4f); Hive stage HiveServer2 1,251 MiB, 3.44 GiB (3.95 GiB with
    others); no OOM kill.
- **4c results** (the export of `/seismic` after Phase 3e; evidence `out/logs/p4c2_*`, verdict `p4c2_verdict.json`):
  - `sql/serving.sql` and `scripts/hive-register.ps1`: tables `triggers_pq`, `candidates_pq` and `station_health_pq` over the
    existing bounded folders (`_ms` stay BIGINT; the Phase 2 and 3 files were not touched), views `*_pq_v` with UTC
    `TIMESTAMP` columns, and `experiment_runs_by_run`. The views are dropped and created again on every apply.
    `contract.hql` was not repeated. Hive counts per bounded run: 11,454 triggers, 7,195 health rows, 4,324 candidate rows;
    `experiment_runs` 6 rows, the view 4; `predictions_avro` and `region_profiles_pq` 0. `SHOW PARTITIONS` equals the HDFS
    leaf folders of all 9 partitioned tables with Hive's default validation (a scratch table with an empty run folder
    still fails, as it should); `/seismic` kept its 312 files and checksums.
  - Times: `unix_timestamp()` of every `*_ts` equals `_ms DIV 1000`, and the `*_ts` equal the files to the millisecond, in
    all rows. Every session is UTC (`hive.local.time.zone` in the connection of `scripts/hive.ps1`); a session set to
    another zone fails the same check for every row. Hive 4.0.1 reads Spark's INT64 microsecond timestamps
    (`experiment_runs`) exactly; for 4d: write `*_ts` as ordinary Spark timestamps and keep sessions in UTC.
  - Memory: a first run with beeline inside the HiveServer2 container peaked at 1,525 MiB (the server JVM alone holds about
    1.3 GiB, the client 230 MiB more) and was reverted. With the client in its own container (512 MiB, `-Xmx256m`,
    removed after each query; no container or volume is left, 4 volumes) the peak is 1,423 MiB of 1,536 (margin 27 MiB;
    `memory.current` reached the limit 50 times by reclaiming file cache, no OOM kill); metastore 622 MiB; the
    containers of this project 3.02 GiB at most. The server: heap 862 MiB committed (450 used), non-heap 240 MiB,
    about 230 MiB native, 73 threads.
- **4b results** (`src/replay/reconcile.py` on the export of `/seismic` after Phase 3e; report in
  `docs/results/reconcile-p3-dev-a.json`):
  - `p3-live-dev-a` against `p3-bounded-dev-a`: 11,454 triggers, 7,195 health rows, 986 candidates and 637 matches, no
    difference.
  - A candidate's final state is its latest step in the history side table (event time, then state rank), with the first
    trigger time and stations of `candidates_avro`. The earlier rows of `candidates_avro` are not compared.
  - Run id selection, on host copies of that export (`scripts/check_reconcile.py`; the p4 runs do not exist yet): the p3
    rows were added a second time under other run ids, once unchanged and once altered so that reading them would show
    (every candidate `DISCARDED`, triggers and health shifted). Reconciliation found no difference with the same counts,
    and the unchanged course scorer wrote exactly `docs/results/p3-*-dev-a.json` for both runs.
  - One injected difference of each class (`only_live`, `only_bounded`, `value_differs`, `duplicate`) was reported exactly
    once.
- **Goal:** make every result queryable, rebuildable and comparable between live and bounded runs (§5, §7).
- **Prerequisites:** Phase 1 (bounded skeleton); tables land incrementally as Phases 2, 3, 5 and 6 produce data.
- **Deliverables:**
  - External tables under `/seismic/` as in the course DDL: live Avro tables and bounded Parquet tables; times as BIGINT epoch
    milliseconds in Avro and TIMESTAMP in Parquet; `run_id` on every row; partitions `dt` plus `rule_version` (UC1-UC3) or
    `model_name` plus `model_version` (predictions); registration with `MSCK REPAIR TABLE`.
  - File layout the scorer reads: files ending `.avro` or `.parquet` under `<table>/k=v/` folders.
  - The bounded run writing Parquet for the same logical outputs as the live run.
  - Reconciliation tooling (§5 experiment 1): compare final logical state by deterministic keys (triggers, final candidate
    states, matches, slot features, forecasts), ignoring wall-clock fields and file order, and classify every difference.
  - Reprocessing mechanism for v2 (§5 experiment 3): run beside v1 from the earliest offset as a new consumer group or
    application id (`rule_version=v2`, `model_version=v2`), compare in Hive, document switch and roll-back; Avro schema
    resolution keeps old files readable through the same table when a defaulted field is added.
  - Rolling of sink files by size or time (§9).
- **Exit criteria:**
  - All six contract tables are queryable in Hive for a Dev-tier run.
  - The reconciliation script runs on Dev-tier live and bounded outputs and produces a classified difference report.
  - A table holding both old-schema and new-schema Avro files returns all rows, with the default for the new field.
  - Small-file check: no partition holds thousands of tiny files after a one-day run.
- **Open items from Phase 1:**
  - Scorer glob versus `run_id=` layout: the scorer expects `<table>/k=v/...` with the table folder named exactly like the
    table; the skeleton writes `<table>/run_id=<id>/rule_version=.../dt=.../`. Check what the scorer does with `run_id` as a
    partition column (it would shadow or duplicate the `run_id` data column) and settle the layout.
  - File-sink commit log on shared contract table roots: one sink directory per live query (or an idempotent writer with
    deterministic file names per batch) and the resume cleanup (`reconcile_sink`) must carry over to the contract roots.
  - Closed in 4a: `reconcile_sink` has unit tests (committed file never deleted, orphan deleted only on request,
    unreadable log refused) and lists only by default.
  - Closed in 4d: `experiment_runs` has one row per new run (`finalize_run`), the jobs' rows go to
    `side/experiment_run_segments`.
  - Closed for the UC1 tables by the Phase 2 writer (the other use cases should reuse it): the layout is the DDL
    partitions with `run_id` as a data column, there is no file-sink commit log in a table directory, and
    `reconcile_sink` is not used on contract tables.
- **Open items from Phase 2:**
  - HiveServer2 peaked at 1,275 of its 1,280 MiB in the 2d run: review its memory limit before heavier queries.
  - Small files: a live run at real speed writes up to one file per table every 10 s (only for batches with rows; health
    about one a minute). Decided: no compaction in Phase 4 (optional item in Phase 9); `--live-trigger-seconds` (4d) sets
    how often a live run rolls its files.
  - Closed in 4c and 4d: the bounded Parquet copies have Hive tables, and their times are BIGINT `_ms` (the scorer reads
    them) with `*_ts` TIMESTAMP columns beside them.
- **Open items from Phase 3:**
  - HiveServer2 reached 1,275 of its 1,280 MiB again with `GROUP BY` counts over a few thousand rows.
  - Closed in 4c: `candidates_pq` over the bounded copy; the side tables stay Avro in both modes.
  - Closed in 4d: a run id of a UC1 + UC2 pipeline has one `experiment_runs` row (its jobs' rows are the segments).
- **Deviations:** the course asks for Parquet from the bounded run; which Avro-named contract tables also get a Parquet twin is
  a design choice (extra tables are allowed, §0) and is decided here. Also decided here: how several runs write into the same
  contract table location without sharing a Spark file-sink commit log (see the Phase 1 deviations).

### Phase 5: UC3 7-day forecasts

- **Status:** Done (5a-5e). Plan approved 2026-12-11 (conditional go); `p5-backtest-d1` is in `/seismic` and scored; open items below.
- **Steps:**
  - 5a: the UC3 core (`src/seismic/uc3.py`), the shared model format (`src/seismic/mlplatform.py`), the history producer
    (`src/replay/catalog_history.py`), offline checks on the real feed. No cluster.
  - 5b: the Spark job over a scratch catalog topic `p5.*`, live and bounded under `/spike/phase5`; first a short window to time the
    full backtest and the training-set run (stop and ask if either would take over 2 h).
  - 5c: training (bounded): training rows 2001-2017 and validation 2018 from the same core, MLlib fit, model JSON, registry.
  - 5d: acceptance run as it was done: one live run `p5-backtest-d1` (2018-2019, model `forecast_m3_7d.v1`) into `/seismic`, a bounded
    run of the same query `p5d-bounded-d1` into the scratch folder `/spike/phase5d` for the reconcile (planned: `p5-live-a`, `p5-bounded-a`
    and `p5-backtest-a` in `/seismic`; one run id keeps `/seismic` small, and the live backtest covers the 14 days too), scorer
    `--uc 3 --run-id`, reconcile of slot features and forecasts, Hive checks. 5e: figures and docs.
- **Decisions (plan, 2026-12-11):**
  - The scorer counts only rows with `is_warmup = false` in 2018 and 2019 (`scorer.py` 207-238), so the 14 live days alone give no
    2018 figure: a bounded backtest run over 2018-2019 is written beside the live run. The base rate is the `baseline` column of the
    same row. `region_profiles_pq` is bounded Parquet only; live features travel in `predictions.features`.
  - Long-term rates are expanding averages of the versions known at the slot (no fixed training constant, nothing to leak); the
    training rows start on 2001-01-01 so that they have a year of history; the training set stays in `/spike` (rebuildable).
  - Scratch topics for this phase are named `p5.*`. The catalog topic holds the whole feed: our history producer for 2000-01-01 to
    2019-06-04 (no heartbeats: about 10.2 million of them are of no use to UC3) and the reference producer from 2019-06-04.
  - Justified exception to "no separate batch pipeline for stateful logic": training is a bounded Spark MLlib job (course 4.5), but
    its features come from the same function as the streaming job, `uc3.Uc3`, fed with the same topic; there is no second
    implementation of a feature. Only the model fit and the join of training rows with labels are batch code.
- **5b results** (tag `b`; run ids `p5b-probe-b`, `p5b-live-b`, `p5b-bounded-b`, `p5b-fx-{base,m29,moves,dup}-b`; topics
  `p5.rt-b.catalog`, `p5.catalog-b.feed`, `p5.fix-b.*`; output under `/spike/phase5`; evidence `docs/results/p5b-*-b.json`,
  `reconcile-p5b-b.json`, `p5b-uc3-core-check-both-parameter-sets.json` (offline, no run id), `out/logs/p5b_b_*`; 22 of 22 checks):
  - Course text behind the features (course PDF p. 9, UC3 feature table; nothing in the course package defines them): `n_1d`, `n_7d`,
    `n_30d` are "Events of M >= 1.5"; `max_mag_7d` is only "largest magnitude in 7 days", with no threshold; the long-term averages
    and the base rate are "the cell's long-term weekly average" and "long-term daily rate of M >= 3", without any smoothing. So the 5a
    choices "max_mag_7d over M >= 1.5" and "pseudo count 0.5" had no basis. Now `conf/uc3.v1.json`: `count_min_magnitude` 1.5,
    `max_mag_min_magnitude` 0.0 (every event), `pseudo_count` 0.0, with a defined 0.0 for a ratio whose average is 0. On real slots the
    course-literal reading changes `max_mag_7d` in 8.4 % of the cell-slots and leaves 26 % of them with a zero base rate (cells that never
    had an M >= 3 yet): the base rate is then 0, a weaker baseline than a smoothed one. The 5a values still run (config overrides) and the
    5a oracle checks pass with them: `scripts/check_uc3_core.py` runs both value sets on the real feed (features of 201 slots x 140
    cells, relative difference 0.0; 408,800 labels, 0 mismatches).
  - Job `src/jobs/uc3_forecast.py` (core in one-key `transformWithStateInPandas`, time from the messages): live (processing time, Avro)
    and bounded (AvailableNow, Parquet) over the window live14 (2019-06-04 to 07-18; warm-up before 07-04). Tables: `predictions_avro`
    (`model_name=forecast_m3_7d/model_version=<v>/dt=`; live Avro with exactly the contract schema; bounded Parquet with the TIMESTAMP twins
    `event_ts`, `emitted_wall_ts`), `region_profiles_pq` (bounded only), `side/uc3_labels`, `side/uc3_evaluation`. The model of these runs is
    a hand-set plumbing probe (`conf/models/forecast_m3_7d.p5b-probe.json`), not trained.
  - Topic `p5.catalog-b.feed`: history producer (2000-01-01 to 2019-06-04, no heartbeats) then the unchanged reference producer; 1,121,910
    messages, equal to the dry runs of both producers (fingerprint check).
  - Live 119 s, bounded 60 s (whole feed, 24,640 cell-slots written). Reconcile (extended with `--uc3`: slot features and forecasts) live
    against bounded: 0 differences. Live: 7,840 non-warm-up rows (56 slots x 140 cells) and 16,800 warm-up rows; one row per (cell, slot,
    model version, run). Features, tags, labels equal the core's output for the same slots exactly; predictions and base rates to 1e-12
    (200 of 24,640 rows differ in the last bit, 2.2e-16: the core in the check runs on Windows, the job in Linux, whose `exp` can differ by
    one bit; live and bounded, both in the container, are bit-identical). Bounded `region_profiles_pq` equals the profiles of the core.
  - Revision fixtures through Kafka and Spark (four feeds, four bounded runs, deltas against the feed without the fixture events): M2.9 ->
    M3.1 (`n_m3_30d` +0 at 12:00, +1 at 18:00, `n_1d` +1), the event moving between 35.0_-118.0 and 35.5_-118.0 (+1 in one cell, 0 in the
    other, one earthquake counted once), the repeated publication (`n_1d` +1): as the course fixtures state, all other cells unchanged.
  - Hive on the course CSV (external table in `/spike`, client container, UTC session): `n_30d` at 2019-07-04T00:00Z is 3 in cell 35.5_-118.0,
    0 in 33.5_-118.5, 19 in 34.0_-117.5 (and `n_7d` 1/0/3, `n_1d` 0/0/1, `n_m3_30d` 0), equal to the core. The live predictions through a
    scratch Hive table: 7,840 + 16,800 rows, 24,640 distinct (cell, slot).
  - Run time (extrapolation, `scripts/p5b_extrapolate.py`): probe `p5b-probe-b` (the year 2000, 41,632 messages, 1,460 slots) 293 s. The time
    is spent on the JVM side (offline, the core and the frame conversion take 6 s per 735 k records), roughly per day written (four tables of
    day partitions, about 0.45 to 1.2 s per day). Backtest 2018-2019 (730 days, the feed read once): 6 to 15 min. Training-set run 2001-2018
    (6,574 days, profile and label only): 26 to 54 min at the rates of the bounded live14 run, 46 min at the probe's pooled rate for two tables;
    the pessimistic bound (the probe's slowest batch, four tables) is 2.2 h, above two hours.
    None of the runs took over two hours in 5b; for 5c the training rows go into month partitions, which removes most of the files.
  - Memory: Spark stage 2.97 GiB (UC3 live 1,519 MiB, bounded 1,431 MiB of 2 GiB; the fixture runs 750-830 MiB), Hive stage 3.51 GiB,
    HiveServer2 1,238 MiB (cgroup peak 1,375 of 1,536 MiB), NameNode 503 MiB at most (five samples a second), no OOM kill, no other container
    on the daemon. UC1 + UC2 + UC3 at once would be about 6.0 GiB: UC3 runs in its own window in Phase 8.
  - `/seismic` unchanged (504 files, checksums); no topic `seis.*`.
- **5d results** (tag `d1`; run ids `p5d-slice-d1` (scratch), `p5-backtest-d1` (`/seismic`), `p5d-bounded-d1` (scratch `/spike/phase5d`); topics `p5.rt-d1.catalog`,
  `p5.catalog-d1.feed` (797,911 messages); code commit `d1e5b51` with a clean tree (the harness ran from the git-ignored `out/p5d`, identical to
  `scripts/p5d*.py|ps1` and `scripts/check_p5d.py`); evidence `docs/results/p5d-*-d1.json`, `p5d-*-p5-backtest-d1.json`, `reconcile-p5d-d1.json`, `out/logs/p5d_d1_*`; 16 of 16 host checks):
  - Input: on 2019-06-04..2020-01-15 the history producer's JSON equals the unchanged reference producer's (124,124 messages, 0 differences, 323,999 heartbeats dropped).
  - Timing first: a 181-day slice 135 s; extrapolated full run 688 s pooled, 6,107 s at the crude upper bound (limit 7,200 s). Measured: live run 634.5 s, `finalize_run` 13.2 s, bounded run 517.0 s.
  - Rows: 408,800 = 140 cells x 2,920 slots, one row per (cell, slot), model `forecast_m3_7d`/`v1`, entity ids like `35.5_-118.0`, no warm-up row, probabilities in (0, 1).
  - Scorer (`--uc 3 --run-id p5-backtest-d1`): 2018 Brier 0.011126 (base rate 0.015627, skill 0.288), 2019 0.014767 (0.019998, skill 0.262), no pending label; equal to the offline numbers of 5c
    within 8.6e-15 (Brier) and 4.3e-13 (skill); log loss and AUC from the host equal 5c within 1.1e-16. Table and figures in the README.
  - Reconcile live (`/seismic`) against bounded (`/spike`): slot features 408,800 / 408,800 and forecasts 408,800 / 408,800, 0 differences.
  - Hive (throwaway client, UTC): `predictions_avro` for the run id 408,800 rows = Spark's SINK total = the export, 408,800 distinct (cell, slot), 140 cells, 730 day partitions; the Ridgecrest cell reads at 2018-01-01 and 2019-07-04.
    `experiment_runs` has one row (A-spark, live, `d1e5b51`, rule v1, feature f1, model `forecast_m3_7d:v1`).
  - Isolation: the row counts of all other run ids are identical before and after; `/seismic` went from 504 to 2,720 files (+2,216: live predictions, `side/uc3_labels`, `side/uc3_evaluation` (738 each), 1 segment, 1 `experiment_runs`), every earlier file unchanged, none removed; 8,025 files of the course package and four project files unchanged.
  - Memory (docker-stats usage, five samples a second): live 1,705 MiB, bounded 1,756 MiB, finalize 464 MiB (limit 2 GiB each); NameNode 518 MiB (768), DataNode 514 (640); stack peak 3.26 GiB (Spark) and 3.76 GiB (Hive); HiveServer2 1,379 MiB (gate 1,450), metastore 680 MiB (950); no OOM event.
  - Deviations: the first `MSCK REPAIR TABLE predictions_avro` (730 new partitions at once) failed with `RetryException` (4 retries exhausted); the repeat took 0.4 s and all 730 partitions were there, the Hive stage was rerun cleanly
    (logs of the first attempt kept in `out/logs/p5d_attempt1/`). HiveServer2's raw cgroup `memory.current` reached its 1,536 MiB limit (36 `max` events, no OOM; page cache included, 4g peaked at 1,459 MiB) while its usage figure stayed at 1,379 MiB.
    The main stage's events file lost lines to a tail monitor holding the file; timings come from the stage's summary file.
- **5e results** (`scripts/p5e_plots.py`, figures in `docs/figures/uc3/`, `tests/test_p5e_plots.py`): five PNG files (each under 100 KiB) from existing results only; the rows of `side/uc3_evaluation` in the export are recomputed
  into the metrics of the JSON first (difference 2.2e-16, the script stops above 1e-9), and every number in a title, legend or annotation is formatted from a JSON value (a test compares the recorded values with the files and the texts with the records).
  The Ridgecrest cell (figure 4): the model forecast is 0.017 at 2019-07-04 12:00 (the base rate 0.046), so the model saw nothing of the M6.4 before it (its largest forecast from 2019-01-01 to then is 0.055); at 18:00, the first slot after it, 0.574 (base rate 0.071), 0.835 at the next slot and
  0.93 by 2019-07-06 00:00, before the M7.1 (the base rate has reached only 0.144 there and 0.371 at 06:00); the forecast was already high when the M7.1 came. On the map (figure 5) four of the 140 cells forecast above 0.1 at that slot. The event times themselves are not in the inputs of the figures, so
  figure 4 marks the slots whose next 7 days contain an M >= 3 (the label) instead of drawing the M6.4 and M7.1 as lines.
- **5c results** (tag `c1`; run ids `p5c-time-c1`, `p5c-feat-lit-c1`, `p5c-feat-5a-c1`, `p5c-fit-lit-c1`, `p5c-fit-5a-c1`, `p5c-live-c1`; topics
  `p5.rt-c1.catalog`, `p5.catalog-c1.feed` (797,911 messages, equal to the dry run of the history producer); output under `/spike/phase5c`;
  evidence `docs/results/p5c-*-c1*.json`, `out/logs/p5c_c1_*`):
  - Jobs: `uc3_training_set.py` (the core in the same one-key `transformWithStateInPandas` query as the forecast job, window `trainset`
    2001-01-01..2020-01-01, 20,000 messages per micro-batch, tables `uc3_train_features` and `uc3_train_labels` in month partitions) and
    `uc3_train.py` (MLlib, batch). The choice of the regularization, the metrics and the model file are host code over the exported rows, scoring
    with `mlplatform.score` itself. Features of the model: log1p for the counts, `hours_since_m3` and `rate_ratio_7d`, identity for `max_mag_7d` and
    `fault_km`, then scaling by the training mean and standard deviation (fixed before any fit); MLlib runs with standardization off, so its
    coefficients are the model's. The feature code is the one of the live job (`uc3.Uc3`): nothing is implemented twice.
  - Timing first (`p5c-time-c1`, the half year 2001-H1, 36 s): extrapolated 7 min per full run (pooled), 13.4 min at an upper bound that charges every
    message and day at the slowest rate seen; two runs 14 to 27 min, far below the 2 h limit. Measured: 261 s (course-literal) and 219 s (5a values).
  - Rows: 3,885,840 (cell, slot) pairs per set, 2001-01-01..2019-12-31 18:00 (train 3,477,040 with 54,405 positives; validation 2018 204,400 with
    2,365; test 2019 204,400 with 4,165). No label is missing and none was revised (0 rows with `label_version` > 1 in this feed).
  - Checks (both sets, `p5c_evaluate.py`): 50 random slots x 140 cells equal the stateless oracle (relative difference <= 1e-12), labels 0 mismatches
    against `scorer.labels` over all 3,885,840 pairs, row counts equal what the fit job saw, and Spark's probabilities for ~400 validation rows equal
    `mlplatform.score` of the model file to 1e-9. The 5b live job (unchanged) loaded `forecast_m3_7d.v1` and forecast the 56 non-warm-up slots x 140
    cells; every prediction equals `mlplatform.score` of the model on the row's own features and equals the core's output (<= 1e-12).
  - Regularization (2018 only, log loss): the five L2 strengths differ by 3e-5 in log loss, the largest (0.001) is the lowest and sits on the edge of
    the grid; the grid was fixed beforehand and not extended. Models: `forecast_m3_7d.v1` (course-literal, hash `acafe1dc35038129`) and
    `forecast_m3_7d.v1-5a` (5a values, `c89860b5b6769de4`, needs `max_mag_min_magnitude` 1.5 and `pseudo_count` 0.5 in the config).
  - Metrics (`forecast_m3_7d.v1`, base rate = the `baseline` column as in the scorer): 2018 Brier 0.01113 against 0.01563 for the base rate (skill
    0.288), log loss 0.0541 against 0.0649, AUC 0.793 against 0.839; 2019 Brier 0.01477 against 0.02000 (skill 0.262), log loss 0.0646 against
    0.0763, AUC 0.880 against 0.902. 5a values: 2018 skill 0.289, 2019 0.263, AUC 0.789 and 0.879. The model beats the base rate in Brier and log
    loss but ranks cells worse than the base rate does (AUC): the course features carry the long-term cell rate only through `rate_ratio_7d`.
    2019 is close to calibrated up to 0.2, over-forecasts a little in 0.2-0.3 and under-forecasts above (observed 0.56 to 0.96 in the bins that forecast 0.35
    to 0.95; the Ridgecrest year); 2018 over-forecasts above 0.2 (observed 0.09 to 0.21 where 0.24 to 0.45 was forecast). The base rate is 0 in 36 of 140 cells (25.7 % of the cell-slots) in both years with the course-literal values (log loss of the base rate
    is clipped at 1e-15), and in none with the 5a values.
  - Run time and memory (`docs/results/p5c-runs-p5c-c1.json`): features 261 s / 219 s, fit 137 s / 130 s (prepare 54-68 s, five fits 8-13 s each), live
    99 s. Peak of the whole stack 3.57 GiB (gate 5.5), no OOM event, no foreign container, `/seismic` listing and topics `seis.*` unchanged after every
    stage. The Spark container reached its 2 GiB limit during both fits (about 40 s at 2.0 GiB, no kill): MLlib over 3.5 M cached rows has no headroom
    there (driver 1280 MiB).
- **5a results** (evidence `docs/results/p5a-uc3-core-check.json`, an offline check with no run id; 20 + 12 + 10 new tests):
  - Core: latest-version map (a higher version replaces the entry, also in another cell; an equal or lower version is ignored;
    events below M 1.5 are not stored), features at every slot tick for all 140 cells, expanding weekly and daily rates with a
    pseudo count of 0.5, base rate `1 - exp(-7 * daily M>=3 rate)`, labels decided at `t + 14 days` (never 0 before, again with
    `label_version + 1` if a late revision changes one), delayed-label join into `evaluation` records. Events fold into per-cell
    counters 30 days after their origin (the final version arrives within 7 days); the state at the end of the feed is 118 kB.
  - Interpretations of the course text in 5a: `max_mag_7d` over events of M >= 1.5 and a pseudo count of 0.5; both were changed to the
    course-literal values in 5b (below). The long-term averages count from the first message of the feed, so every run must start
    from 2000-01-01.
  - The course fixtures give the expected deltas (M2.9 -> M3.1 at 12:00 and 18:00, the event that moves between cells counts once,
    the repeated publication counts once). A 130-day random feed with revisions and moves equals a stateless oracle in every cell
    (a deliberately shortened fold window fails it), and the labels equal `scorer.labels` on its final catalog.
  - Real feed (798 k messages, 29 k slots, 3.9 M cell-slots in 32 s): features and base rate of all 140 cells at the first live slot
    and at 200 random slots between 2001 and 2019 equal a numpy recomputation from the raw rows with relative difference 0.0; the
    labels of all 408,800 (cell, slot) pairs of 2018 and 2019 equal `scorer.labels` (0 mismatches, 6,530 positives).
    n_30d at 2019-07-04T00:00Z: Ridgecrest cell 3, 33.5_-118.5 0, 34.0_-117.5 19.
  - The history producer sends the same messages as `catalog_producer.py` minus its heartbeats, byte for byte (keys, Kafka
    timestamps, order), on five real windows (history start, the 2010 aftershocks, the hand-over on 2019-06-04, the first live slots,
    the M7.1 hour) and on the three course fixtures; the reference producer is unchanged.
- **Goal:** every 6 hours, give each of the 140 region cells the probability of an M >= 3 earthquake in the next 7 days, and
  evaluate it (§4 UC3, §4.5).
- **Prerequisites:** catalog feed topic and static files (Phase 1); Hive tables and bounded runs (Phase 4). Does not depend on
  Phases 2 and 3.
- **Deliverables:**
  - Latest-version map per cell for all catalog events, with revisions replacing earlier entries (also across cells).
  - Features at each slot tick (00, 06, 12, 18 UTC) for every cell, quiet ones included, from versions with `available_at`
    not later than the slot: `n_1d`, `n_7d`, `n_30d`, `n_m3_30d`, `max_mag_7d`, `hours_since_m3`, `rate_ratio_7d`, `fault_km`.
  - Shared model format (JSON with `model_name`, `model_version`, `type`, `feature_version`, `features`, `coefficients`) and one
    scoring function; model registry, training sets and labels as shared tables with a `model_name` column.
  - Reference logistic regression `forecast_m3_7d`, trained as a bounded job (Spark MLlib) with a time split
    (train 2000-2017, validate 2018, test 2019, §2.3); base-rate forecast stored beside it; forecasts never rewritten.
  - Labels decided at `t + 14 days`, `PENDING_LABEL` before that (never 0); warm-up slots from 2019-06-04 tagged `is_warmup`
    and left out of live metrics.
  - Delayed-label join that evaluates a prediction when its label arrives and again when the label changes.
  - Writers for `region_profiles_pq` and `predictions_avro` (model `forecast_m3_7d`, entity = cell id such as `35.5_-118.0`).
- **Exit criteria:**
  - `n_30d` of three cells at the first live slot equals an independent Hive query.
  - Revision fixtures (M2.9 -> M3.1; an event moving between cells) keep the counts right.
  - Brier and Brier skill scores for 2018 and 2019 (mature labels only), a 10-bin calibration plot for 2019, and a plot of the
    Ridgecrest cell for 4-17 July 2019 with the M6.4 and M7.1 marked, plus a short paragraph on what the model saw before each.
    Met in 5d and 5e (figures 1 and 4; the paragraph is in the 5e results; the M6.4 and M7.1 appear as the slots whose next 7 days contain an M >= 3, not as lines).
- **Open items from Phase 5:**
  - AUC below the base rate: 0.793 against 0.839 (2018) and 0.880 against 0.902 (2019). The course features carry the cell's long-term rate only through `rate_ratio_7d`, so the model ranks cells worse than the base rate; Brier and log loss are better. No tuning was done; whether to add anything is a Phase 7 question (v2).
  - HiveServer2: its raw cgroup memory reached its 1,536 MiB limit during the 5d Hive stage (36 `max` events, no OOM) while the usage figure was 1,379 MiB (gate 1,450); registering many partitions at once (`MSCK REPAIR` of 730) may be related (not tested). Register partitions in smaller steps if it recurs.
  - `MSCK REPAIR TABLE predictions_avro` failed once with `RetryException` for 730 new partitions and succeeded on repeat (0.4 s); `hive-register.ps1` has no retry.
  - The Spark container reaches its 2 GiB limit during the MLlib fits (5c, about 40 s at 2.0 GiB, driver 1280 MiB); there is no headroom for a larger training set.
  - The base rate is 0 in 36 of the 140 cells (25.7 % of the cell-slots) with the course-literal definition; the base rate's log loss is clipped at 1e-15.
  - `region_profiles_pq` was written only by scratch runs (5b); the bounded UC3 run of 5d went to `/spike`, so `/seismic` holds live predictions and the side tables only. Decide in Phase 7/8 whether a bounded run is written there.
- **Deviations:** none.

### Phase 6: UC4 early magnitude

- **Status:** Plan approved 2026-12-14 (conditional go); 6a-6f done, Phase 6 done.
- **Steps:**
  - 6a: the UC4 core without a cluster (`src/seismic/uc4.py`, `conf/uc4.v1.json`), an additive and default-off hook in the UC1 core,
    tests, the offline Dev-day feature table. Done.
  - 6b: the Spark path on scratch topics `p6.*` and `/spike/phase6`: UC1 publishing the features, a job that runs the UC2 core and the UC4
    join in one query (the UC2 and UC3 job files stay as they are), the Dev hour live and bounded against the Phase 4 hour runs, the Dev day
    through the live path, interruption tests, Hive. Done. The course ordering fixtures through Spark were not run (the core covers them in 6a).
  - 6c: training rows from the 7,962 training windows through the same code, the fit with Spark MLlib, the 2018 validation. Done.
  - 6d: Dev-day acceptance run into `/seismic` under a new run id (UC1, UC2 and UC4 under one run id), the same chain bounded as a scratch run in `/spike`, scorer, reconcile, Hive; the UC4 member rule fixed first. Done; `p6-val2018-a` of the plan was not run (decision).
  - 6e: the two `--speed 1` latency windows (M7.1 and M6.4, needs the 2019-07-04 files of the five Dev stations), lead times, latency
    budget for L = 1 s and 5 s (analytic). Done: `p6-lat-m71-a` and `p6-lat-m64-b` (the first M6.4 attempt `p6-lat-m64-a` was aborted by host power loss and is not evidence).
  - 6f: figures and docs. Done: four figures from the committed result files, README results table, the open items carried to Phases 7 and 9.
- **Phase 6a results** (evidence `docs/results/p6a-uc4-core-check.json`, an offline check with no run id; 474 new tests, 793 in all):
  - Features: `uc4.FeatureTracker` collects the 300 samples of raw velocity from each `TRIGGER_ON` sample on and applies `dsp.pd_tauc`; a window with
    a missing chunk is `gap`, one whose data never comes is `incomplete`, a constant one `flat`: a number is only ever given for a whole,
    contiguous window. The course vector `pd_tauc.json` passes in one piece and in 2-3 chunks. 220 random chunk cuts, the 199+1 chunking
    and all ten course ordering cases (five fixtures, L = 1 s and 5 s) give exactly the values of `dsp.pd_tauc` on the unchunked samples.
    Gaps of 10 ms to 2.5 s anywhere inside the window give `gap` and no number; a gap that starts where the window ends leaves it valid.
    The course gapped fixture has its gap 38 s before the trigger, so its window is valid.
  - Switch: with the hook off the UC1 state text and the output records are byte-identical to the Phase 2 core (SHA-256 of both, at the
    middle and the end of the ten fixture cases, taken before the change: `tests/data/uc1_flag_off_golden.json`); with it on, every record
    except the new `features` records is equal, also over random cuts and state reloads. No existing test file was changed.
  - The real Dev day (`src/replay/uc4_offline_features.py`, five stations, 432,000 chunks, 81 s in the replay image): flag on and flag off
    differ in none of the calls; 11,454 trigger records (5,727 `TRIGGER_ON`), equal to the triggers of `p4-live-dev-a`; 5,727 feature
    records, one per trigger, all 5,727 `ok` (0 `gap`, 0 `incomplete`, 0 `flat`); Pd 1.6e-8 to 4.6e-3 m, tau_c 0.048 to 3.46 s. The 234 triggers
    of the hour 03:00-04:00 equal `dsp.pd_tauc` on the same window cut from an unchunked ObsPy trace exactly (difference 0.0).
  - Join (`uc4.Uc4`): exactly one row per PRELIMINARY candidate (a prediction, or `unscored` with a reason: `gap`, `incomplete`, `flat`,
    `no_features`, `member_trigger_missing`, `stations`); the same records from 200 random causal orders of a synthetic day (repeated
    messages, frontier messages, state reloads) and from four orders of the real day: 986 candidates, 986 rows, 12,689 messages.
  - Membership: station i of a candidate is the first `TRIGGER_ON` of that station in [first trigger, `state_event_ms`]. Checked against
    the group UC2 itself builds (a subclass in the check records the anchors UC2 holds; `uc2.py` is unchanged): 986 of 986 candidates give the
    same three (station, trigger time) pairs, the same candidates and `state_event_ms` as the export of `p4-live-dev-a`, and the
    first and third trigger equal the candidate's first trigger and `state_event_ms`. 93 candidates have a retrigger of a member inside the
    window, and a control rule (the last trigger) differs from UC2 in exactly those 93, so the check can fail.
  - Unchanged: `uc2.py`, `uc2_stateful.py`, `uc2_candidates.py`, `uc3_*`, `rules.v1.json` (SHA-256 83a631c1...86eb3), the course package (8,020 of
    8,020 files equal to `SHA256SUMS`). Nothing was written to Kafka, HDFS or `/seismic`; no cluster was started.
  - Definitions chosen where the course gives none (all in `conf/uc4.v1.json` or in the code): the window starts at the trigger sample;
    `third_chunk_arrival_wall_ms` is the arrival of the chunk that holds the trigger sample, `ready_wall_ms` the arrival of the chunk that completes
    the window (the latest of the three stations); `event_ms` of a prediction is the candidate's first trigger (option: window complete);
    a candidate with an invalid or missing window gets no prediction.
- **Phase 6b results** (evidence `docs/results/p6b-uc4-pipeline-check.json`; scratch only, `/spike/phase6` and topics `p6.*`; model = placeholder
  `eew_magnitude.p6b-placeholder`, hand-set, not trained; runs record a `-dirty` commit; 795 host tests pass, 1 skipped; 8 of 8 in the engine image):
  - Code: `--uc4-features` in the UC1 job (default off), `jobs/uc4_magnitude.py` (UC2 core and UC4 join in one query, UC2 and UC3 files unchanged),
    `uc4.step()`; `sinks._check_same` compares a MAP column as `array_sort(map_entries())` (`exceptAll` rejects MAP; found by the first `kill` case;
    non-map tables take the old path). `tests/test_sinks_map_check.py` runs only in the engine image (docker command in its docstring).
  - Dev hour, live (replay 20x) and bounded (`p6b-live-a`, `p6b-bounded-a`, `p6b-off-a`): flag off equals the Phase 4 hour run (476 triggers, 295
    health rows); flag on equals flag off in both modes; UC2 candidates and history 182 and 182 equal Phase 4; live against bounded 0 differences;
    41 predictions for 41 candidates, none repeated, features and predictions equal the 6a offline rows exactly (difference 0.0), 30 alerted.
  - Recovery, live runs resumed with the same run id, all exact against their uninterrupted reference (candidates 182, history 182, predictions 41,
    feature rows 41, none unscored or late, 0 only-here and 0 only-there): tag b `graceful`, `killearly`, `kill`, `killpublish`, `killfinal`, `fail`,
    `kafka` (broker restarted, the job kept running), `uc1kill`; tag d `killpred` and `uc1kill`. `killpred` hit the replay check on
    `predictions_avro` (kill after the file of batch 4, before its commit; segment 2: "SINK kept existing ... predictions_avro ..."). The tag b `kill`
    case did not reach the replay check; in tag a it failed on the MAP column, which led to the fix.
  - Dev day through the live path (`p6b-day-a`, UC1 live 449 s): triggers 11,454, health 7,195, candidates 4,324 and history 4,324 equal `p4-live-dev-a`;
    986 of 986 candidates with the three stations and trigger times of UC2's own group; 986 predictions, none unscored, Pd and tau_c equal the 6a
    table exactly, means and predictions within 1.8e-15, 817 alerted.
  - Hive (UTC): 41 predictions for 41 candidates equal the files, all 41 joined to their PRELIMINARY candidate; HiveServer2 usage peak 924 MiB (gate
    1,450), raw cgroup peak 1,064.6 MiB of 1,536 (no `max` or OOM event), read once at the end.
  - Memory: Spark containers 1,465 and 1,360 MiB in the hour runs, UC1 1,900 of 2,048 MiB and UC2+UC4 1,467 MiB in the day run (stack 4.96 GiB);
    NameNode 460-465 MiB; 0 OOM events. `/seismic` listing identical before and after; no `seis.*` topic.
- **Phase 6c results** (evidence `docs/results/p6c-uc4-training-c1.json`; tag c1, scratch `/spike/phase6/p6c-c1`; model `conf/models/eew_magnitude.v1.json`; 805 host tests pass, 1 skipped):
  - Rows: the training windows go through the unchanged 6a core offline in the replay image (UC1 hook, UC2 core, UC4 join; not through Kafka and Spark), in 474 clusters
    of windows; same-station windows that overlap are one stream (60 pairs, at most 1 sample of rounding per join). Funnel: 7,962 windows -> 8,811 TRIGGER_ON ->
    871 PRELIMINARY -> 60 incomplete -> 811 with three valid windows -> 278 excluded (266 pick tolerance, 8 near event, 3 membership mismatch, 1 mixed events) ->
    533 usable (501 train 2010-2017, 32 validation 2018); 425 of 492 events have a row. Train magnitudes 2.5 to 4.45, validation 2.5 to 4.2.
  - Label and exclusions: the catalog magnitude of the event whose picks lie within 1 s of the three member triggers (picks are no feature); usable members trigger
    0.01 to 0.41 s after the pick (5th to 95th percentile); events within 90 s of another event are left out.
  - Fit: Spark MLlib `LinearRegression` (regParam 0, normal equations, no scaling), no variant compared and nothing chosen on 2018: M = 4.906333 + 0.571466 mean_log_pd +
    0.091253 mean_tauc + 0.933402 mean_log_dist. Two fits give bit-identical coefficients and predictions; NumPy lstsq agrees to 5.5e-13; Spark predictions equal
    `mlplatform.score` on 533 rows to 4.4e-16.
  - Feature parity: 131 candidates (393 windows) equal `dsp.pd_tauc` on the unchunked trace exactly (difference 0.0).
  - 2018 validation (32 rows, 30 events): MAE 0.251, RMSE 0.297, bias -0.020 (constant training mean: MAE 0.354). By bin (n, MAE, bias): 2.5-3.0 18, 0.216, +0.154;
    3.0-3.5 9, 0.255, -0.171; 3.5-4.0 4, 0.317, -0.317; 4.0+ 1, 0.591, -0.591. Residual against magnitude: slope -0.52 (correlation -0.75; training the same, -0.52):
    large events are underestimated, reported and not corrected. The one M>=4 validation row (M4.2) is predicted 3.61 and not alerted; on the training rows 2 of 17 M>=4 rows
    are alerted. The validation rests on 32 rows and one M>=4 event.
  - Open: in 3 of 811 candidates the UC4 membership rule ("first TRIGGER_ON of the station in the window") picks a different trigger than UC2's own group (UC2 had used the
    earlier one for another candidate); the rows are flagged `consistent` false, left out of training, and the rule is to be fixed in 6d (the Dev day matched 986 of 986).
  - Run time and memory: rows 130 s, each fit 11 s; Spark container peak 837 and 804 MiB of 2 GiB, stack 2.23 GiB, 0 OOM events; `/seismic` listing unchanged, no `seis.*` topic.
    The model records `source_commit` 0477731-dirty (the tree of this commit's code).
  - Correction (6d): after the membership fix of 6d the 3 mismatch candidates fall under pick tolerance, so the exclusions read 269 / 8 / 1 / 0 (pick tolerance, near event, mixed events, membership mismatch)
    instead of 266 / 8 / 1 / 3; the 533 usable rows and the coefficients are unchanged (fit difference 5.5e-13). The 6c results file is left as it was written.
- **Phase 6d results** (evidence `docs/results/p6d-dev-day-check-a.json`, `p6d-scorer-uc4-p6-live-dev-a.json`, `p6d-dev-day-bias-a.json`; tag a; model `eew_magnitude` v1, no retraining; 817 host tests pass, 1 skipped, plus the guard tests; the runs record `744ed73-dirty`, the code of this commit):
  - Fix: UC4 uses the member triggers UC2 itself used (`uc4_groups.GroupTracingUc2`, a subclass that wraps the private `Uc2._place`; `uc2*` unchanged); without that note the join keeps the 6a rule. The 3 known cases of the training windows now match UC2 (fixture `tests/data/uc4_membership_cases.json`), all 811 training candidates are consistent, the Dev day matches 986 of 986; a guard test fails when `_place` changes its signature or its group rule. `reconcile.py --uc4` and the Parquet twins of the two UC4 wall fields are new.
  - Runs: `p6-live-dev-a` live into `/seismic` (UC1 with the UC4 flag 7.5 min, UC2+UC4 job consumed 59,821 of 59,821 messages) and `p6-bounded-dev-a` as a scratch run under `/spike/phase6/p6d-bounded-a`; one finalized `experiment_runs` row each, `model_versions` `eew_magnitude:v1`; 0 `seis.*` topics.
  - Acceptance: 986 candidates, 986 predictions, 986 distinct, 0 unscored, members equal UC2's group 986 of 986, 0 inconsistent; Pd and tau_c equal the 6a table (0.0), mean features and predictions equal v1 on the same features within 1.8e-15; live against bounded 0 differences (triggers 11,454, health 7,195, candidates 986, matches 637, predictions 986, UC4 rows 986, unscored 0); UC1 and UC2 rows equal `p4-live-dev-a` (candidates 4,324, history 4,324); `/seismic` before and after (size, time, checksum): 0 removed, 0 changed, 181 new files, all of the live run.
  - Scorer UC4 (`--uc 2,4`, 2019-07-06): 986 predictions, MAE 0.481 on the 637 matched to a catalog event, 12 hits, 60 misses, 5 false alarms (17 alerted); latencies (scoring median 9.2 s, p95 14.1 s; end to end 9.6 s, 14.7 s) come from a max-speed replay and mean nothing.
  - Underestimation (reported, not corrected; bias = prediction - catalog magnitude): M3.5-4.0 -0.10 (n 60), M4.0-4.5 -0.30 (10), M4.5-5.0 -0.57 (8), M5.0+ -1.34 (3); M7.1 predicted 4.76, M5.5 4.45, M5.44 4.83 (all alerted); below M3 +0.59 (n 464).
  - Hive (UTC): counts equal the files (candidates 4,324, triggers 11,454, health 7,195, history 4,324, predictions 986 with 17 alerted); `SHOW PARTITIONS` equals the HDFS leaf folders (predictions 731, the other tables 1); 986 predictions joined to their PRELIMINARY candidate; wall order violations 0.
  - Memory: UC1 Spark container 1,876 of 2,048 MiB, UC2+UC4 1,485 MiB, stack 4.70 GiB (Spark stage) and 3.75 GiB (Hive stage); HiveServer2 usage 1,294 MiB (gate 1,450), raw cgroup peak 1,460.6 of 1,536 MiB, 0 `max` and 0 OOM events; NameNode 471 MiB; 0 OOM events.
  - Not run: `p6-val2018-a` (the 2018 validation through the pipeline into `/seismic`; it needs a replay builder for the training windows). The 2018 MAE 0.251 stays the one of 6c, from rows.
- **Phase 6e results** (evidence `docs/results/p6e-*.json`, figures `docs/figures/uc4/`; tags a (M7.1) and b (M6.4); model `eew_magnitude` v1, no retraining; both runs record `code_commit` `2afd895-dirty`, the commit plus the uncommitted 6e scripts):
  - Runs: `p6-lat-m71-a` (2019-07-06 02:45-03:45) and `p6-lat-m64-b` (2019-07-04 17:00-18:00), each live into `/seismic` (waveform and catalog producers at `--speed 1` with one `--wall-zero`; UC1 with the UC4 flag and the UC2+UC4 job with 1 s micro-batches; both jobs streaming 270 s before the replay began) and as a bounded scratch twin in `/spike` (`p6-latb-m71-a`, `p6-latb-m64-b`); one finalized `experiment_runs` row each, `replay_speed` 1, `model_versions` `eew_magnitude:v1`. The 5 Dev files of 2019-07-04 (60.2 MB, SCEDC) were fetched for this. 61,200 waveform messages per window; both scratch topics equal their producer dry runs.
  - Acceptance (M7.1 / M6.4): UC1 triggers equal the offline pass of the same window (460 of 460 / 262 of 262); candidates 40 / 26, members equal UC2's group 40 of 40 / 26 of 26, 0 inconsistent; 40 / 26 predictions, one per candidate, 0 unscored, 0 late triggers; Pd and tau_c equal the offline table (0.0), mean features and predictions equal v1 on the same features (0.0); alerts 9 / 1; live against bounded 0 differences (triggers, health 295, candidates, matches 21 / 14, predictions, features, unscored); `/seismic` append only: 570 / 366 new files, all of the run, 0 removed, 0 changed, 0 directories removed; every file and row of the earlier runs (Phases 2-6d, and `p6-lat-m71-a` for the second window) equal, the scorer on `p6-live-dev-a` gives its saved JSON again; 0 `seis.*` topics.
  - Scorer UC4 (`--uc 2,4`): M7.1 window 40 predictions, MAE 0.598, 5 hits, 35 misses, 4 false alarms, scoring latency median 2.94 s and p95 7.49 s, end to end 7.58 s and 10.33 s; M6.4 window 26 predictions, MAE 0.435, 1 hit, 4 misses, 0 false alarms, scoring 3.14 s and 8.63 s, end to end 3.84 s and 9.56 s.
  - Events (underestimated, reported and not corrected): M7.1 (03:19:53): first trigger 1.04 s and third trigger 3.49 s after the origin, estimate 4.76, alert row emitted 18.56 s after the origin (15.07 s after the third trigger). M6.4 (17:33:49): first trigger 3.13 s, third trigger 5.19 s, estimate 4.84, alert row 18.58 s after the origin (13.39 s after the third trigger). Lead time per city, L = 1 s measured (L = 5 s analytic, 4 s less): M7.1 Ridgecrest -13.02 (-17.02), Trona -12.29 (-16.29), Barstow 13.13 (9.13), Lancaster 18.82, Bakersfield 20.30, San Bernardino 34.90, Los Angeles 38.59, Las Vegas 45.98; M6.4 Trona -13.70, Ridgecrest -12.71, Barstow 10.21 (6.21), Lancaster 18.03, Bakersfield 22.08, San Bernardino 32.54, Los Angeles 37.43, Las Vegas 44.07. The blind zone (S wave before the alert) is Ridgecrest and Trona for both events and both L; no other city changes sign at L = 5 s. The lead times equal the scorer's `lead_time_s` exactly.
  - Latency budget, third trigger to row emitted (L = 1 s, measured, median / p95): M7.1 14.5 / 17.5 s, M6.4 14.6 / 17.5 s; L = 5 s analytic (the same rows plus 4 s): 18.5 / 21.5 s and 18.6 / 21.5 s. Parts (M7.1 / M6.4, median, p95): the 3 s window; chunk remainder 0.85 and 1.85 s / 0.81 and 1.91 s; chunk sent to ready in UC1 7.1 and 9.6 s / 6.4 and 9.5 s; ready to row emitted (the scorer's scoring latency) 2.9 and 7.5 s / 3.1 and 8.6 s. The lag from chunk send to UC1 ready is the largest part.
  - Memory limit (measured, cause not confirmed, not investigated; `docs/results/p6e-memory-limit.json`): the UC1 container reached 2,014 MiB (M7.1) and 2,004 MiB (M6.4) of 2,048 MiB; above 1,950 MiB for about 692 s and 256 s, above 2,000 MiB for about 176 s and 100 s (4 s samples; 6d: 1,876 MiB, 15 s micro-batches, max-speed day). UC1 micro-batches of 1 s interval took 5.3 s (M7.1) and 6.1 s (M6.4) at the median, 6.6 and 7.7 s at the 95th percentile. UC2+UC4 1,710 and 1,749 MiB; stack 5.31 and 5.37 GiB (gate 5.5); 0 OOM events and no restart or exit 137 of Kafka, NameNode or DataNode. The M7.1 window was accepted as run with the breach of the 1,950 MiB gate.
  - Hive (UTC, both windows, stage after both runs): counts equal the files for both runs (M7.1 candidates 137, triggers 460, health 295, history 137, predictions 40 with 9 alerted; M6.4 88, 262, 295, 88, 26 with 1), 40 and 26 predictions joined to PRELIMINARY candidates, 0 wall-order violations, `SHOW PARTITIONS` equals the HDFS leaf folders (predictions 732, other tables 2). HiveServer2 usage 1,317 and 1,382 MiB (gate 1,450); raw cgroup peak 1,456 MiB (0 `max` events) after the first stage and 1,536 MiB (12 `max` events, 0 OOM) after the second; stack 3.70 and 3.81 GiB.
  - Aborted attempt `p6-lat-m64-a` (not used as evidence): the host went on battery and slept during the replay (suspensions of about 1,081, 9,716 and 21,594 s), UC1 then failed with a Kafka timeout. It left 86 files in `/seismic` (65 live, 15 candidate transitions, 5 UC4 features, 1 run segment), no `experiment_runs` row and no finalize. In Hive its rows show in the data tables (triggers 50, health 135, candidates 19, history 19, predictions 5) and `experiment_runs` has no row for it. It stays as an append-only aborted run.
  - Watchdog (`scripts/p6e-watchdog.ps1`, added after the abort): every waiting loop polls once a second and reads the power line every 30 s; Offline or a gap above 60 s between two polls aborts the stage (producers and jobs killed, `/seismic` listing and topic offsets recorded, `compose stop`). Tested on simulated input (unit tests, and `p6e.ps1 -Stage selftest` with Offline and with a gap: both abort). It did not fire in the accepted M6.4 run. The producer lookup of the abort path had a quoting defect (found in the run, fixed afterwards, tested); the accepted runs used the earlier text.
  - Not done in 6e: figures beyond the two of this phase (6f), the L = 5 s measured run (analytic by decision).
- **Phase 6f results** (figures `docs/figures/uc4/fig3_estimate_vs_catalog.png`, `fig4_error_by_magnitude_bin.png`, `fig5_alerts_by_magnitude_bin.png`, `fig6_latency_by_run.png`, drawn by `scripts/p6f_plots.py` from the committed result files only; no run, no cluster, no new number; `tests/test_p6f_plots.py`; every number below is a value of the named file):
  - Files read: `p6c-uc4-training-c1.json` (2018 validation rows, tag c1), `p6d-dev-day-bias-a.json` and `p6d-scorer-uc4-p6-live-dev-a.json` (run `p6-live-dev-a`), `p6e-m71-a-latency.json` and `p6e-scorer-p6-lat-m71-a.json` (run `p6-lat-m71-a`), `p6e-m64-b-latency.json` and `p6e-scorer-p6-lat-m64-b.json` (run `p6-lat-m64-b`). Figures 1 and 2 (lead time per city, latency parts) are those of 6e.
  - Estimate against catalog magnitude (fig3): 2018 validation, 32 rows, MAE 0.251, bias -0.020 (`p6c-uc4-training-c1.json`; training magnitudes 2.5 to 4.45). M >= 5 events of `p6-live-dev-a` (`p6d-dev-day-bias-a.json`): M7.1 estimated 4.76, M5.5 4.45, M5.44 4.83, all three alerted. `p6-lat-m71-a`: M7.1 estimated 4.76 (alerted); `p6-lat-m64-b`: M6.4 estimated 4.84 (alerted) (`p6e-*-latency.json`). The highest estimate of any M >= 5 event in these files is 4.84.
  - Error by catalog magnitude bin (fig4; bias = estimate - catalog; n, bias, MAE). 2018 validation (`p6c-uc4-training-c1.json`): 2.5-3.0 18, +0.154, 0.216; 3.0-3.5 9, -0.171, 0.255; 3.5-4.0 4, -0.317, 0.317; 4.0+ 1, -0.591, 0.591; residual against magnitude: slope -0.52, correlation -0.75. `p6-live-dev-a`, 637 rows matched to a catalog event (`p6d-dev-day-bias-a.json`): 0.0-3.0 464, +0.59, 0.59; 3.0-3.5 92, +0.04, 0.12; 3.5-4.0 60, -0.10, 0.16; 4.0-4.5 10, -0.30, 0.31; 4.5-5.0 8, -0.57, 0.57; 5.0+ 3, -1.34, 1.34.
  - Alerts by catalog magnitude bin (fig5, `p6-live-dev-a`, alerted of matched rows): 0.0-3.0 0 of 464, 3.0-3.5 0 of 92, 3.5-4.0 3 of 60, 4.0-4.5 4 of 10, 4.5-5.0 5 of 8, 5.0+ 3 of 3 (`p6d-dev-day-bias-a.json`); scorer: 12 hits, 60 misses, 5 false alarms (`p6d-scorer-uc4-p6-live-dev-a.json`). The two live windows: `p6-lat-m71-a` 5 hits, 35 misses, 4 false alarms, MAE 0.598 (40 predictions); `p6-lat-m64-b` 1 hit, 4 misses, 0 false alarms, MAE 0.435 (26 predictions) (`p6e-scorer-p6-lat-*.json`).
  - Latency by run (fig6; scoring median / p95, end to end median / p95, seconds): `p6-live-dev-a` 9.16 / 14.10 and 9.62 / 14.70 (max-speed replay, not a latency); `p6-lat-m71-a` 2.94 / 7.49 and 7.58 / 10.33; `p6-lat-m64-b` 3.14 / 8.63 and 3.84 / 9.56 (scorer JSONs above).
  - Underestimation, as measured and not corrected: the bias is negative from the 3.5-4.0 bin up in `p6-live-dev-a` and grows with magnitude (-0.10, -0.30, -0.57, -1.34), as in the 2018 rows from the 3.0-3.5 bin up (-0.171, -0.317, -0.591); the three M >= 5 events of `p6-live-dev-a`, the M7.1 and the M6.4 of the live windows are all estimated between 4.45 and 4.84, above the training maximum of M4.45. The model v1 stays as trained.
  - Not drawn: a per-row scatter of the 637 Dev-day rows (the rows are in the exports, not in a committed result file); the Dev day is shown by bin and by its M >= 5 events.
- **Open items from Phase 6:**
  - UC1 memory (to Phase 7, first): the UC1 container with the UC4 flag reached 2,014 MiB (`p6-lat-m71-a`) and 2,004 MiB (`p6-lat-m64-b`) of 2,048 MiB at 5 stations (6d day run: 1,876 MiB), with 1 s micro-batches of 5.3 and 6.1 s median; the chunk-sent-to-UC1-ready lag has a median of 7.1 s and 6.4 s (`p6e-memory-limit.json`, `p6e-*-latency.json`). The cause is not confirmed and not investigated; the full tier has more stations.
  - Model (Phase 7, v2 question, as for UC3): the underestimation above; the 6c training magnitudes end at 4.45, no tuning was done.
  - HiveServer2 (Phase 9): its raw cgroup reached the 1,536 MiB limit during the 6e Hive stage (12 `max` events, 0 OOM; usage 1,382 MiB, gate 1,450; numbers of the Phase 6e results block above, the raw cgroup read is in the stage log and in no result file).
  - Kafka exit code 137 on `compose stop` (Phase 9): observed in the 6b report on `compose stop`; no committed result file records it, to be measured.
  - `p6-lat-m64-a` stays an aborted run (86 files in `/seismic`, no `experiment_runs` row), not evidence; both 6e runs record `code_commit` `2afd895-dirty`; `p6-val2018-a` was not run.
- **Goal:** estimate magnitude from the first 3 s of P wave, decide whether to alert, and measure the latency of doing so
  (§4 UC4).
- **Prerequisites:** Phases 2 and 3 (candidates, `PRELIMINARY` events); model format and registry from Phase 5; static files and
  training windows.
- **Deliverables:**
  - Scoring on each `PRELIMINARY` candidate once the 3 s window of its 3rd station is complete.
  - Features: log10 of peak displacement and the dominant period averaged over the first three stations, plus mean log distance
    from the first station to stations 2 and 3. Nothing comes from the catalog.
  - Training rows (one per candidate) from replaying each event's training windows through the same UC1 and UC2 code as a small
    bounded run; picks only confirm the P wave (within 1 s); excluded events reported by magnitude and station.
  - Reference linear model `eew_magnitude` (train 2010-2017, validate 2018), alert at M >= 4.0, stored as model JSON.
  - Wall-clock timing fields on every prediction: `third_chunk_arrival_wall_ms`, `ready_wall_ms`, `alert_emitted_wall_ms`.
  - Lead-time computation for the two `--speed 1` windows from the logged replay offset and the S arrival estimated from the
    catalog hypocentre at 3.5 km/s (evaluation only).
  - Writer for `predictions_avro` (model `eew_magnitude`, entity = `candidate_id`).
- **Exit criteria:**
  - Mean absolute magnitude error on 2018 and on the 2019 live window.
  - Hits, misses and false alarms against catalog events of M >= 4 (alerts on `DISCARDED` candidates are false).
  - Median and 95th-percentile scoring and end-to-end latencies.
  - Lead time per city for the M6.4 and M7.1, with blind-zone cities named; negative values reported as they are.
  - Latency budget (3 s window, up to 2 s chunking, L, processing) for L = 1 s and 5 s.
  - Statement on whether the model underestimated the large earthquakes.
- **Deviations:** none.

### Phase 7: Scorer integration and evaluation

- **Status:** Done (7a to 7l, 2026-12-18). Plan approved 2026-12-16 (conditional); 7a to 7d done (see Phase 7d results); 7e done (see Phase 7e results); 7f done (see Phase 7f results: the gate runs A and A2 failed, B passed, A3 accepted as a documented deviation (minima slope), run C done (the Hive registration of UC3 took a third serve pass): see Phase 7f results); 7g DONE (see "7g DONE" below; preparation, the aborted first start, D1 and the split sessions are recorded above it). 7h DONE (Experiment 5, see "7h DONE" below and "Phase 7h results"). 7i DONE (Experiment 4, fault tolerance, see "7i DONE" below); 7j DONE (Experiment 2, late-data sensitivity, see "Phase 7j results (Experiment 2)"). 7k DONE (Experiment 3, reprocessing with v2, see "7k DONE" below; v2 not adopted). 7l DONE (Phase 7 documentation: `docs/results/phase7-summary.md`). Phase 7 DONE. Decisions after 7d (2026-12-17): the Kafka fetch wait (`fetch.max.wait.ms=10`) is adopted as the UC1 default (flipped in 7e, with its own test and replay proof). The slope gate reports both the literal 20-minute slope and the 3-minute-minima slope; the gate is judged on the minima slope plus heap-after-GC, and the literal slope is kept for transparency. No memory limit raise (Q2). Phase 7 close stays 12-23. The 24.9 s lag outlier in the 40-station fetch-wait run is explained in the Phase 7e results. Decisions after 7e (2026-12-17): the slope gate is one-sided as in 7d (a rise of the minima slope above +20 MiB per 10 minutes fails; a fall after the warm-up passes), both readings stay in `p7e-measure.json`; Experiment 1 is 4 days (the 7g plan picks the days, including 2019-07-04 and 2019-07-06) and falls back to 2 days if the 7f full-chain measurement shows a per-day time above the 7e estimate (25-43 minutes); the 7f 40-station chain hour at speed 1 may exceed the 40-minute session cap, 1.5 h at most, with the power watchdog on; no remedy for the hour-boundary pause now, 7f adds one diagnostic run with the reference producer's memory limit at 768 MiB (not a default); the 7d test of `--kafka-fetch-max-wait-ms` is named "off by default", which is out of date since 7e (the test was not edited).
- **Steps** (approved 2026-12-16): 7a wording fix; 7b UC1 analysis of existing logs; 7c UC1 probe (measure); 7d UC1 fix candidates; 7e full-tier readiness;
  7f gate runs at 5 and 40 stations; 7g Experiment 1 with Experiment 6; 7h Experiment 5; 7i Experiment 4; 7j Experiment 2; 7k Experiment 3; 7l evidence.
  7a, 7b and 7l are host only; the others run the cluster and stop before git. If the 7f gate has not passed by 2026-12-20 evening, cut in this order:
  `local[4]` from 7h, then 7j, then a lower 7i replay speed; the close date 2026-12-23 does not move. Gate (7d, 7f): UC1 peak <= 1,800 MiB with a flat
  last 20 minutes, chunk sent to UC1 ready median <= 3.0 s and p95 <= 5.0 s, at 5 and 40 stations, results equal to the oracle.
- **Phase 7b results** (`docs/results/p7b-uc1-analysis.json`, computed by `scripts/p7b_uc1_analysis.py` from the local logs of runs `p6-lat-m71-a`,
  `p6-lat-m64-b`, `p6-live-dev-a` and `p4-live-dev-a`, each log named with its SHA-256; no cluster, nothing rerun; `p6-lat-m64-a` not read; all numbers below are from that file):
  - Batch duration, median: 5,274.5 ms (M7.1) and 6,094 ms (M6.4) at a median of 90 and 102 messages per batch; 5,626 ms and 6,090 ms in the two day runs at 49,997
    messages per batch. It falls over the hour (by thirds 5,842, 5,085, 5,016 ms and 6,684, 6,098, 5,521 ms). Lag over batch duration: 1.35 (median) and 1.46 (p95) for M7.1, 1.06 and 1.24 for M6.4.
  - Cost per message: the day runs bound it at 0.113 and 0.122 ms (all of the duration counted as per message); the fit inside the live runs gives 14.1 and 15.9 ms with r2 0.088 and
    0.104. That fit is confounded: the correlation of a batch's messages with the duration of the previous batch is 0.84 and 0.87. At 40 stations (136 messages/s against 17.0 now if every
    message scaled; corrected by 7c to 49.5 messages/s, since heartbeats do not scale) the queue is stable only below 7.35 ms per message (20.2 ms at 49.5), so the two values decide opposite things; these logs cannot decide between them.
  - Memory: idle before the data 850 and 933 MiB (median); mean by thirds of the data period 1,653, 1,839, 1,892 MiB (M7.1) and 1,623, 1,839, 1,855 MiB (M6.4); peak 2,014.2 MiB at minute 49.3 and
    2,004.0 MiB at minute 53.6; sawtooth (maximum minus minimum within a tenth of the period) 280 and 216 MiB; floor slope after the first 30 %: 1.07 and 1.11 MiB per minute with r2 0.008 and 0.010, so no trend can be read from it (the Phase 7 plan had read a late growth from the late peak; that reading is withdrawn).
    Day runs: peak within the batches 1,741 MiB with the UC4 flag and 1,652 MiB without; overall 1,876 and 1,757 MiB, both after the last batch.
  - Not answerable from these logs: which component holds the memory, where the seconds of a batch go, how the cost grows with the stations, anything about 40-station memory.
  - 7c probe (in the result, `probe_design_7c`): hypotheses H1 tmpfs `/tmp`, H2 driver heap retention, H3 Python workers, H4 RocksDB native memory, H5 page cache, H6 a fixed cost per batch,
    H7 state per station, each with the reading that confirms or rules it out; sessions of at most 40 minutes: S0 download (35 station files of 2019-07-06), S1 and S2 batch sizes 17, 136, 500, 1,000,
    S3 30 minutes at speed 1, S4a and S4b 10 and 20 stations only if H6 or H7 stay open.
- **Phase 7c results** (`docs/results/p7c-probe.json`, computed by `scripts/p7c_report.py` from the local logs; `p6-p7c-*` run ids, scratch `/spike/phase7` and `p6.p7c-*` topics only; `/seismic`
  listing identical in every session, no `seis.*` topic, 0 OOM events, no service restart, `rules.v1.json` hash unchanged before and after each; code `279b7ec` plus the uncommitted instrumentation; the numbers below are from that file, apart from the 2,048 MiB limit and the 61,200 messages of the kept topic):
  - Instrumentation is off by default: `--progress-log` (`launch.py`), `SPARK_EXTRA_JAVA_OPTIONS` (`spark-submit.ps1`). Flag-off proof: the same bounded replay (61,200 messages) on `279b7ec` and on the new
    code gives identical rows and topic messages (460 triggers, 295 health rows, 230 feature records, 24 clocks; run id and wall-clock columns left out, raw files cannot be equal between two runs). Sampler overhead: median batch +4.1 % (limit 10 %).
  - Data: the 35 other station files of 2019-07-06 (516,358,144 bytes, SCEDC bucket), all opened with ObsPy. The M7.1 hour at 40 stations is 135,000 chunks and 178,200 messages: 49.5 messages/s (17.0 at 5 stations).
  - Batch duration (median) does not follow the batch size: 3,762, 2,708, 4,036 and 3,736 ms at 17, 136, 500 and 1,000 messages (separate runs differ by up to 49 %); the fit gives 0.51 ms per message (steepest pair 3.72 ms), below the
    20.2 ms limit at 49.5 messages/s and below 7.35 ms. At real speed (5 stations, `live5`) the median is 6,828 ms (p95 8,299 ms), slower than the prefilled runs; why is not explained by these readings.
  - Where a batch goes (`addBatch` is 90 % of it): in the event-log runs the whole `foreachBatch` takes 3,295 and 3,481 ms (17 and 1,000 messages), of which the first count of the persisted batch, which runs the
    stateful operator and commits the state, 2,670 and 2,406 ms, later per-table counts 170 and 196 ms, table file writes 0 and 497 ms (median), Kafka publish 41 and 44 ms. Summed over the 12 tasks of a batch the Python work
    is about 1.6-1.7 s and the state commit 1.6-3.6 s, almost all of it RocksDB file sync to HDFS.
  - Memory at the peak of the live run (1,804 MiB): JVM anonymous 1,464, Python 266, tmpfs 64, kernel 18, page cache 0; idle before the data 885 MiB; by fifths of the run 886, 1,510, 1,582, 1,633, 1,664 MiB. Java heap after GC stays
    near 100 MiB while the heap the JVM has committed reaches 721 MiB (`-Xmx896m`). The JVM's anonymous memory exceeds what its native memory tracking lists by up to 404 MiB, and 157-160 blocks of 64 MiB (glibc allocator arenas; the limit is
    8 x 20 CPUs = 160) hold 593-683 MiB resident; the RocksDB library holds 9.8 MiB and its state store reports 0 bytes.
  - Container peaks: 1,691-1,968 MiB of 2,048 (highest: 10 stations, 1,968; 20 stations 1,861; live 5 stations 1,801), NameNode 377-425 MiB, Kafka 533-582 MiB; HiveServer2 was not started.
  - Hypotheses (thresholds of the 7b probe design): H1 tmpfs RULED OUT (+8 MiB from idle, 71 MiB at most); H2 driver heap OPEN (floor after GC -9 to +39 MiB over the runs, -9 in the live run; confirm at 100, rule out at 30);
    H3 Python workers OPEN (worker RSS up to 326 MiB but flat, +3 MiB); H4 RocksDB native CONFIRMED by its reading (at least 200 MiB unexplained), which does not point at RocksDB but at the allocator arenas; H5 page cache RULED OUT (0.1 MiB);
    H6 fixed cost per batch CONFIRMED (0.7 % between 17 and 1,000 messages, `addBatch` 89.6 % or more); H7 state per station RULED OUT (Python work per batch 1,645, 1,609, 1,620 ms at 5, 10, 20 stations).
  - Candidates for 7d, by the strength of the evidence (not tried): cap the allocator arenas (`MALLOC_ARENA_MAX`); a smaller driver heap (`-Xmx`, the live set is near 100 MiB); cheaper state commits (RocksDB changelog
    checkpointing, fewer shuffle partitions). Not supported by the readings: tmpfs, page cache, RocksDB memory settings, per-message work, state size per station, a longer trigger interval (duration does not depend on batch size).
  - Deviations: the first baseline run `base-a` stopped at start (runner path error), repeated as `base-b`; a short session `s2b` with the Spark event log was added for the job times; the JVM mappings were read from S3 on;
    batch counts exceed the targets by the stop's granularity.
- **Phase 7d results** (`docs/results/p7d-fixes.json`, computed by `scripts/p7d_report.py` from the local logs; code `0922dd6` plus the uncommitted 7d changes; scratch only (`p6.p7d-*` topics, `/spike/phase7`); every session
  0 OOM events, no service restart, `/seismic` listing identical, `rules.v1.json` hash unchanged before and after, 37.5 minutes at most; lag as in 6e: from the sending of the chunk that completes a trigger's 3 s window to UC1 being ready):
  - Why real speed was slower than the prefilled runs of 7c: the first stage of each batch, the Kafka read (12 tasks), takes 2,779 ms at real speed and 45 ms prefilled (about 0.46 s a task); the stateful stage takes 2,538 and 2,417 ms. With the consumers'
    `fetch.max.wait.ms` set to 10 ms (default 500) the read stage takes 111 ms. A diagnostic option, `--kafka-fetch-max-wait-ms`, off by default in 7d; not one of the ranked fixes, adopted as the UC1 default on 2026-12-17 and flipped in 7e.
  - Each fix against the 7c baseline (12-minute real-speed slice at 5 stations; batch median / p95 ms; state commit ms summed over the tasks; container peak MiB; allocator arena blocks / MiB resident; lag median / p95 s; n = 41):
    baseline today (`l0`) 6,125 / 8,045; 2,810; 1,767; lag 8.00 / 11.09 (7c's 30-minute run: 6,828 / 8,299; 3,618; 1,801; 159 / 683; 7.14 / 10.97);
    F1 2 arenas 5,391 / 6,493; 1,946; 1,525; 3 / 143; 6.50 / 9.98; F1 4 arenas 5,666 / 6,706; 2,339; 1,573; 4 / 140; 5.65 / 9.25;
    F2a 2 arenas + changelog checkpointing 5,218 / 6,238; 1,362; 1,460; 4 / 232; 6.65 / 9.01; F2b + 4 shuffle partitions 4,098 / 5,012; 464; 1,339; 3 / 172; 4.86 / 6.87;
    diagnostic: F2b + fetch wait 10 ms 1,689 / 2,564; 850; 1,557; lag 1.97 / 3.14. The 7c sweep of 136 messages a batch (peak 1,948 MiB, batch 2,708 ms): 2 arenas 1,492 MiB; 4 arenas 1,529; + changelog 1,659 (commit 2,151 ms against 3,160); + 4 partitions 1,457 (batch 1,572 ms, commit 470).
  - Kept: 2 arenas (the peak is 48 MiB lower than with 4, batch and lag differences are inside the run-to-run spread), changelog checkpointing, 4 shuffle partitions. F3 (smaller driver heap) was not needed: the memory gate holds with F1 alone.
    They are the UC1 defaults now, each with a switch back: `SPARK_MALLOC_ARENA_MAX=default`, `--no-changelog-checkpointing`, `--shuffle-partitions 12`; `conf/rules.v1.json` is untouched (its 12 is no longer the job's default). A new partition count needs a fresh checkpoint (every run here had one).
  - Gate runs (5 idle minutes, then 30 minutes of data at speed 1; peak MiB; slope of the last 20 minutes MiB per 10 minutes; lag median / p95 s; n):
    ranked fixes, 5 stations: 1,544; -35; 5.86 / 8.06; 97 (fails the lag); ranked fixes, 40 stations (89,100 messages, 49.5/s): 1,558; -148; 5.86 / 7.94; 621 (fails the lag);
    ranked fixes + fetch wait 10 ms, 5 stations: 1,668; +46; 1.55 / 2.97; 97 (the slope is above 5); the same at 40 stations: 1,654; -58; 1.53 / 2.89; 621 (maximum lag 24.9 s; passes every part).
    The container's memory moves in a sawtooth of 100-300 MiB (the committed heap grows and shrinks); the heap after GC stays at 90-140 MiB and the arenas at 59-170 MiB, so the slope over 20 minutes depends on the phase of the saw; the 3-minute minima give -119, +15, -158 and -220.
  - Correctness: the bounded replay of the kept 61,200 messages on the new defaults, also with the fetch wait, gives the same rows as the `279b7ec` replay of 7c (460 triggers, 295 health rows, 230 feature records, 24 clocks; run id and wall-clock columns left out), with 4 state partitions against 12.
  - Estimates redone (sources: the load and topic sizes of `p7c-probe.json`, the Dev-day rates above, arithmetic) with 40 stations = 135,000 chunks and 178,200 messages an hour (3.24 million chunks and 4.28 million messages a day; 45.4 million chunks and 59.9 million messages in 14 days, about twice the 24 million of the plan). At the Dev-day rates of 4g and 6d (1,354 chunks/s live without, 962 with the UC4 flag, 2,750 bounded; 5 stations, the old layout, not measured at 40) one day takes
    56 minutes live and 20 minutes bounded, so 2 days (2019-07-04 and 07-06) take 2.5 hours of UC1 and 4 days 5.0 hours; 14 days would take 18 hours (replaced by the measured 40-station rates of the Phase 7e results). Downloads: 14.75 MB a station-day (516,358,144 bytes for 35), 0.52 GB for the 35 missing files of 07-04, 8.3 GB for all 560. Kafka on disk 221-291 bytes a message
    (10 and 20 stations): about 17 GB for 14 days, 2.5 GB for 2 days, on a virtual disk on D: (646 GB free). `/seismic` holds 23.4 MB in 3,923 files today.
  - Open: whether to adopt the fetch wait (it is what brings the lag inside 3 s and 5 s); the literal slope test of the gate on a sawtooth; the maximum lag of 24.9 s in the 40-station run; the limit-raise question (memory needs none). All four were decided on 2026-12-17 (Phase 7 status).
- **Phase 7e results** (`docs/results/p7e-measure.json`, computed by `scripts/p7e_report.py` from the local logs; code `1ad7c57` plus the uncommitted 7e changes; scratch only (`p6.p7e-*` topics, `/spike/phase7/p7e-*`), nothing written to `/seismic` or `seis.*`; sessions `ok`, `tp`, `gate`, `tp4`; every session
  0 OOM events, no service restart, `/seismic` listing identical, `rules.v1.json` hash unchanged before and after, mains Online, sleep and lid on AC 0, keep-awake accepted, 37.0 minutes at most (the gate); no switch of the configuration was passed, the defaults of the code ran):
  - Step 1, the fetch wait: `fetch.max.wait.ms` = 10 is the UC1 default (`FETCH_MAX_WAIT_MS`); `--kafka-fetch-max-wait-ms 500` is Kafka's own default and the way back (`tests/test_p7e_fetch_wait.py`; the 7d test of the same option was not edited, only its name is out of date).
    Replay proof: the bounded replay of the kept 61,200 messages with no switch gives the same rows as the `279b7ec` replay of 7c (460 triggers, 295 health rows, 0 late chunks, 460 trigger messages, 230 feature records, 24 clocks; SHA-256 of the canonical rows equal; run id and wall-clock columns left out).
  - Step 2, data: the 35 missing 2019-07-04 files of the 40 stations plus the 5 present: 40 files, 465.7 MB (405.5 MB downloaded in 3.4 minutes, 2.0 MB/s; limit 0.8 GB), all open in ObsPy in the replay image (0 not ok), SHA-256 manifest in `data/p7e_manifest.json` (not committed).
  - Step 3, throughput at 40 stations, defaults, `--speed max`, 50,000 rows a batch (messages/s over all batches, in brackets without the first batch, which also starts the query; batch median / p95 ms; peak MiB):
    hour 2019-07-06 02:45-03:45, 178,200 messages: producers 85 s (2,097/s); UC1 bounded 6,638 (10,222), 4,249 / 4,283, state commit 474 ms, peak 1,279; UC1 live drain 7,100 (11,522), 3,994 / 4,144, 863 ms, peak 1,212; UC2+UC4 bounded on the 4,758 triggers one batch of 11.9 s (job 27 s), peak 936; the bounded UC1 job 39 s from start to exit.
    4 hours 2019-07-04 17:00-21:00 (the M6.4 at 17:33), 712,607 messages: producers 160 s (4,454/s); UC1 bounded 9,194 (10,532), 4,466 / 5,199, peak 1,462; live drain 9,591 (10,810), 4,295 / 4,970, peak 1,410; UC2+UC4 peak 963; bounded UC1 job 91 s, live 86 s. Kafka, NameNode, DataNode and UC1 together 2,597 MiB (the hour) and 2,938 MiB (the 4 hours) at most.
  - Gate, the chain at real speed, 40 stations, 2019-07-06 02:55-03:25 (the hour boundary at 03:00 and the M7.1 at 03:19:53), 89,100 messages (49.5/s), 282 s idle before the data, UC1 with `--uc4-features` and the UC2+UC4 job live, output below `/spike`:
    UC1 peak 1,476 MiB (limit 1,800); the literal slope of the last 20 minutes -34 MiB per 10 minutes; minima of the 3-minute buckets 1,453, 1,260, 1,278, 1,266, 1,293, 1,240, slope -93 (a fall, the end of the warm-up; the last 15 minutes +1.7); heap after GC 18, 112, 112, 114, 100 MiB by fifth; 5 arena blocks, 282 MiB;
    lag median 1.54 s, p95 2.88 s, maximum 9.66 s (n = 599); batch 1,444 / 2,301 ms (87 rows, state commit 447 ms); UC2+UC4 peak 1,714 MiB (limit 1,900); stack 4,619 MiB (Kafka 825, NameNode 428, DataNode 380, UC1, UC4), 5,012 MiB with the two replay producer containers (limit 5.5 GiB); HiveServer2 was not running.
    Read strictly (minima slope between -20 and +20) the gate fails by the fall of -93; read as in 7d (a rise above +20 fails) every part passes. Decided on 2026-12-17: the one-sided reading (a fall after the warm-up passes), so the gate passes.
  - The 24.9 s lag of 7d (step 4): not UC1. In both 7d 40-station runs UC1 was idle for 32 s (g40a) and 52 s (g40b) beginning 905 and 902 s after the wall zero, then read 1,062 and 2,725 rows in one batch; 900 s is the hour boundary 03:00 of the replay (02:45 start), the largest lags, 24.9 s (g40b) and 16.2 s (g40a), are triggers completed in that burst.
    In 7e, with no native memory probe during the replay, the same pause appears (37 s, from 302 s, 1,933 rows after it; the hour boundary is at 300 s) and the maximum lag is 9.66 s; the 7d near-end probe (1,741 s) caused no pause. The reference waveform producer loads the next hour of all stations at a full hour; the waveform producer container sits at its 512 MiB limit (docker stats peak 512 MiB).
    The load alone took 8-10 s with the cluster stopped, so the 32-54 s under load is not reproduced in isolation, and the memory limit as the cause was not tested. At 5 stations the load is 2 s and no pause shows.
  - Estimates redone from the measured rates (arithmetic; the 7d estimate of 56 minutes live and 20 bounded a day, from the 5-station Dev-day rates, is replaced): a day of 40 stations (4.28 million messages) takes 16-34 minutes to produce (40 s an hour warm, 85 s cold) and a live run is as long, because UC1 drains 3-5 times faster than the producer;
    the bounded run takes about 7 minutes of UC1 (17 s an hour plus 25 s start-up) and 1-2 of UC2+UC4: 25-43 minutes a day, so 2 days 0.8-1.4 h, 4 days 1.7-2.9 h, 14 days 5.8-10 h (the only case over 2 h). Not measured: UC3 on the full catalog feed, Hive registration, reconcile, the scorer, a day-long chain at max speed. 7f: one 40-station chain hour at speed 1 is 1.3 h (over the 40-minute session cap, under 2 h).
  - Decided on 2026-12-17 (Phase 7 status): the one-sided slope reading; 4 days for Experiment 1 (2 days if 7f shows more than the estimated time a day); the 7f hour run beyond the 40-minute session cap (1.5 h at most); no remedy for the hour-boundary pause, one diagnostic run at 768 MiB in 7f.
- **Phase 7f results so far** (`docs/results/p7f-measure.json`, computed by `scripts/p7f_report.py` from the local logs; code `a3398ad` plus the uncommitted 7f changes; scratch only (`p6.p7f-*` topics, `/spike/phase7/p7f-*`), nothing written to `/seismic` or `seis.*`; `scripts/p7f.ps1`, `scripts/p7f_vmsample.py`;
  every session 0 OOM events, no service restart, `/seismic` listing identical, `rules.v1.json` hash unchanged before and after, mains Online, sleep and lid on AC 0, keep-awake accepted). Run C (a full day at max speed, UC3, Hive, reconcile, scorer): see the Run C block below (run on commit `900203b`; three serve passes, the third one registered and counted the UC3 table).
  - Operating rule (decision of 2026-12-17): the live configuration is the services (Kafka, NameNode, DataNode), UC1 and the UC2+UC4 job, with the replay producers beside them and WITHOUT HiveServer2 and the metastore; the stack gate (< 5.5 GiB) applies to that configuration. HiveServer2 is started after a live run, for queries; the demo plan follows this order.
  - Run A (02:45-03:45, 40 stations, speed 1, producers 512m, HiveServer2 and metastore running, 66.4 minutes): UC1 peak 1,560 MiB, minima slope -0.1, UC2+UC4 peak 1,772, lag median 2.07 s but p95 66.8 s (maximum 268 s, n = 1,570), stack 6,149 MiB (6,581 with the producers). HiveServer2 raw cgroup: current 497.5, peak 563.5 of 1,536 MiB, 0 `max` events; metastore peak 865 of 1,024.
    The input paused 255 s from 927 s after the wall zero (the hour boundary is at 900 s) and UC1 then read 14,458 rows in one batch; from 600 s to 2,050 s UC1 and the UC2+UC4 job both ran slow (batch 4-14 s against 1.4-1.9 s, lag median 4-7 s in those buckets, the docker stats sampler slowed too). No VM readings were taken in this run.
  - Run B (02:55-03:25, producers 768m, no HiveServer2, 36.2 minutes): the pause at the hour boundary was 13.3 s (757 rows after it; 37 s in 7e and 255 s in run A at 512m; 32-54 s in 7d), the waveform producer peaked at 591 MiB; lag median 1.54 s, p95 2.97 s, maximum 3.66 s (n = 599); UC1 peak 1,591 MiB, minima slope -58, UC2+UC4 peak 1,780 MiB, stack 5,297 MiB
    (5,734 with the producers and the 3.6 MiB monitor); passes the gate (the strict slope reading fails by the fall). VM: MemAvailable at least 2,168 MiB, swap at most 7 MiB, memory pressure (PSI some/full avg10) 0.0 throughout.
  - Run A2 (02:45-03:45, producers 768m, no HiveServer2, 66.5 minutes): lag median 1.49 s, p95 2.62 s, maximum 4.05 s (n = 1,570), pause 13.5 s at 902 s (757 rows after it), batch 1,398 / 2,209 ms, UC2+UC4 peak 1,869 MiB (limit 1,900), stack 5,491 MiB (5,887 with the producers and the monitor);
    FAILS on UC1: peak 1,826 MiB (limit 1,800) and the minima of the 3-minute buckets rise 1,544, 1,642, 1,721, 1,806, 1,817, 1,818 (+188 MiB per 10 minutes over the last 20 minutes; the last two buckets are equal). The memory is a G1 saw: the committed heap grows to 849 MiB (the driver heap is 896m) and falls back after a collection (1,339 at 1,500 s), the heap after GC
    stays at 140-373 MiB, JVM anonymous memory 1,509 MiB and the Python workers 278 MiB at the end; 7e's 30-minute window never reached the cap (1,476 MiB). VM readings in A2: MemAvailable at least 1,589 MiB, swap at most 31 MiB, memory pressure 0.0 (some and full), CPU pressure at most 0.88, I/O full at most 0.29, VM CPU 14 % and host CPU 23 % on average; no slowdown anywhere.
  - Decided on 2026-12-17 (7f revision 2): the reference producers' memory limit is 768m by default (`scripts/replay.ps1`; `REPLAY_MEMORY=512m` restores the earlier limit); the UC1 driver heap is 640m by default (`scripts/spark-submit.ps1`, F3 of 7d; `SPARK_DRIVER_MEMORY=896m` restores the earlier heap; other jobs keep 896m); the gate is unchanged (UC1 peak <= 1,800 MiB, one-sided minima slope, lag median <= 3 s and p95 <= 5 s, UC2+UC4 peak <= 1,900, stack < 5.5 GiB without the producers and the monitor, 0 OOM, no restart); a Java OutOfMemoryError or GC overhead in a job log stops the session (checked every 30 s in `scripts/p7f.ps1`; none occurred). Run A with HiveServer2 is not repeated (not the live configuration): its slowdown cause stays unproven; the producer limit is the likely cause of its pause. Tests: 884 passed, 1 skipped (881 + 3 new in `tests/test_p7f_defaults.py`; the 7f test `tests/test_p7f_producer_memory.py`, not yet committed, lost its 512m assertion; no committed test was edited).
  - Run A3 (02:45-03:45, 40 stations, speed 1, full chain, producers 768m by default, UC1 driver heap 640m by default, no HiveServer2, 67.3 minutes script time, 66.2 minutes of cluster time): FAILS on the minima slope only. UC1 peak 1,603 MiB (limit 1,800; A2 1,826), minima of the 3-minute buckets over the last 18 minutes 1,407, 1,486, 1,417, 1,497, 1,500, 1,583 (+96 MiB per 10 minutes; one-sided limit +20; literal 20-minute slope +62; the last 15 minutes after the warm-up +130 MiB per 10 minutes; A2 +188),
    UC2+UC4 peak 1,819 MiB (limit 1,900), stack 5,545 MiB (limit 5,632, passes; 5,970 with the replay producers and the 7 MiB monitor), lag median 1.34 s, p95 2.37 s, maximum 4.37 s (n = 1,570), UC1 batch median 1,260 ms and p95 2,065 ms (2,707 batches), pause at the hour boundary 10.6 s at 902 s (646 rows after it; A2 13.5 s, B 13.3 s, 7e 37 s, run A 255 s), waveform producer peak 609 MiB (30.9 MiB the catalog producer; both inside 768m, over the old 512m).
    Heap: the committed heap per fifth of the run (maximum) 555, 510, 590, 590, 569 MiB of 640, the heap after GC (floor) 18, 108, 110, 110, 95 MiB (A2: 516-849 committed, 18-194 after GC); GC pauses 46.3 s in total over 8,670 collections (A2: 37.2 s, 6,503), no OutOfMemoryError and no GC overhead in any job log. The rise of the minima is therefore not heap: JVM anonymous memory (smallest value per 6 minutes) 942 MiB at 12 minutes, 984 at 30, 1,028 at 48 and 1,106 at 54 (A2: 1,079, 1,023, 1,319, 1,484; the same final jump in both runs); the Python workers 278 MiB and the RocksDB library 9.8 MiB are constant, JVM anonymous memory at the peak 1,202 MiB (A2 1,502). In 7e's 30-minute window the same code showed no rise; the rise is slow (about +14 MiB per 6 minutes of JVM anonymous memory between minute 12 and minute 48) with a step in the last sampled minutes.
    VM readings in A3: MemAvailable at least 2,000 MiB, swap at most 4 MiB, memory pressure (some and full avg10) at most 0.26, CPU pressure at most 0.12, I/O full at most 0.32, VM CPU 13 % and host CPU 18 % on average; no slow bucket.
    Measurement notes: (1) the container sampler stops after its default 3,600 s (`--max-seconds`), which starts 5 minutes before the replay (the lead), so the samples of A2 and A3 cover the first 55 of the 60 data minutes (the lag, batch and trigger numbers cover all 60); the last 5 minutes of memory, where the step occurs, were not sampled in either run. (2) A `tail -f` of the events file by the monitoring shell locked the file, so the session lines of A3 after 18:04:38 failed to write (51 write errors in the console file); the same lines were captured in the task output and the events file was rebuilt from that capture (22 lines, same text and time stamps; the partial file is kept as `out/p7f/g3-a-gate_events.partial_locked.txt`). The session itself ran to its end (exit 0, 0 OOM events, no service restart, `/seismic` listing identical, rules hash unchanged before and after).
  - Hypothesis (Docker VM memory pressure explains run A's slowdown): not supported or refuted by A2 and B, which had no slowdown and no pressure with HiveServer2 stopped and 1.6-2.2 GB available; run A had HiveServer2 and the metastore (about 1 GiB) on and the producers at 512m, two differences at once, and no VM readings, so the cause of its slowdown stays unproven.
  - **Run C** (2019-07-04, 40 stations, `--speed max`, scratch only: topics `p6.p7f-c-a.*`, `/spike/phase7/p7f-c-a`; code `900203b`; defaults of 7f revision 2 (producers 768m, UC1 driver heap 640m); VM sampler and UC1 guard (1,900 MiB) on in every stage; 0 OOM, no service restart, `/seismic` listing identical and no `seis.*` topics, rules hash unchanged; UC1 guard never fired):
    - Day, live (one session, 8.4 minutes script time, 7.4 cluster): 4,276,481 waveform messages and 2,450 catalog messages produced in 246 s; UC1 read them in 85 batches of about 50,000 rows (batch median 4,087 ms, p95 5,257 ms; 11,080 messages/s) and caught up 386 s after the start; the UC2+UC4 job read 55,698 messages (53,248 triggers, 89 batches) and finished with UC1; the whole live chain took 401 s. Peaks: UC1 1,744 MiB, UC2+UC4 1,423 MiB, waveform producer 630 MiB, Kafka 1,041, DataNode 630, NameNode 483; stack 5,242 MiB (5,552 with the producer container). VM: MemAvailable at least 2,357 MiB, swap at most 29 MiB, memory pressure at most 0.48, host CPU 22 % on average.
    - Day, bounded (8.9 minutes script time, 8.0 cluster): UC1 383 s (batch median 4,160 ms, p95 5,248 ms, 11,166 messages/s; peak 1,758 MiB), UC2+UC4 25 s (peak 1,023 MiB), `finalize_run` 12 s for each run; stack 3,405 MiB. VM: MemAvailable at least 4,002 MiB, no swap, no memory pressure.
    - UC3 over the full catalog feed (797,911 messages; 18.9 minutes script time): live backtest 633 s (peak 1,529 MiB), `finalize_run` 13 s, bounded backtest 381 s (peak 1,716 MiB); stack 3,176 MiB. VM: MemAvailable at least 3,943 MiB, no memory pressure.
    - Serve (HiveServer2 and the metastore started after the live runs, as the operating rule says), three passes. Pass 1 was stopped by hand during the export because of the `$hive` variable bug (below). Pass 2: export of the chain output 53 s (706 files), export of the UC3 output 502 s (4,439 small files, 42.5 MB); the five chain tables were created as external tables beside the contract tables in `spike` and `MSCK REPAIR TABLE` succeeded for each (3-4 s); `MSCK REPAIR TABLE` of the UC3 predictions (730 new daily partitions at once) FAILED with `RetryException: Maximum number of retry attempts 4 exhausted`, the failure of 5d, and the stage stopped (rule: on a failure stop and report).
      Pass 3 (decision of 2026-12-17: one more pass, a failed MSCK repeated exactly once, nothing else; `-SkipExport` used the complete exports of pass 2): the UC3 table already listed all 730 partitions before the MSCK (`SHOW PARTITIONS` before and after: 730 each), because the failed MSCK of pass 2 had registered them before it raised (as in 5d: the repeat is only a check), so the first MSCK of pass 3 succeeded and no repeat was needed; the RetryException is therefore a failure of the first MSCK after its work is done, not a missing registration. Hive counts equal the exports: UC3 predictions 408,800 rows for `p5-p7f-c-live-a` (the 408,800 forecasts and slot features of the reconcile), chain predictions 1,845, triggers 34,810, station health 57,560, candidate rows 5,375 (the candidate state rows; 1,845 final candidates in the reconcile), candidate transitions 5,375 for each of the live and bounded runs. Stage `hive registration and counts` 148 s; reconcile 10 s and 55 s, scorer 121 s and 27 s (the same results as in pass 2: the reconcile reports are byte-identical and the scorer reports equal in content).
      HiveServer2 raw cgroup at the end of the Hive work: current 1,311 MiB, peak 1,396 MiB, `memory.max` 1,536 MiB, `memory.events` max 0, oom 0, oom_kill 0 (5d: 36 `max` events during the first MSCK of 730 partitions); metastore current 887 MiB, peak 889 MiB of 1,024 MiB, all events 0. VM: MemAvailable at least 4,604 MiB, no swap, no memory pressure. Session: 0 OOM events, no restart, `/seismic` listing identical, rules hash unchanged.
    - Reconcile (`reconcile.py`, live against bounded; run in pass 3 as part of the stage): chain 0 differences (triggers 34,810, station health 57,560, candidates 1,845, matches 413, predictions 1,845, UC4 features 1,845, unscored 0; 9 s); UC3 0 differences (slot features 408,800, forecasts 408,800; 59 s).
    - Scorer on the live run `p6-p7f-c-live-a` (`--uc 1,2,4`, 2019-07-04): UC1 17,405 triggers, 10,316 picks, 3,817 matched, precision 0.219, recall 0.370, trigger minus pick 160 ms median and 1,481 ms p95; station health 57,560 rows, 0 duplicates, 0 chunks too late; UC2 1,845 candidates, discarded share 0.391, matched rate 0.377, 700 false candidates per day, catalog recall (M2.5, 100 km) 0.749, group matches agreeing with the official catalog 0.962, time to match 420 s median and 13,999 s p95; UC4 v1 1,845 predictions, MAE 0.728, 4 hits, 12 misses, 42 false alarms (scoring latency 3,145 ms median at max speed, not a real-time figure). Scorer on `p5-p7f-c-live-a` (`--uc 3`): 2018 n 204,400, Brier 0.01113, skill 0.288; 2019 n 204,400, Brier 0.01477, skill 0.262.
    - Harness findings of run C (fixed in the working tree at the time, committed in `0cb6172`): (1) the serve stage assigned the path of `hive.ps1` to `$hive`, which is the `-Hive` switch (PowerShell variable names are case-insensitive), so every Hive query would have logged `ok` without running; the first serve attempt was stopped by hand during the export (its partial exports are kept as `out/export/_aborted1-*`, its logs in `out/p7f/attempt1_serve_aborted/`), the variable was renamed to `$hiveClient`, a test was added (`tests/test_p7f_runc.py`, it flags the committed version), and the stage was run again from the start; (2) the MSCK `RetryException` above; (3) cosmetic: the abort message of a query names the query tag in place of the session tag (the function parameter `$tag` shadows `$Tag`; the parameter is `$qtag` now); (4) for pass 3: `-SkipExport` (use the exports of an earlier pass), a failed MSCK is repeated exactly once (`-RepeatOnce`, the only query that is), `SHOW PARTITIONS` before and after each MSCK, and the FAILED lines of the HiveServer2 log are saved on a failure (the client drops stderr); tests in `tests/test_p7f_runc.py`.
    - 7g estimate (Experiment 1, per day): live session 8.4 minutes plus bounded session 8.9 minutes = 17.3 minutes of script time, against the 7e estimate of 25-43 minutes, so the 2-day fallback is not triggered. A day adds about 1 minute for the export, 9 s for the reconcile and the scorer; the UC3 backtest is done once (18.9 minutes plus 502 s of export and 59 s of reconcile). Four days: about 69 minutes of chain sessions, about 12 minutes of exports, reconcile and scorer, plus about 29 minutes for UC3 and its export: about 2 hours of cluster time. Fourteen days (the original plan) would be about 5.5 hours. Only 2019-07-04 and 2019-07-06 are on disk for the 40 stations (488 MB and 614 MB); two more days (about 1.1 GB) have to be downloaded for four days. Decision of 2026-12-17: 7g runs four days, 2019-07-04 to 2019-07-07 (the M6.4 day, the day between, the M7.1 day and the day after; 07-06 and its neighbours have more candidates than 07-04, so the UC2+UC4 part will take longer than the 25 s measured here); the data of 2019-07-05 and 2019-07-07 for the 40 stations have to be downloaded first (about 1.1 GB, with a manifest and an ObsPy validation as for 07-04 in 7e).
    - 7g preparation items: (a) register large partition sets in batches (`hive.msck.repair.batch.size` or explicit `ALTER TABLE ... ADD PARTITION` batches) so that 7g does not depend on a failed first MSCK; the UC3 predictions of 7g have 730 daily partitions; (b) the UC3 export is the slow part of the serve stage (502 s for 4,439 small files): export it once; (c) the UC1 minima slope of A3 stays a documented deviation, A3's settings are the live defaults.
    - For the interpretation in Phase 7l: at 40 stations on 2019-07-04 the scorer gives UC1 precision 0.219 (recall 0.370) and UC4 MAE 0.728 (4 hits, 12 misses, 42 false alarms) for the live run; these are the day-scale 40-station figures of the live run (scorer window 2019-07-04, one day).
  - **7g preparation (2026-12-17, no `/seismic` write; the run itself, Part 2, needs its own go):**
    - Data: the 40 stations of 2019-07-05 and 2019-07-07 (80 files, 1,024.8 MB of the 1.5 GB limit, checked on the Content-Length of every file before the first byte; same public SCEDC bucket, same folder `data/waveforms`; 8 parallel curl streams because one connection gave 0.06-0.17 MB/s that evening). All 80 open in ObsPy in the replay image (0 not ok), SHA-256 manifest `data/p7g_manifest.json` (not committed); all 160 station-days of the four days (07-04 to 07-07) are on disk. Script `scripts/p7g-data.ps1` (+ `scripts/p7g_validate.py`).
    - Batched registration (decision: `hive.msck.repair.batch.size`, 100 partitions a batch, set in the session before `MSCK REPAIR TABLE`; no explicit `ADD PARTITION` batches, which need the partition list from HDFS first). A failed MSCK is never repeated: the registered count of `SHOW PARTITIONS` is compared with the expected count (the partition folders that hold a data file in the export of the same HDFS tree); equal = accepted and the late error recorded, different = stop (`scripts/p7g_hive.py`, unit tests for the statements, the batches, the expected count, the count and the verdict). Checked against the 7f results: the expected counts equal the Hive counts of Run C (730 for UC3, 1 for each chain table).
    - Harness `scripts/p7g.ps1` (kinds `day`, `uc3`, `serve`, `smoke`; the guards of 7f are dot-sourced, not copied): one session per day (live at `--speed max`, then bounded, `finalize_run` of both; run ids `p7-exp1-<MMDD>-live` / `-bounded`, into `/seismic`, checkpoints and staging below `/spike/phase7/p7g-<tag>`), one UC3 session (`p7-exp1-uc3-live` / `-bounded`), one serve session (export of `/seismic` once, HiveServer2 started after the live work, registration in batches, Hive counts per run id against the export, raw cgroup files, `reconcile.py` per day and for UC3, the scorer per run id on per-day subsets of the export (`scripts/p7g_subset.py`, hard links; the scorer on the subset equals the scorer on the whole export in the smoke)). `/seismic` is listed before and after every session and diffed (`scripts/p7g_listing_diff.py`): nothing removed, no file changed (size, time, HDFS checksum), every new file named `part-p7-exp1-...`; the listing after one session must equal the listing before the next, and the first listing is compared with the last at the end. An abort lists what was written and marks it aborted.
    - Smoke (tag `s1`, scratch only: topics `p6.p7g-smks1-0706.*`, `/spike/phase7/p7g-smoke-s1`, scratch Hive tables, run ids `p7-smk-*`; 2019-07-06 03:17-03:22, 14,850 waveform and 423 catalog messages; UC3 live over the first 20,000 offsets): passed, exit 0, 0 OOM, no restart, `/seismic` listing identical, no `seis.*` topic, rules hash unchanged. Day 195 s (live chain 69 s, bounded UC1 29 s and UC2+UC4 27 s, two finalize runs 18 s each), UC3 57 s, Hive registration and counts 677 s (about 60 queries, each in its own client container), reconcile 6 s (0 differences), scorer 10-13 s a run id. Hive counts equal the export for every table and run id. The registration of the 730-partition UC3 table of Run C in batches of 100 succeeded on the first MSCK (expected 730, registered 730). **Cluster time of the smoke 18.8 minutes, above the 10 minutes asked** (the Hive client container per query, the two listings with checksums and the cluster start and stop make up most of it; the real day sessions have none of the Hive part). The smoke's events file lost most lines because a `tail -f` of it held the file (the console file has them all); read-only checks against the real contract tables (`default.*`, 9 tables) found every registered partition count equal to the folders of the export of `/seismic` after Phase 6e.
    - One bug of the smoke, fixed: a one-element run-id list of UC3 collapsed to a string, so the UC3 live run id was not part of the Hive count of the predictions table (the count of the other 7 tables and of `experiment_runs` was complete).
  - **7g, first start of Experiment 1 ABORTED (2026-12-17, tag a; 7g revision of the same day):** day 1 (2019-07-04, `ae9c78b`, run ids `p7-exp1-0704-live` / `p7-exp1-0704-bounded`): the live chain ran through (producers 268 s, UC1 caught up at 374 s, 86 batches, UC1 peak 1,781 MiB, UC2+UC4 peak 1,481 MiB, live chain 388 s, stack peak 5,248 MiB); the bounded UC1 of the same session was stopped by the UC1 memory guard at 1,907.7 MiB (limit 1,900; container limit 2,048) after 59 of 86 batches (2,949,549 of 4,276,481 messages), memory still rising; no OutOfMemoryError, no OOM event, no restart. **Both run ids are ABORTED, not evidence.** The 636 files they wrote to `/seismic` (live: 86 files in each of triggers, candidates, station_health, predictions, candidate_transitions, uc4_features and 2 segment files; bounded: 59 files each in `bounded/triggers_avro` and `bounded/station_health_avro`; no `experiment_runs` row) stay where they are (append-only; the listing diff before against the abort: 0 removed, 0 changed, 0 foreign, all new files named `part-p7-exp1-0704-*`), as with 6e M6.4 tag a. They are not exported, registered, reconciled or scored. The rerun uses the run ids `p7-exp1b-<MMDD>-live` / `-bounded` (`-RunPrefix`) and scratch topics `p6.p7g-b-*`. The guard (1,900 MiB), the UC1 heap (640m), the container limit (2,048 MiB) and the stage order stay unchanged unless a diagnostic step below is accepted.
  - **7g revision, step 1, diagnostic D1 (2026-12-17, tag b, scratch only: topic `p6.p7g-b-0704.*`, `/spike/phase7/p7g-b/diag-d1`; `ae9c78b` with the uncommitted diagnostic stage `-Kind diag` of `scripts/p7g.ps1`; 10.8 minutes of cluster time):** bounded UC1 ALONE in a fresh container, 2019-07-04, 40 stations (4,276,481 messages as in Run C), defaults of the code (maxOffsetsPerTrigger 50,000 from the rule file, heap 640m, 4 state partitions, MALLOC_ARENA_MAX=2): 86 batches of 49,992 rows (median; first 27,137), batch median 4,079 ms (p95 5,298), peak 1,758.2 MiB (the same figure as Run C bounded, 1,758.2; the aborted run reached 1,907.7), guard never fired, 0 OOM events, no restart, no OutOfMemoryError, `/seismic` listing identical (4,559 files before and after, checksums equal), no `seis.*` topic, rules hash unchanged; VM: MemAvailable at least 4,044 MiB, no swap, memory pressure at most 0.12. Rows against Run C bounded for the UC1 tables (run id and wall-clock columns left out): triggers 34,810 = 34,810 and station health 57,560 = 57,560, row-identical. D2 (bounded-only `maxOffsetsPerTrigger` halved) was not needed: D1 is below 1,800 MiB, and no job code was changed. The NMT summary was not taken (the probe is skipped above 1,800 MiB of `memory.current`, which counts the tmpfs; it was above at batches 20, 45 and 70); the container sampler, the GC log and the per-process sizes were recorded.
    - Where the difference to the aborted run lies, by batch (docker-stats MiB / anon MiB, from `memory.stat`; anon = JVM heap and native memory): at batch 58 Run C 1,418 / 1,336, D1 1,758 / 1,333, aborted 1,904 / 1,377; at the end of the run anon is 1,429 (Run C) and 1,385 (D1). The JVM does not explain it. The rest is the tmpfs `/tmp/spark-local/blockmgr-*` (Spark's block and shuffle files, which live in the container's memory): D1 and Run C hold at most 295 and 317 MiB and fall back repeatedly (D1 283 to 55 MiB), the aborted run grew without a fall to 477 MiB. Spark's cleaner deletes these files only after the driver's garbage collector has dropped the objects that own them; D1 and Run C had 334 mixed G1 collections and 12.3 / 12.8 collections a batch, the aborted run 22 mixed collections and 9.0 a batch. Verdict: the mechanism is located (tmpfs files that are cleaned late), the reason why that run's collector behaved differently is **unexplained**: the aborted run is one sample, and it differs from D1 and Run C in two ways at once, it ran after the live run in the same session and wrote to `/seismic`; D1 and Run C ran alone and wrote to scratch. D1 shows that the code and its defaults do not make the bounded UC1 exceed 1,800 MiB by themselves.
    - **Decision after D1 (2026-12-17, accepted):** D1 accepted. Cause: Spark's block manager files (`/tmp/spark-local/blockmgr-*`, which live in the container's tmpfs and so in its 2,048 MiB) were not released while G1 ran few mixed collections (22 against 334); why that run's collector behaved differently is unexplained, and it is one sample. Decision: Experiment 1 runs with split sessions, each day a live session and then a bounded session of its own (`-Kind live` and `-Kind bounded` of `scripts/p7g.ps1` replace `-Kind day`; the bounded session starts only when the live session of the day has finished, its experiment_runs row is in `/seismic` and its topics are as the live session left them; each session lists `/seismic` before and after and diffs the two). Guard (1,900 MiB), UC1 heap (640m), container limit (2,048 MiB) and the output root `/seismic` stay unchanged. Every UC1 stage reports its UC1 and UC2+UC4 peaks, the stack peak, the largest tmpfs block-file size and the number of mixed G1 pauses (`scripts/p7g_session_stats.py`). Estimate: a day about 21 minutes (live session about 10, bounded session about 11.5), 4 days about 86 minutes, UC3 about 21, serve about 30: about 2.3 hours of cluster time. The rerun uses the run ids `p7-exp1b-<MMDD>-live` / `-bounded` (`-RunPrefix p7-exp1b-`, tag `b`); the aborted `p7-exp1-0704-*` files stay in `/seismic` and are not evidence.
  - **7g Experiment 1 with split sessions (2026-12-17 to 2026-12-18, code `0d1f4a4`, tag c, run ids `p7-exp1b-<MMDD>-live` / `-bounded`):** days 2019-07-04, 07-05 and 07-06 ran through, live and bounded, 6 sessions with exit 0, 49 minutes of cluster time, 0 OOM, no restart, every session's `/seismic` listing diff with 0 removed, 0 changed, 0 foreign files (UC1 peak live / bounded, MiB: 07-04 1,842 / 1,807, 07-05 1,757 / 1,611, 07-06 1,660 / 1,762; the guard never fired; largest tmpfs block-file size 274-402 MiB; mixed G1 pauses 150-388). **`p7-exp1b-0707-live` ABORTED, not evidence** (live session of 07-07): UC1 died with `java.io.IOException: No space left on device` in a shuffle write after 46 of 86 batches (2,299,736 of 4,245,808 messages): `/tmp` of the Spark container is a tmpfs of 512 MiB (`size=512m` in `docker/compose.override.yml`), its block files (`/tmp/spark-local/blockmgr-*`) had grown to 479 MiB and `/tmp` held 510 MiB, with only 14 mixed G1 pauses in the 46 batches (the guard did not fire: 1,839 MiB; no Java memory error, no OOM event, no restart). Its 281 files stay in `/seismic` (append-only; live: 46 files in each of candidates, predictions, station_health, triggers, candidate_transitions and uc4_features, 4 uc4_unscored, 1 segment file; no `experiment_runs` row; listing diff 0 removed, 0 changed, 0 foreign). The first start of the sequence under tag b was refused by the harness before it wrote anything (tag b was used by the D1 diagnostic: its replay log existed); tag c was used instead.
    - **Decision after the abort (2026-12-18, revision 2):** no change of the tmpfs cap or the container limit. Root cause fix: UC1 sets `spark.cleaner.periodicGC.interval` to 1 minute by default (live and bounded; Spark's default is 30 minutes, which never fires in a session of about 9 minutes), so that the ContextCleaner releases the block files regularly; `--cleaner-periodic-gc-interval 30min` is the way back (new test `tests/test_p7g_cleaner.py`; no existing test edited). The setting changes no output row, so the days 07-04 to 07-06 (`p7-exp1b-*`) stay valid. Step 1 proves it in scratch (bounded UC1 of 07-07 into `/spike`: tmpfs block files at most 350 MiB and falling back every few minutes, UC1 peak at most 1,800 MiB, guard never fires); only then step 2: live and bounded 07-07 as `p7-exp1c-0707-live` / `-bounded`, UC3 over the full period, serve. If step 1 fails, Experiment 1 is 3 days (07-04 to 07-06).
    - **7g revision 2, step 1 (scratch proof, tag d, 2026-12-18; bounded UC1 of 07-07 alone into `/spike` from the complete topic `p6.p7g-c-0707.waveform.chunks`, 4,245,808 messages, with the 1-minute periodic GC; 7.9 minutes of cluster time):** accepted. UC1 peak 1,784.8 MiB (limit 1,800), largest tmpfs block-file size 282 MiB (limit 350; it fell by 50 MiB or more at 21:41:31, 21:43:59 and 21:45:07, and by 30 MiB or more also at 21:40:19, so at least every 2.5 minutes), 6 periodic collections (`Pause Full (System.gc())` at 65, 125, 185, 245, 305 and 365 s of the JVM), 359 mixed pauses, 85 batches, guard never fired, 0 OOM events, no restart, `/seismic` listing identical; no earlier scratch run of 07-07 exists, so the row counts are reported: triggers 74,216 and station health 57,560 (the reconcile of live against bounded in step 2 covers the equality).
    - **7g revision 2, step 2 (tag d; run ids `p7-exp1c-0707-live` / `-bounded`, `p7-exp1c-uc3-live` / `-bounded`; code `0d1f4a4` plus the uncommitted periodic GC default):** all four sessions exit 0, 0 OOM events, no restart, every `/seismic` listing diff with 0 removed, 0 changed, 0 foreign files. Live 07-07 28.1 minutes of cluster time (producers 1,188 s: the host was busy, mean host CPU 50% against 27% on 07-06; UC1 peak 1,560 MiB, block files at most 218 MiB, 314 mixed pauses, 22 periodic collections, UC2+UC4 peak 1,533 MiB, stack 4,835 MiB), bounded 07-07 17.1 minutes (UC1 818 s, peak 1,653 MiB, block files at most 345 MiB, 388 mixed pauses, 13 periodic collections, UC2+UC4 1,268 MiB, stack 3,338 MiB), UC3 22.1 minutes (live 730 s, bounded 473 s, container peak 1,842 MiB (the UC1 memory guard watches the UC1 container only), stack 3,376 MiB), serve 134.8 minutes: export of `/seismic` 1,115 s, Hive registration in batches of 100 and counts 393 s (every partition count equal to the export: 4 for each partitioned table, 734 for the predictions table; every Hive count per run id equal to the export, 10 run ids in `experiment_runs`), reconcile 11-19 s a day and 124 s for UC3 (0 differences everywhere), the course scorer 341-1,033 s a chain run id (the scorer ran at 3 to 8 times the 7f time on the busy host) and 58-59 s for UC3. This session was above the 40 minutes planned (scoring: 6,000 s). HiveServer2 raw cgroup: current 1,345 MiB, peak 1,431 of 1,536 MiB, 0 `max` events; metastore peak 879 of 1,024 MiB; all oom counters 0. `/seismic` over the whole experiment (first listing before `p7-exp1b-0704-live` against the last): 8,317 new files, 1,492 new folders, nothing removed, nothing changed (size, time, HDFS checksum). Results of the four days (live equals bounded in every day, scorer fields without latency): triggers 34,810 / 67,486 / 84,831 / 74,216, candidates 1,845 / 3,200 / 4,112 / 3,817, matches 413 / 1,487 / 2,083 / 1,227, UC1 precision 0.219 / 0.385 / 0.252 / 0.219 and recall 0.370 / 0.327 / 0.425 / 0.508, UC2 catalog recall (M2.5, 100 km) 0.749 / 0.917 / 0.715 / 0.974, UC4 MAE 0.728 / 1.197 / 0.675 / 0.753 (hits 4 / 1 / 24 / 1), UC3 Brier skill 0.288 (2018) and 0.262 (2019), n = 204,400 each, live equals bounded.
    - **7g DONE (2026-12-18):** Experiment 1, 4 days 2019-07-04 to 2019-07-07, run ids `p7-exp1b-0704` to `p7-exp1b-0706` and `p7-exp1c-0707` (live and bounded each), plus `p7-exp1c-uc3-live` / `-bounded`: reconcile 0 differences per day and for UC3, scorer live equals bounded, Hive counts equal the exports, `experiment_runs` has 10 rows.
    - **Aborted, not evidence:** `p7-exp1-0704-live` / `-bounded` and `p7-exp1b-0707-live` (their files stay in `/seismic`, append-only).
    - **UC1 default `spark.cleaner.periodicGC.interval=1min`** (way back: `--cleaner-periodic-gc-interval 30min`). Evidence: 3 sessions with the setting, tmpfs block files at most 218-345 MiB (limit 350 MiB; the failed session had 479 MiB). Limited sample.
    - **Session cap rule:** the 40-minute cap applies to the cluster stages; host-side scorer time is excluded (the serve session of 7g ran 134.8 minutes, 6,000 s of it scoring).
    - **Open for 7h preparation:** extend the memory guard (1,900 MiB) to the UC3 container (UC3 peaked at 1,842 MiB); log the host CPU at the start of every session (07-07 live ran at 50% host CPU, cause unknown).
    - **7h step 0 (harness only, 2026-12-18):** both open items are done: the memory guard (1,900 MiB) watches the UC3 container as well as the UC1 container in every wait (`scripts/p7f-guard.ps1`, `scripts/p7g.ps1`, `scripts/p7h.ps1`), and the host CPU (Windows total and the 5 busiest processes) goes into the session log at the start and every 60 s. The top 5 omit the Docker VM itself (`vmmemWSL` is a protected process whose CPU time cannot be read), so the total is the figure to read; the VM sampler adds the host CPU every 5 s. One addition beyond the two items: `SPARK_LOCAL_CORES` in `scripts/spark-submit.ps1` (an integer, default 2 as before) sets `local[N]`; it is what Experiment 5 varies and changes no default.
  - **Phase 7h results (Experiment 5, performance; 2026-12-18; code `39888da` plus the uncommitted 7h harness; scratch only: topics `p6.p7h-a.*`, `p5.catalog-d1.feed` read only, output below `/spike/phase7/p7h-a` and `-c`; nothing written to `/seismic` or a `seis.*` topic; `docs/results/p7h-performance.json`, `docs/figures/p7h/*.png`, `scripts/p7h.ps1`, `scripts/p7h_report.py`):**
    - Matrix (fixed before the first run): data = one 40-station hour 2019-07-06 02:45-03:45 (178,200 waveform messages on 12 partitions, 681 catalog messages), produced once at `--speed max` (28 s); UC1 on `local[1]`, `local[2]` and `local[4]`, each in two forms: live query drained over the filled topic (Avro files, 1 s trigger; this is the baseline form) and bounded query (Parquet files); 3 repeats per cell in a rotated order (session `a`: repeats 1 and 2, session `b`: repeat 3 on the same topic), one unmeasured warm-up run first; the bounded UC2+UC4 job on the triggers after the Parquet run of repeat 1 at each setting; UC3 backtest over the whole catalog feed (797,911 messages): live (Avro) at `local[1]` only (the baseline) and bounded (Parquet) at 1, 2 and 4, one run each. Format: HDFS bytes of the four days of Experiment 1 from the `/seismic` listing, one aggregate query per table on the Avro and the Parquet table in Hive (median of 3 after a warm-up, with `SELECT 1` as the fixed cost of a client call), and a library-level write and read (fastavro, pyarrow) of the 84,831 trigger rows of 2019-07-06. Estimate made before the first run 1.4-1.7 hours of cluster time (under the 2-hour limit); measured 13.2 + 6.5 + 32.9 + 39.5 + 6.4 = 98.5 minutes (sessions a to e), each exit 0, 0 OOM events, no service restart, `/seismic` listing identical, rules hash unchanged, memory guards (UC1 and UC3) never fired.
    - UC1, per setting (3 repeats; wall = start of the container to its exit, includes about 25 s of JVM, Spark and Python start-up; msg/s over the span = messages over the first batch start to the last batch end; only 4 batches an hour, so batch p95 is the slowest batch): `local[1]` wall 46-50 s, 3,550-3,890 msg/s of wall time, 4,630-5,120 over the span, batch median 6.3-7.7 s, UC1 container peak 993-1,107 MiB; `local[2]` wall 35-40 s, 4,420-5,050 and 6,140-7,310, median 3.8-5.2 s, peak 1,135-1,276 MiB; `local[4]` wall 33-41 s, 4,400-5,320 and 7,250-8,280, median 3.7-4.2 s, peak 1,362-1,506 MiB; stack peak 2.4-3.3 GiB; host CPU mean 17-36 %. Avro and Parquet differ by less than the spread between repeats at every setting (end-to-end the format is not visible). Reading (means of the six runs of a setting): from 1 to 2 threads +26 % messages per second of wall time (+35 % over the span); from 2 to 4 threads +6 % (+13 % over the span), inside the repeat spread of the wall time; the fixed start-up of a job hides most of the gain at this size (one hour is 4 batches). UC2+UC4 on the same triggers: 25.3, 21.6, 22.3 s (container peak 895, 861, 797 MiB). UC3 (single run per cell, so no spread): bounded 545 s (`local[1]`), 634 s (`local[2]`), 468 s (`local[4]`), live 738 s (`local[1]`); container peak 1,624-1,695 MiB (below the 1,900 MiB guard; 7g peaked at 1,842); the 7f and 7g bounded backtests of the same feed at `local[2]` took 381 s and 473 s, so run-to-run variation on this host is as large as the differences between the settings and no effect of the thread count is shown for UC3.
    - Row equality against the parallelism-1 Avro baseline (run id and wall-clock columns left out): 22 of 22 comparisons equal (UC1 `triggers_avro` 3,139 and `station_health_avro` 2,360 rows in all 17 other UC1 runs; the UC2+UC4 tables of the runs at `local[2]` and `local[4]` against `local[1]`: candidates 514, transitions 514, predictions 149, features 149, unscored 0; UC3 slot features and forecasts 408,800 each, bounded at 1, 2 and 4 against live at 1: 0 differences). The first comparison of the UC2+UC4 runs was flagged unequal by the report script only because the legitimately empty table `uc4_unscored` failed its "has rows" test (script fixed, test added; the data were equal).
    - Output formats (same rows, live Avro deflate against bounded Parquet snappy, four days, from the listing after the serve session): triggers 6.13 MB Avro and 11.50 MB Parquet (23.4 and 44.0 bytes a row, 261,343 rows), station health 1.12 and 1.68 MB, candidates 1.23 and 1.04 MB, predictions (UC4 and UC3 together) 10.64 and 12.70 MB; Parquet is larger for three of four tables because the bounded tables carry the TIMESTAMP twin columns and a Parquet footer per micro-batch file (342 files each), which Avro does not. Hive, one aggregate per table over the four days, median of 3 (client call alone 3.52 s): triggers 13.35 s Avro, 7.71 s Parquet; station health 12.88 and 8.80 s; candidates 10.94 and 6.38 s: the Parquet table answers faster by 4.1-5.8 s, 1.8-2.6 times faster net of the client call (9.8 against 4.2 s, 9.4 against 5.3, 7.4 against 2.9); both tables are scanned whole (their folders also hold the files of aborted runs). Library-level (84,831 trigger rows, 3 runs): fastavro writes in 0.85 s and reads in 0.51 s, pyarrow writes in 0.07 s and reads in 0.01 s (the Parquet read is a column read in memory; this measures the Python libraries, not Spark's writer); the files were 2.04 MB Avro and 2.81 MB Parquet. No isolated write time of Spark's own writers was measured: end to end UC1 batches show no difference between the two forms.
    - Deviations: (1) `SPARK_LOCAL_CORES` was added to `scripts/spark-submit.ps1` (see step 0); (2) UC3 live only at `local[1]`, one run per UC3 cell (the plan as fixed before the run; UC3 live at 2 and 4 would have taken about 22 more minutes); (3) the format session used HiveServer2 read only on the tables registered in 7g; (4) the export at the end of each session is a blocking call without the wait guards (the UC3 sessions spent 10 and 20 minutes in it: session d 39.5 minutes, just inside the 40-minute cap); (5) host CPU at the start of the sessions 32, 78, 35, 41 and 31 % (mean during the runs 14-36 %), cause not identified; (6) the matrix at one hour is short (4 batches, start-up 25 s of 35-50 s), a longer slice (for example the 4 hours of 7e, 15 batches) would resolve 2 against 4 threads better and was not run.
    - **7h DONE (2026-12-18):** Experiment 5, all 22 row comparisons equal. UC1 1 to 2 threads +26 % msg/s (wall), 2 to 4 within the repeat spread (about 25 s of JVM and Spark start-up dominate a 4-batch hour); UC3 no thread effect shown (single runs, run-to-run spread as large as the differences); Avro against Parquet no pipeline difference; Parquet larger on disk for 3 of 4 tables, Hive read 1.8-2.6 times faster net of the 3.52 s client cost; write time only through a Python-library stand-in (not the Spark writers).
    - **Accepted deviations (7h):** UC3 live at `local[2]` and `local[4]` cut, one run per UC3 cell; the matrix was not sent as a separate message before the run (estimate below 2 hours); the 4-hour slice was not run.
    - **Open for 7i preparation:** the end-of-session export must run under the wait guards (power watchdog, memory guards, OOM scan); host CPU at the start of the sessions was 31-78 %, cause unknown (`vmmemWSL` is unreadable, read the total).
  - **Phase 7j results (Experiment 2, late-data sensitivity, 2026-12-18; code `7ad9e2d` plus the 7j harness; the scripts, results and figures of this experiment are named p7i* (`scripts/p7i.ps1`, `scripts/p7i-matrix.ps1`, `scripts/p7i_report.py`, `docs/results/p7i-late-data.json`, `docs/figures/p7i/`, `tests/test_p7i_*.py`) and belong to Experiment 2, they are not renamed); scratch only: topics `p6.p7i-<tag>.<cell>.*`, output below `/spike/phase7/p7i-<tag>`, nothing written to `/seismic` or a `seis.*` topic:**
    - Step 0 (harness only, done in the run of Experiment 2): the export at the end of a session runs as a child process under the wait guards (`Export-Guarded` in `scripts/p7f-guard.ps1`, used by `p7g.ps1`, `p7h.ps1`, `p7i.ps1`): power watchdog, UC1 and UC3 memory guards, OOM scan and host CPU log stay active; `tests/test_p7i_harness.py`. This closes the open item "end-of-session export under the wait guards" (listed above for 7i preparation).
    - Matrix (written before the first run): slice = the M7.1 hour 2019-07-06 02:45-03:45, 40 stations (178,200 waveform messages, 681 catalog messages), replayed at speed 20 (3 minutes of data, a 150 s idle lead in which UC1 and the UC2+UC4 job must be streaming); cells jitter 0 and 5 s (the reference producer's `--jitter`, seed 0) times L = 1 s and 5 s (`--lateness-ms`, none passed for 1 s); the live chain per cell (UC1 with `--uc4-features` and the UC2+UC4 job, 1 s triggers, `finalize_run`); 2 repeats per cell (repeat 2 in reversed order); metrics: chunks and late chunks (station health and the `late_chunks` side table), triggers, candidates, the course scorer (UC1 precision and recall, UC2 catalog recall, UC4 MAE) on repeat 1, UC1 lag (chunk end at the replay speed to ready), UC1 and UC2+UC4 container peaks, stack peak, host CPU. Deviation from the deliverable text: the plan says one day; a day at speed 20 is 72 minutes a cell, 4.8 hours for four cells (over the 2-hour limit), so the slice is one hour, the hour that 7e to 7h measured and that has v1 rows for the equality check. Estimate before the run 1.0-1.5 hours of cluster time (4 sessions of about 17 minutes); measured 17 + 15.1 + 15 + 15.5 = 62.6 minutes, each session exit 0, 0 OOM events, no service restart, `/seismic` listing identical, rules hash unchanged, guards never fired. Speed 20 was stable (lag median 2.1-2.6 s, per-third medians falling or flat, UC1 peak at most 1,296 MiB), so no fall-back to a lower speed.
    - Baseline equality: jitter 0, L 1 s equals the 7h rows of the same slice (UC1 `triggers_avro` 3,139 and `station_health_avro` 2,360 rows against the 7h live run `avro1r1`; candidates 514, transitions 514, predictions 149, features 149, unscored 0 against the 7h chain run `parquet1r1-uc4`; run id and wall-clock columns left out). The `features` map column is a dict in Avro and a list of pairs in Parquet; the first comparison flagged the 149 predictions unequal for that representation only, the comparison now reads both as dicts as `reconcile.py` does (test added), and the rows are equal. The four repeat-2 cells equal their repeat-1 rows in every UC1 and UC2+UC4 table.
    - Results (repeat 1; late share = too-late chunks over accepted plus too-late chunks):
      j0 L1: 0 late chunks; triggers 1,571 ON / 1,568 OFF; 149 candidates; 149 predictions; UC1 precision 0.228, recall 0.330; UC2 catalog recall 0.561; UC4 MAE 0.683 (16 hits, 24 misses, 38 false alarms); lag median 2.06 s (repeat 2: 2.36), p95 4.46 (8.22), max 13.7 (18.2); UC1 peak 1,256 MiB (1,296), UC2+UC4 1,369, stack 4,518 (4,088).
      j0 L5: 0 late chunks; triggers 1,570 ON / 1,560 OFF; 149 candidates; 148 predictions; same UC1, UC2 and UC4 scores (MAE 0.683); lag median 2.13 (2.61), p95 6.61 (10.95), max 16.6 (21.0); UC1 peak 1,154 (1,294), UC2+UC4 1,319, stack 4,338 (4,067).
      j5 L1: **42,470 late chunks, 31.5 % of 134,966 chunks (45.9 % of the 92,496 accepted)**; triggers 71 ON / 52 OFF (1,571 / 1,568 in the baseline); **0 candidates**, 0 predictions; UC1 precision 0.141 and recall 0.109 (0.228 and 0.330); UC2 catalog recall 0 (0.561); UC4 no prediction, no MAE; lag median 2.50 s (2.29) over only 57 features (1,570), p95 6.75 (8.39); UC1 peak 1,208 (1,215), UC2+UC4 1,262, stack 4,170 (4,198).
      j5 L5: 0 late chunks; triggers, candidates, predictions, UC1, UC2 and UC4 scores and rows equal to the baseline in every table except `station_health_avro`, whose `mean_delay_ms` is 1,994 ms on average (0 at jitter 0) in all 2,360 rows; lag median 2.09 s (2.55), p95 5.44 (7.54), max 15.4 (17.5); UC1 peak 1,241 (1,123), UC2+UC4 1,272, stack 4,200 (4,060).
    - Reading: the jitter of 5 s makes chunks arrive up to 5 s (event time) out of order; with L = 1 s a third of the chunks arrive behind the reorder buffer and are dropped and counted (`late_chunks`, `chunks_too_late`), which removes 95 % of the triggers and with them every candidate, prediction and catalog match (the 3-station association needs triggers that the dropped chunks would have made), so the results change because of late data against a too small L. With L = 5 s, which covers the whole jitter, no chunk is late and the output equals the no-jitter baseline (only the measured arrival delay differs). At jitter 0 there are no late chunks for either L; the 9 triggers (and 1 candidate, 1 prediction) that L = 5 s lacks against L = 1 s lie 2.6-5.5 s (prediction 10.1 s) before the end of the slice: the reorder buffer holds the last L seconds back when the stream ends (an end-of-stream effect of L, not late data). At speed 20, 5 s of event time are 0.25 s of wall time, so L and the jitter cost almost no lag here: the lag medians (2.06-2.61 s) and p95 (4.5-10.9 s) differ between the two repeats of a cell as much as between cells (the p95 and maximum come from the producer's pause at the 03:00 hour boundary, 13-21 s of wall time at max); the lag cost of L would show at speed 1 (5 s of event time are 5 s of wall time) and was not measured.
    - Deviations and flags: (1) one hour, not one day (above); (2) speed 20 and not real time, so the lag figures are not the real-time latency of 6e/7f; (3) host CPU at the start of the sessions 95, 79, 51 and 49 % (mean during the cells 19.5-25.4 %), cause unknown; (4) only repeat 1 of each cell was scored (the repeat-2 rows equal repeat 1, so the scores are the same); (5) the lead of 150 s was longer than needed (jobs were streaming 130 s before the replay).
    - **Experiment 2 DONE (2026-12-18):** 2019-07-06 02:45-03:45, 40 stations, speed 20, jitter 0 and 5 s times L 1 s and 5 s, 2 repeats (repeat 2 row-identical, repeat 1 scored). Baseline jitter 0 / L 1 s equals the 7h rows. Jitter 5 s / L 1 s: 31.5 % of the chunks too late, about 95 % of the triggers lost, 0 candidates. Jitter 5 s / L 5 s equals the baseline (only `mean_delay_ms` differs). Jitter 0 / L 5 s lacks 9 end-of-stream triggers (the buffer holds the last L seconds back), not late data. The lag cost of L is not visible at speed 20.
    - **Accepted deviations (Experiment 2):** one hour instead of one day (4.8 hours at speed 20, over the 2-hour cap); speed 20 (the lag is not comparable with the real-time 6e/7f figures); host CPU at the start of the sessions 49-95 %, cause unknown.
    - **7i DONE (2026-12-18):** Experiment 4 fault tolerance, 2019-07-06 02:45-03:45, 40 st, speed 20, j0 L1 baseline; 9 planned cases + uc1killcommit rerun; all 12 runs row-equal to reference in 9 tables, reconcile 0; kill -9 -> first output 26-29 s, restart -> caught up 31-44 s; graceful stop takes 12 s (UC1) / 36 s (UC2+UC4). Guarantee: exactly-once in all tables, at-least-once on the trigger topic (repeats 5 in uc1killfile, 137 in uc1killcommit; nothing missing vs the uninterrupted run). Verification by HDFS exports + course reconcile tool (as 1b/3d/6b), no Hive query. Scripts, results and figures: `scripts/p7x4.ps1`, `scripts/p7x4-matrix.ps1`, `scripts/p7x4_report.py`, `docs/results/p7x4-fault-tolerance.json`, `docs/figures/p7x4/`, `tests/test_p7x4_*.py`; scratch only (`p7x4-*` run ids, `p6.p7x4-*` topics, `/spike`), nothing in `/seismic`.
    - **Deviations (7i):** session a aborted (log redirect delay, not evidence); 2 missed kills in session b kept as uninterrupted controls; uc1killcommit (d) missed, (e) hit; uc1kill9r2 is a repeat run with rows equal, stage not proven (the killed batch held no burst trigger), not rerun (the UC1 kill -9 stage is proven by uc1kill9 (c)); cluster time ~110 min (est. 81-100).
    - **7k DONE (2026-12-18):** Experiment 3, 2019-07-06, 40 st, reprocessing of `p6.p7g-c-0706.*` vs baseline `p7-exp1b-0706-live`. Rules v2 (ON 3.5): UC1 P/R 0.252/0.425 -> 0.237/0.449, UC2 recall 0.715 -> 0.744, false cand/day 1,344 -> 1,610. `eew_magnitude` v2 (stretch s=1.75 chosen on 2018 balanced MAE, no 2019 use): M7.1 4.76 -> 6.09, hits 21 -> 40, but bins <4 overestimated ~+0.4, false alarms 105 -> 454, MAE 0.686 -> 0.713. Not adopted; defaults stay v1 (rules v1 + `eew_magnitude` v1); no further v2 tuning. Lesson: 2018 validation (matched events only) could not see false-alarm cost.
    - **7k method (accepted 2026-12-18):** reprocessing from the earliest offset of the baseline topics (input byte-identical, station health equal) is the Kappa reprocessing method of Experiment 3; runs `p7k-b-v2` (rules v2 + model v2) and `p7k-b-r2` (rules v2 + model v1) into `/spike/phase7/p7k-b`, scratch only, nothing in `/seismic`; row-level check: only the rule-affected tables differ from the baseline, v2 against r2 differs in `predictions_avro` only. Training of v2 is host NumPy (reproduces the v1 MLlib fit to 5.5e-13) plus a closed-form stretch. The new defaulted prediction field `calibration` (default "uncalibrated") is v2-only, motivated by course 5.3, and active only through the `prediction_field` key of the model JSON: v1 schema and outputs are unchanged. Files: `scripts/p7k.ps1`, `scripts/p7k_train_v2.py`, `scripts/p7k_report.py`, `src/seismic/v2.py`, `conf/models/eew_magnitude.v2.json`, `docs/results/p7k-reprocessing-v2.json`, `docs/results/p7k-v2-training.json`, tests `tests/test_p7k_v2.py` and `tests/test_p7k_report.py`.
    - **Deviations (7k):** no bounded v2 run (live-vs-bounded reconcile not run; full topic consumption shown instead); tag a aborted (argument split, nothing written); M6.4 outside the day; v2 latencies from backlog, not comparable; 2018 4.0+ bin = 1 row.
  - **Deviation (decision of 2026-12-17, recorded verbatim; to be carried into the report):** A3 ACCEPTED as a documented deviation (minima slope +96 > +20; heap flat, JVM native growth ~+150 MiB/h, peak 1,603 of 2,048). No rerun of A3. The gate reading stays one-sided and unchanged for every other run; A3 passes every other item (UC1 peak 1,603 <= 1,800, lag median 1.34 s and p95 2.37 s, UC2+UC4 peak 1,819 <= 1,900, stack 5,545 MiB < 5,632, 0 OOM, no restart).
  - Harness changes after A3 (decision of 2026-12-17; no job and no default of the pipeline changes): (a) the container sampler and the VM sampler run for the length of the stage plus 10 minutes (`Get-SamplerSeconds` in `scripts/p7f-guard.ps1`; the fixed 3,600 s of `scripts/p7c_sample.py` ended 5 minutes before the replay of an hour run; the default of `p7c_sample.py` itself is unchanged, `p7f.ps1` passes `--max-seconds` to both samplers); (b) the UC1 memory guard: every wait of `p7f.ps1` reads the UC1 container with `docker stats` every 15 s and aborts the session above 1,900 MiB (`Get-Uc1GuardVerdict`); (c) the memory-error scan reads only the new bytes of every job log; (d) writes of the events line are retried (a `tail -f` of the file made all of A3's writes fail); (e) `-ExpectedHead` names the commit a session must run on. Tests: `tests/test_p7f_harness.py` (they run the helpers in Windows PowerShell on simulated inputs). A 3-minute smoke session of the changed `p7f.ps1` (`sm-a`, 90 s lead, 3 minutes of replay, scratch topics only) ran to its end: all 22 events lines written, 0 OOM events, no restart, `/seismic` identical, both samplers ran; its events file is kept as `out/p7f/sm-a-gate_events.smoke.txt` and is not part of the results JSON.
- **Goal:** run the full tier, score it with the course scorer, and carry out the required experiments (§5).
- **Prerequisites:** Phases 2-6; Phase 4 tooling.
- **Deliverables:**
  - Export of `/seismic` from HDFS and scorer runs for the Experiment 1 window (4 days, decision of 2026-12-17; the original plan said 14) (`--uc 1,2,3,4`), one scorer JSON per `run_id`.
  - Experiment 1, reconciliation: 4 days live, then bounded (decision of 2026-12-17; the original plan said 14 days), canonical input; every difference classified.
  - Experiment 2, late-data sensitivity: one day with jitter 0 and 5 s and L = 1 s and 5 s; trigger and candidate counts and
    too-late chunks (a sensitivity study, not an equality test).
  - Experiment 3, reprocessing with v2: one changed detector rule and v2 of one model with a new defaulted field, run beside v1.
  - Experiment 4, fault tolerance: kill the live job during the M7.1 hour and restart; the HDFS exports and the course reconcile tool (as in 1b/3d/6b, no Hive query) show no lost or duplicated
    trigger, candidate, alert or forecast; guarantee named; recovery time (kill to first new output).
  - Experiment 5, performance: throughput of the Experiment 1 day set (4 days, decision of 2026-12-17; the original plan said 14; 7h measures one 40-station hour a setting) at `--speed max` with parallelism 1, 2 and 4 on 12 partitions; latencies
    in the two `--speed 1` windows; HDFS bytes and one query time, Avro against Parquet.
  - Experiment 6, provenance: one `experiment_runs` row per run.
- **Exit criteria:**
  - Every experiment has a `run_id`, the scorer output where applicable, and Hive screenshots.
  - The scorer self-test passes locally, and the scorer reads the exported tables without errors for all four use cases.
- **Option from Phase 3:** a derived latest-row snapshot under a separate `run_id` (each candidate's latest row, taken
  from the history side table after the run), scored next to the history run, to show the 4 matches that the scorer's rank
  rule hides (Phase 9 lists them). It must be labelled as derived; the live job is not changed for it.
- **Open items from Phase 6:**
  - UC1 memory first: the UC1 container with the UC4 flag peaked at 2,014 of 2,048 MiB at 5 stations, and the chunk-sent-to-ready lag is about 7 s (median 7.1 s and 6.4 s); measure and decide before the full tier (details under Phase 6f results).
  - v2 of `eew_magnitude` (the model underestimates above the training maximum of M4.45): decided in 7k, not adopted (a documented trade-off; defaults stay v1, see "7k DONE").
- **Open items from Phase 2:**
  - UC1 v2 candidates from the 2d diagnosis: a shorter long-term window or a higher pass band, and ON threshold 3.5. The
    official pick window stays 2 s.
- **Deviations:** the full-tier volume (about 19 GB raw) may not fit the host disk or memory budget. If so, the reduction (for
  example fewer stations or fewer days for some experiments) is applied explicitly, justified and stated in the report; the
  Dev tier remains the primary development target (§2.3, §3.3).

- **Carried to Phase 8/9** (existing open items only; Phase 7 is done):
  - Decision on the 14-day full run: Phase 7 ran 4 days for Experiment 1 and one hour or day for the others (decision of 2026-12-17); 14 days were estimated at 5.8-10 hours (7e) and about 5.5 hours at the run C rates (7f).
  - HiveServer2 raw cgroup near its 1,536 MiB limit: 12 `max` events (0 OOM) in the 6e Hive stage; peaks 1,396 MiB (7f run C) and 1,431 MiB (7g), 0 `max` events there.
  - Kafka exit code 137 on `compose stop`: reported in 6b, not yet measured (Phase 9).
  - Optional copy-only compaction to `/seismic_compact` (Phase 9); the aborted runs' files stay in `/seismic` and the scorer filters by run id.
  - UC1 minima-slope deviation of run A3 (+96 MiB per 10 minutes against the one-sided limit +20; heap flat, JVM native growth about +150 MiB an hour, peak 1,603 of 2,048 MiB): accepted, to be stated in the report.
  - Interpretation of the 40-station scorer figures in the report: UC1 precision 0.219-0.385 and recall 0.327-0.508, UC4 MAE 0.675-1.197 (2019-07-04: 4 hits, 12 misses, 42 false alarms) over the four days of Experiment 1, and the 7k lesson that a 2018 validation on matched events could not show the false-alarm cost of the v2 estimate.
  - Hour-boundary pause of UC1 (10.6 s in run A3; the reference producer loads the next hour of all stations): no remedy, cause not isolated.
  - Hive screenshots of the experiment runs (Phase 7 exit criterion): Experiments 2, 3 and 4 were verified on HDFS exports and the course reconcile tool, scratch output is not registered in Hive; `p6-val2018-a` of Phase 6 was not run.
  - Host CPU at the start of the experiment sessions was 31-95 %, cause unknown (`vmmemWSL` cannot be read).

### Phase 8: 14-day completion (8A) and demo hardening (8B)

- **Status:** Done (8a to 8k, 2026-12-23; exit criteria below, two of them with a stated difference). Plan approved 2026-12-18 (conditional go); 8a, 8b, 8c done and accepted; the 8d harness is prepared (8d prep, below); 8d1 (block B1, 07-08 to 07-10), 8d2 (block B2, 07-11 to 07-13) and 8d3 to 8d5 (block B3, 07-14 and 07-15, three runs under the tags g, h and i) done and accepted; 8d6 (block B4, 07-16 and 07-17, tag `j`) done and accepted: **8d is done, 14 of 14 days, one live and one bounded evidence run per day**; 8e (serve session tag `k` and host scoring) done and accepted (2026-12-22); 8f (results JSON, 14-day section of `phase7-summary.md`, three figures) done: **8A is done**; 8g (clean start, two cold starts, time to the first trigger) done and accepted (2026-12-22); 8h (runbook, `docs/runbook.md`) done (2026-12-22); 8i (demo replay, runs A and B) done and accepted (2026-12-23); 8j (failure drills) done and accepted (2026-12-23); 8k (Phase 8 close: exit criteria, the list carried to Phase 9, README) done (2026-12-23).
- **Scope amendment (8a, 2026-12-18):** the 14-day run of the course (2019-07-04 00:00 to 2019-07-18 00:00, 40 stations, doy 185-198) was a Phase 7 deliverable that Phase 7 cut to 4 days (decision of 2026-12-17). Phase 8 therefore has two parts: **8A** completes the 14 days (8b-8f) and **8B** is the demo hardening below (8g-8k).
- **Subphases (SIMPLE = commit and push itself when the acceptance passes; RISKY = cluster, stop before git and report):**

  | # | Content | Label | Acceptance |
  |---|---|---|---|
  | 8a | this ROADMAP amendment, Phase 6 overview row | SIMPLE | pytest 1,047 passed and 1 skipped, links, diff scan |
  | 8b | download doy 189-198 for the 40 stations (397 files; CLC 07-12 to 07-14 are missing at the source), SHA-256 manifest `data/p8_manifest.json` (not committed) | SIMPLE | Content-Length sum <= 7.0 GB before the first byte, 0 files not ok in ObsPy, C: unchanged |
  | 8c | reuse proof: current code, bounded chain on the existing 07-06 scratch topics, scratch output, against `p7-exp1b-0706-bounded` | RISKY | all 9 tables row-equal, reconcile 0, 0 OOM, `/seismic` listing identical, session <= 40 min |
  | 8d | four blocks of whole days into `/seismic` (07-08 to 07-10, 07-11 to 07-13, 07-14 and 07-15, 07-16 and 07-17), run ids `p8-<MMDD>-live` / `-bounded`, each block <= 3 h, one block per approval | RISKY | per day: UC1 consumed = topic total, `experiment_runs` row, listing diff 0 removed / 0 changed / 0 foreign, UC1 peak <= 1,900 MiB, 0 OOM |
  | 8e | serve: one export of `/seismic`, batched `MSCK REPAIR TABLE`, Hive counts by `GROUP BY run_id`, reconcile per new day, course scorer (live run of all 14 days, bounded run of 3 sample days), derived 14-day aggregate | RISKY | Hive counts equal the export, reconcile 0, HiveServer2 raw cgroup 0 `max` events |
  | 8f | results JSON, `phase7-summary.md` 14-day section, ROADMAP | SIMPLE | every number traceable, spot-check 10 |
  | 8g | clean-start script with readiness summary, cold start twice, time to first trigger | RISKY | two cold starts without a manual fix |
  | 8h | runbook | SIMPLE | each step names its check |
  | 8i | short-window demo replay, triggers and candidates queried in Hive (demo topics decided here) | RISKY | trigger visible in Hive, counts equal the export |
  | 8j | failure drills: broker restart and Hive unavailable (new), engine kill (Experiment 4) and late data (Experiment 2) cited | RISKY | each drill executed once, outcome matches the runbook |
  | 8k | Phase 8 close | SIMPLE | pytest exact, checks as before |

- **8a DONE (2026-12-18):** this amendment, commit `4b5e447` (only `docs/ROADMAP.md`).
- **8b DONE (2026-12-18):** doy 189-198 (2019-07-08 to 07-17) for the 40 stations: 397 files, 4,779,410,944 bytes (4.78 GB, checked from Content-Length before the first byte against the 7.0 GB limit), ObsPy opens all 397 (0 not ok), 872 s, C: free 14.67 -> 14.81 GB; 557 files in `data/waveforms` (160 + 397). Gaps: 3 source-missing station-days, `CI.CLC..HHZ` on 07-12, 07-13 and 07-14 (not downloaded). Two deviations, both accepted: (1) `scripts/p7g-data.ps1` aborts on any source-missing station-day, so a copy `scripts/p8-data.ps1` reports them as gaps (the original is unchanged); (2) the validation call of the original has the manifest path hardcoded, so the 8b run overwrote the local, uncommitted `data/p7g_manifest.json` (the 80 files of 07-05 and 07-07) with the 397-file manifest; it was moved to `data/p8_manifest.json` and the 7g manifest was regenerated from the 80 files on disk (0 not ok, 1,024,801,792 bytes, the earlier 1,024.8 MB). **The SHA-256 values recorded at the 7g download time are lost** (the file was local and never committed); the regenerated hashes are of the files as they are on disk now. `p8-data.ps1` now honours `-Manifest` everywhere (8d prep).
- **8c DONE (2026-12-18, tag a, `p8c.ps1`, HEAD `4b5e447`; only `docs/ROADMAP.md` differs from `a701201`, so the code is that of 7k):** bounded UC1 and UC2+UC4 with defaults (rules v1, model v1) on the existing topics `p6.p7g-c-0706.*` (4,234,578 + 8,185 messages, offsets equal to the baseline session), run id `p8c-a-0706-bounded`, output `/spike/phase7/p8c-a`, nothing in `/seismic`. All 9 tables are row-equal to `p7-exp1b-0706-bounded` (run id and wall-clock columns left out; triggers 84,831, station health 57,560, candidates 15,217, transitions 15,217, features 4,100, predictions 4,100, unscored 12, late chunks 0, late triggers 0), course reconcile 0 differences. Peaks: UC1 1,720 MiB, UC2+UC4 1,201 MiB (guard 1,900), stack 3,825 MiB, VM MemAvailable minimum 3,957 MiB, 0 OOM, no restart, `/seismic` listing identical, 0 `seis.*` topics, rules hash unchanged; 10.6 minutes of cluster time. The reuse of the 07-04 to 07-07 results of Experiment 1 for the 14-day set is supported.
- **8d prep DONE (2026-12-18, harness only, no job or default change, no existing test edited, no cluster use):** `scripts/p8d.ps1` is the block driver (a thin driver over `scripts/p7g.ps1`: per day the live session, then the bounded session, new `-Tag` per block, a stop at the first failure with that day's run ids marked aborted, no day starts after 150 minutes of block time, block <= 180 minutes, `-DryRun` prints the plan only). Per-day expected waveform messages come from the files of the day (`scripts/p8_expected.py`, `data/p8_expected.json` local): chunks of every station-day file (the reference chunker) plus 12 x 86,400 heartbeats, gaps subtracted; the method reproduces the four days of Experiment 1 exactly (4,276,481, 4,276,365, 4,234,578, 4,245,808); the live session checks the topic end offset against it right after the producer. Q7a `-PrefixMap` / `-Uc3Prefix` in the serve stage (`p7-exp1b-`, `p7-exp1c-`, `p8-`, `scripts/p8_plan.py`); Q7b `-LightListing` (no checksums, `scripts/list-seismic-light.sh`), the full checksum listing only before the first and after the last session of a block, `scripts/p7g_listing_diff.py --checksums auto` and a comma list of prefixes; Q7c one `GROUP BY run_id` query per table over all prefixes. The 7g defaults of every switch are unchanged. Committed with it: `scripts/p8-data.ps1`, `scripts/p8c.ps1`, `scripts/p8c_report.py`; test `tests/test_p8d_prep.py`.
- **8d1 DONE (2026-12-18, block B1, tag `e`, `p8d.ps1` on `a35fb84`):** 2019-07-08, 07-09, 07-10 into `/seismic`, run ids `p8-<MMDD>-live` / `-bounded`: 3 days, 6 sessions, all exit 0, block time 101.8 min (sessions 9 to 36 minutes of cluster time). Per day the waveform topic held exactly the count derived from the files (4,274,344, 4,276,800, 4,276,800), UC1 consumed the whole topic in all six sessions, the six `experiment_runs` rows are in `/seismic`, 0 OOM, no restart, 0 `seis.*` topics, rules hash unchanged. `/seismic` listing: 12,876 files before the block (full listing, equal to the 7g listing, checksums included) -> 15,105 after (full listing), 0 removed, 0 changed, 0 foreign, 2,229 new `part-p8-*` files (live 519 / 521 / 592, bounded 199 each). Peaks: UC1 1,588 to 1,728 MiB, UC2+UC4 1,221 to 1,637 MiB (guard 1,900), stack at most 5,209 MiB, tmpfs block files at most 343 MiB.
- **Deviations (8d1):** (1) the block driver stopped after the last session of 07-10 and marked its run ids aborted: a false alarm, the full listing of the last session names every path twice (listing and checksum section) and the row check counted 2; the data passed every in-session check, the hand-run end-of-block diff is 0/0/0; **owner decision: `p8-0708`, `p8-0709`, `p8-0710` live and bounded are evidence**; the line in the block log was corrected by an appended note, not rewritten; the check now counts the listing section only (B2 prep, test `tests/test_p8d_b2prep.py`). (2) The live producers of 07-08 took 1,906 s (07-09: 471 s, 07-10: 721 s; Phase 7: about 250 s) while the host CPU was 55-63% and the VM 22-33% busy; cause unknown, result unaffected (count equal, caught up, caps not reached). (3) `live-0710` ran 99 UC1 batches (86 on the other days); the consumed total equals the topic.
- **8d2 DONE (2026-12-19, block B2, tag `f`, `p8d.ps1` on `a60ae99`):** 2019-07-11, 07-12, 07-13 into `/seismic`, run ids `p8-<MMDD>-live` / `-bounded`: 3 days, 6 sessions, all exit 0, block time 84.5 min (sessions 9.8 to 29.4 minutes). Per day the waveform topic held exactly the count derived from the files (4,193,668; 4,189,476 and 4,188,353 with the gap `CI.CLC..HHZ` on 07-12 and 07-13), UC1 consumed the whole topic in all six sessions, the six `experiment_runs` rows are in `/seismic` (the row check of the driver passed on the full listing of the last session: the B2 prep fix), 0 OOM, no restart, 0 `seis.*` topics, rules hash unchanged. `/seismic` listing: 15,105 files before the block (full listing, equal to the end of B1, checksums included) -> 17,221 after (full listing), 0 removed, 0 changed, 0 foreign, 2,116 new `part-p8-*` files (live 507 / 509 / 527, bounded 191 each). Peaks: UC1 1,600 to 1,806 MiB, UC2+UC4 1,152 to 1,578 MiB (guard 1,900), stack at most 5,250 MiB (gate 5.5 GiB), tmpfs block files at most 412 MiB.
- **Deviations (8d2):** (1) `live-0711` had the highest UC1 peak (1,806 MiB) and stack peak (5,250 MiB) of the experiment so far, under the guard (1,900 MiB) and the gate (5.5 GiB); no action. (2) The live producers of 07-13 took 1,598 s (07-11: 366 s, 07-12: 442 s; more than twice the 471 s median of B1), the host CPU was 50.8% on average (15% to 76%, 26 samples, top processes VS Code, a browser, Docker); cause unknown, no foreign process touched, counts exact. (3) `live-0713` ran 87 UC1 batches (84 on the other days); the consumed total equals the topic. (4) C: free fell from 14.8 GB to 10.7 GB between the start of the block and its end; this is followed up in the B3 prep (read-only diagnosis, a 9 GB guard in the block driver and in every wait).
- **8d3 DONE for 07-14 live (2026-12-19, block B3, tag `g`, `p8d.ps1` on `319cf7b`, C: guard 7 GB by owner decision, abort rule: C: free below 7 GB or a drop of more than 1.0 GB in one session):** `p8-0714-live` exit 0, 11.3 min (producers 298 s): waveform topic 4,189,724 = the count derived from the 39 files (gap `CI.CLC..HHZ`), UC1 consumed 4,189,724 of 4,189,724 (84 batches), UC1 peak 1,752.1 MiB, UC2+UC4 1,590.3, stack 5,106, tmpfs block files 405, 131 mixed G1 pauses, 0 OOM, no restart, 507 new files (17,221 -> 17,728, 0 removed, 0 changed, 0 foreign), `experiment_runs` row present: **evidence**. `p8-0714-bounded` was stopped by the operator rule: C: free 8.54 GB at the start of the session, 7.22 GB at 15:34:10 (a drop of 1.32 GB inside one session); the driver, the session script and the UC1 container (all started by the block) were stopped by process id, `compose stop`; C: kept falling for about 30 s after the stop to 5.90 GB and recovered to about 9.3 GB later. Owner decision: the cause is external (suspected rclone; no process was identified, none was touched), no code change. **ABORTED, not evidence:** 140 files in `/seismic` (70 each in `bounded/station_health_avro` and `bounded/triggers_avro`; 17,728 -> 17,868, 0 removed, 0 changed, 0 foreign), no `experiment_runs` row.
- **8d4 DONE for 07-14 bounded (2026-12-21, block B3, tag `h`, on `319cf7b` with the harness change of 8d4 uncommitted (scripts only, no job code); `-MinFreeGB 4`, drop rule 1.0 GB per session):** `p8b-0714-bounded` (the bounded session alone, on the topics and the live marker of the live session of tag g, run id prefix `p8b-`) exit 0, 11.3 min: UC1 consumed 4,189,724 of 4,189,724 (84 batches), peaks UC1 1,767.4 MiB, UC2+UC4 1,244.2, stack 3,812, tmpfs 285, 310 mixed pauses, 0 OOM, no restart, 191 new files (17,868 -> 18,059, 0/0/0), the full listing of the first session against the listing of the abort of tag g: 17,868 files with checksums, 0/0/0; `experiment_runs` row present: **evidence**. `p8-0715-live` (tag h) **ABORTED, not evidence:** the course waveform producer stopped after 560 s with `TypeError: '<' not supported between instances of 'dict' and 'dict'` at `heapq.heappop` after 3,491,754 of 4,204,448 messages (session exit 1, UC1 and UC2+UC4 stopped by the driver, `compose stop`). Cause (read-only scan of the source files in the replay image, `out/p8d/h_dupscan.txt`): `CICLC__HHZ___2019196.ms` (`CI.CLC..HHZ`, 07-15) holds 14 chunk starts twice, 2019-07-15T20:07:49 to 20:08:02; the producer's heap holds `(send_event_ms, start, seed, chunk)` and two chunks with the same first three elements compare their dicts. The failure is deterministic and data dependent; 07-14 (39 files), 07-16 and 07-17 have no duplicate. 458 files stay in `/seismic` (18,059 -> 18,517, 0/0/0), no row; `p8-0715-bounded` was not started. C: free 9.32 GB at the start of the block, 9.30 at its end (lowest 9.302); no rclone process seen at any 30 s sample.
- **8d5 DONE for 07-15 (2026-12-21, block B3, tag `i`, `p8d.ps1` on `211c16c`, `-Rerun 2019-07-15=full:p8b- -Tiebreak 2019-07-15`, `-MinFreeGB 4`):** the whole day again with the run id prefix `p8b-` on fresh topics and the tiebreak waveform producer (`src/replay/waveform_tiebreak.py`; the course file is untouched and stays read-only). `p8b-0715-live` exit 0, 10.9 min (producers 293 s): waveform topic 4,204,448 = expected (chunks 3,167,648 + heartbeats 1,036,800, 40 files, with the 14 duplicate chunks kept), UC1 consumed 4,204,448 of 4,204,448 (85 batches), UC2+UC4 82,429 of 82,429, peaks UC1 1,756.2 MiB, UC2+UC4 1,579.0, stack 5,139, tmpfs 297, 306 mixed pauses, 0 OOM, no restart, 513 new files (18,517 -> 19,030; the first session's full listing against the end of tag h: 18,517 files with checksums, 0/0/0). `p8b-0715-bounded` exit 0, 11.4 min: UC1 consumed 4,204,448 of 4,204,448 (85 batches), peaks UC1 1,778.7, UC2+UC4 1,151.0, stack 3,690, tmpfs 376, 326 mixed pauses, 0 OOM, no restart, 193 new files (19,030 -> 19,223). Both `experiment_runs` rows present, 0 `seis.*` topics, rules hash unchanged; block listing, full against full: 18,517 -> 19,223 files, 706 new = 513 + 193, 0 removed, 0 changed, 0 foreign; block time 22.4 min; C: free 7.86 to 8.00 GB over 42 samples (lowest 7.963 in the live session, 7.861 at 12:42:05 in the bounded session against 7.97 at its start, 7.945 a minute later; the 1.0 GB rule did not come close), no rclone seen. **Both are evidence.** Evidence now covers 2019-07-04 to 07-15.
  - Offline proof of the wrapper before the run (no Kafka, replay image, `src/replay/check_tiebreak.py`, a hashing sink): 07-14 through the course producer and through the wrapper give the same SHA-256 over key, timestamp, partition and value in send order (4,189,724 messages, `bb426b15...`); 07-15 through the wrapper gives 4,204,448 messages with 14 duplicate pairs, through the course producer it stops with the same `TypeError` after exactly 3,491,754 messages. Tests: `tests/test_p8d_tiebreak.py` (19).
- **Deviations (8d3 to 8d5):** (1) B3 took three runs instead of one (aborts of `p8-0714-bounded` and `p8-0715-live`, above); the sessions that passed stay valid. (2) The C: guard was set to 7 GB for tag g by the owner and to 4 GB (plus the 1.0 GB per session drop rule) for tags h and i; the free space of C: was 8.54 GB (g), 9.32 GB (h) and 8.00 GB (i) at the start of the blocks, the change between blocks (9.30 GB at the end of h, 8.00 GB at the start of i) was not investigated. (3) Block h ran with the harness change of 8d4 uncommitted (tree dirty by design, reported); the change was committed with the tiebreak as `211c16c` before block i. (4) `live-0714` and `live-0715` ran 84 and 85 UC1 batches; the consumed totals equal the topics. (5) The live producers of the day took 298 s (07-14, g) and 293 s (07-15, i); the 560 s of tag h were the time until the crash.
- **8d6 DONE for 07-16 and 07-17 (2026-12-22, block B4, tag `j`, `p8d.ps1` on `9841cb0`, `-MinFreeGB 4`, the unchanged course producer, no `-Tiebreak`, no `-Rerun`):** block time 49.3 min, four sessions, all exit 0, 0 OOM, no restart, no guard fired, rules hash unchanged, 0 `seis.*` topics before and after, UC1 consumed the whole topic in all four, all four `experiment_runs` rows present. `p8-0716-live` 10.9 min (producers 299 s): waveform topic 4,234,669 = expected, UC1 4,234,669 of 4,234,669 (85 batches), UC2+UC4 79,200 of 79,200, peaks UC1 1,698.8 MiB, UC2+UC4 1,613.8, stack 5,159, tmpfs 310, 406 mixed pauses, 513 new files (19,223 -> 19,736). `p8-0716-bounded` 10.1 min: UC1 4,234,669 of 4,234,669 (85 batches), peaks UC1 1,681.4, UC2+UC4 1,183.7, stack 3,496, tmpfs 360, 10 mixed pauses, 189 new files (-> 19,925). `p8-0717-live` 15.9 min (producers 782 s): waveform topic 4,239,935 = expected, UC1 4,239,935 of 4,239,935 (85 batches), UC2+UC4 81,922 of 81,922, peaks UC1 1,555.5, UC2+UC4 1,474.6, stack 4,930, tmpfs 310, 196 mixed pauses, 513 new files (-> 20,438). `p8-0717-bounded` 12.3 min: UC1 4,239,935 of 4,239,935 (85 batches), peaks UC1 1,683.5, UC2+UC4 1,109.0, stack 3,620, tmpfs 349, 330 mixed pauses, 193 new files (-> 20,631). Every session's listing diff was 0 removed, 0 changed, 0 foreign, the first session's full listing against the end of block i (19,223 files with checksums) equal; block listing, full against full: 19,223 -> 20,631 files, 1,408 new = 513 + 189 + 513 + 193, 20 new folders, 0/0/0. C: free 204.66 to 204.71 GB over 90 samples, no rclone seen. **All four are evidence.** Evidence now covers 2019-07-04 to 07-17: 14 days, 28 day run ids and the two UC3 run ids, 30 evidence run ids.
- **Deviations (8d6):** (1) `p8-0716-bounded` had 10 mixed GC pauses against 196 to 406 in the other sessions of the block (tmpfs peak 360 MiB, UC1 1,681 MiB, nothing fired; not investigated). (2) The live producers of 07-17 took 782 s against 299 s on 07-16 and 293 to 299 s on the last live days, with the host CPU at 50 to 79 % (editor, a Java process, a game engine, a browser); the counts are exact. (3) The drives were repartitioned between blocks i and j: C: 200 to 400 GB (free 7.95 GB at the end of block i, 204.7 GB at the start of j), D: 733.7 to 533.7 GB; the data on D: (repo, Docker disk, images, volumes) was intact; not investigated. (4) Docker Desktop was not running after the reboot of 2026-12-21 and was started by hand before the block. The owner accepted all four as documented (no rerun, no investigation).
- **Harness of 8d4 and 8d5 (`scripts/p8d.ps1`, `scripts/p7g.ps1`, `scripts/p8_plan.py`, `src/replay`; no job code, rules, default or existing test changed):** `-Rerun 2019-07-14=g:p8b-` makes that day the bounded session only on the topics of tag g, its live run id stays and its bounded run id has the new prefix; in `p7g.ps1` this is `-TopicTag G` (read the waveform and catalog topics, replay logs and live marker of tag G) with `-LiveRunPrefix P` (the prefix of the live run whose `experiment_runs` row is looked for), both for the bounded session only; the triggers topic, checkpoints and staging are fresh (this tag). `-Rerun 2019-07-15=full:p8b-` runs a whole day again (live, then bounded) with fresh topics of the tag and the new prefix for both run ids. `-Tiebreak 2019-07-15` (driver) / `-Tiebreak` (live session) starts the waveform producer with `run_producer.py --tiebreak`: the course producer with the name `heapq` of its module replaced by an adapter that keeps a counter before the chunk dict, so that two chunks with the same send time, start and station never compare their dicts and are both sent in the order of the source file; without a tie the order, topic, key, value, timestamp, partition and pacing are those of the course code. Why only 07-15: it is the only day of the 14 whose source files hold duplicate chunk starts (14, `CI.CLC..HHZ`); every other day runs the unchanged course producer, `p8_plan.py` refuses `--tiebreak` for any other day (`TIEBREAK_DAYS`) and for a bounded rerun.
- **Aborted runs that left partial files in `/seismic` (not evidence; their files stay, `/seismic` is append-only; they are not exported, registered, reconciled or scored):** file counts from the listing of `/seismic` after block i (`out/p7g/i-bounded-0715_seismic_after.txt`, 19,223 files, part files counted per run id); none of them has an `experiment_runs` row.

  | Run id | Tag, step | Files in `/seismic` | Cause | Replaced by |
  |---|---|---|---|---|
  | `p6-lat-m64-a` | tag a, 6e | 86 (85 data files + 1 segment file) | the host went on battery and slept during the replay, UC1 failed with a Kafka timeout | `p6-lat-m64-b` |
  | `p7-exp1-0704-live` | tag a, 7g first start | 518 | the live chain ran through, the bounded UC1 of the same session was stopped by the UC1 memory guard (the session was aborted) | `p7-exp1b-0704-live` |
  | `p7-exp1-0704-bounded` | tag a, 7g first start | 118 | stopped by the UC1 memory guard at 1,907.7 MiB after 59 of 86 batches | `p7-exp1b-0704-bounded` |
  | `p7-exp1b-0707-live` | tag c, 7g | 281 | UC1 died with `No space left on device` (512 MiB tmpfs of the Spark container full) after 46 of 86 batches | `p7-exp1c-0707-live` |
  | `p8-0714-bounded` | tag g, 8d3 | 140 | stopped by the operator rule: C: free dropped by 1.32 GB inside the session (external, cause not identified) | `p8b-0714-bounded` |
  | `p8-0715-live` | tag h, 8d4 | 458 | the course waveform producer stopped on a heap tie of 14 duplicate chunks of `CI.CLC..HHZ` after 3,491,754 of 4,204,448 messages | `p8b-0715-live` |

  `p8-0715-bounded` (tags g and h) was never started: 0 files, replaced by `p8b-0715-bounded`. Aborted before anything was written to `/seismic` (scratch only): 7i session a (log redirect delay), 7k tag a (argument split). `p8-0710-live` / `-bounded`: the block driver marked them aborted by a false alarm of its row check (8d1, deviation 1); they are evidence by owner decision and are not in this list. The run ids of the aborted runs are in `scripts/p8_serve.py` (`ABORTED`), the serve stage reports them as "aborted, ignored".
- **8e prep DONE (2026-12-22, code and tests only, nothing run):** `scripts/p8_serve.py` holds the explicit prefix map of the 14 days (`EVIDENCE_MAP`: `2019-07-04..2019-07-06=p7-exp1b-`, `2019-07-07=p7-exp1c-`, `2019-07-08..2019-07-13=p8-`, `2019-07-14=p8-` with `2019-07-14:bounded=p8b-`, `2019-07-15=p8b-`, `2019-07-16..2019-07-17=p8-`; the ids were checked against the run ids in the listing and the logs and agree), the allowlist of the evidence run ids (28 day ids and the two UC3 ids `p7-exp1c-uc3-live` / `-bounded`) and the `ABORTED` ids. The serve stage of `p7g.ps1` (with `-PrefixMap`) stops when a run id of its groups is not in the allowlist, when the export holds a run id with a prefix of the experiment (`p7-exp1b-`, `p7-exp1c-`, `p8-`, `p8b-`) that is neither evidence nor aborted, and when a Hive `GROUP BY run_id` result holds one; aborted ids in the export and in Hive are reported as "aborted, ignored" with their counts and never counted, compared, reconciled or scored. Test: `tests/test_p8e_serve_prep.py`.
- **8e harness DONE (2026-12-22, code and tests only, nothing run; defaults of `p7g.ps1` unchanged when the new switches are not given):** serve switches `-ExportTimeoutSec` (default 2,400 s as before, passed to `Export-Guarded`; 7g needed 1,115 s for 12,876 files, the experiment has 20,631 files; the VM sampler of the session is lengthened by the same difference, 7,800 s by default, 10,800 s at 5,400 s; the container sampler of the stage starts after the export and covers the Hive stage as before), `-SkipScorer` (the stage ends after Hive and reconcile, the cluster is stopped before scoring) and `-ExportName` (a new export folder, `out\export\<name>` and `<name>-sub`; the session stops at the start if either exists, an old export is never deleted; tag k uses `p8e-k`, which collides with none of the 7g folders). `scripts/p8e_score.py` runs on the host with the cluster stopped: `score` runs the unmodified course scorer per run id on the subset of its day (`--uc 1,2,4`, window of the day), at most 3 scorer processes at a time, a finished valid JSON is not computed again, a failed scorer is reported and gives exit code 1; `aggregate` builds the derived 14-day set from the 14 per-day live subsets (the Avro rows with `run_id` relabelled to `p8-14d-live`, nothing else changed; the 14 live ids must be in the allowlist, no `candidate_id` may occur in more than one day, otherwise it stops and writes nothing; no `experiment_runs` row; never HDFS), scored with `--uc 1,2,4 --start 2019-07-04T00:00:00Z --end 2019-07-18T00:00:00Z`; every output about it carries the label "derived from 14 per-day runs, no state across midnight". The rewrite of the Avro files was checked on the 1,030 live files of the 7g subsets (07-04 and 07-07): every file reads back equal after the relabelling. Test: `tests/test_p8e_score.py`.
- **8e DONE (2026-12-22, serve session tag `k`, `p7g.ps1 -Kind serve` on `9d7f4ad`, exit 0, 10:09 to 10:52, 39.4 min of cluster time; then scoring on the host with the cluster stopped):** all 14 days (prefix map of `p8_serve.py map`, `-Uc3Prefix p7-exp1c-`), `-ExportTimeoutSec 5400 -SkipScorer -ExportName p8e-k -MsckBatch 100 -MinFreeGB 4`, baseline listing `out\p7g\c-live-0704_seismic_before.txt` (4,559 files). `/seismic` listing before the session equal to the end of block j (20,631 files, 0 removed, 0 changed, 0 foreign) and 0 new files after it; whole experiment 4,559 -> 20,631 files, 16,072 new, 1,592 new folders, 0/0/0. Export of 20,631 files in 1,716 s (limit 5,400), subsets 10 s, Hive registration and counts 380 s, reconcile 5 to 8 s per day and 51 s for UC3; no unknown run id, the aborted ids "aborted, ignored". Partitions registered = export (14 per table, 744 for predictions); Hive rows per evidence run id = export, 0 unequal in all 9 tables (triggers 841,196, candidates 155,065, station health 800,325, predictions 456,281, transitions 310,130, `experiment_runs` 30 rows for the 30 ids); reconcile 0 differences for 14 days and UC3. 0 OOM, no restart, 0 `seis.*` topics, rules hash unchanged. HiveServer2 raw cgroup peak 1,506 of 1,536 MiB with 0 `max` events (metastore 921 of 1,024 MiB): accepted by the owner, no limit change, **recorded as a risk for the demo**. Scoring on the host (`scripts/p8e_score.py`, at most 3 scorers, 51.6 min in all, 15 scorers, 0 failed): the 7g result of `p7-exp1b-0704-live` rescored on the new subset is byte-identical (reuse proof; the 7g JSONs of 07-05 to 07-07 and UC3 are reused); live against bounded for 07-14, 07-15 and 07-17 equal in every field except the four UC4 latency fields; the derived 14-day set `p8-14d-live` ("derived from 14 per-day runs, no state across midnight", 51.6 min for its scorer) equals the sums of the 14 days in every count (0 differences). Figures and the 14-row table: `docs/results/p8e-14day.json`, `docs/results/phase7-summary.md` (section "14 days").
- **Deviations (8e):** (1) free space of C: was 204.04 GB at the start of the session against 204.67 GB at the end of block j (not investigated; 204.02 to 204.04 GB during the session, no rclone seen). (2) `p8e_score.py` finalized its result files only at the end of the pool and printed the time to the end of the pool as the time of each job (real: 1 to 4 min per day, 51.6 min for the derived set); fixed in 8f, the results were not recomputed and are valid. (3) Host free RAM was 2.0 to 2.5 GB while three scorers ran (about 0.85 to 0.9 GB each). (4) The existing test `test_export_name_must_be_new_and_old_exports_are_never_deleted` checks that `out/export/p8e-k` does not exist; after the session it did, so the two folders were moved (renamed, nothing deleted) to `out/p8e/k/export-p8e-k` and `out/p8e/k/export-p8e-k-sub`; the logs of the session still name the old paths.
- **8f DONE (2026-12-22, no cluster):** `scripts/p8f_results.py build` writes `docs/results/p8e-14day.json` from the scorer JSONs, the reconcile JSONs and the serve logs (no figure typed by hand; per day and live run: UC1, UC2 and UC4 figures with picks, matched and time to match; the derived 14-day set with its label; UC3 2018 and 2019; the live against bounded comparison for 07-14, 07-15 and 07-17 and the fields left out; Hive and reconcile totals; the consistency checks; SHA-256 of the 44 source files; `check` rebuilds and compares). `scripts/p8f_figures.py` draws three figures from that file only, `docs/figures/p8e/uc1_precision_recall_per_day.png`, `uc2_matched_rate_and_m25_recall_per_day.png` and `uc4_hits_misses_false_alarms_per_day.png`. `docs/results/phase7-summary.md` has the new section "14 days" (table, derived line with its label, UC3, serve figures, limits, an honest reading with its hypotheses marked) and two more rows in the aborted-runs table. `scripts/p8e_score.py` now finalizes each result file and takes the duration when that job ends (tests in `tests/test_p8e_pool.py`; a failed scorer's raw output is kept as `.failed`).
- **8g DONE (2026-12-22, uncommitted harness during the runs, committed after run b in `4122020`):** `scripts/demo-start.ps1` (only `compose start` of existing containers, in the order NameNode, DataNode, Kafka, then metastore and HiveServer2, each awaited until healthy with a time-out; checks power, keep-awake, C:/D: free space, Docker engine (starts Docker Desktop if it is not running), images, rules hash, no job container, HDFS safe mode OFF with 0 missing blocks, `/seismic` readable, Kafka topic list, the 9 Hive tables, `experiment_runs` rows of `p8-0717-live` / `-bounded`; one summary line per check with OK/FAIL and seconds, then READY or NOT READY with what to do; exit code 0 only for READY; `-NoHive`; safe to run twice), `scripts/demo-stop.ps1` (refuses while a job container runs unless `-Force`, then `compose stop`, reports exit code, OOMKilled and end time per service), `scripts/p8g_ready.py` (the pure logic, tested on the host) and `scripts/p8g-run.ps1` (one cold start and the time to the first trigger: 5 dev stations, 2019-07-06 03:17 to 03:22, `--speed 1`, UC1 live with its defaults, HiveServer2 running; scratch topic `p6.p8g-<tag>.waveform.chunks`, output `/spike/phase8/p8g-<tag>`; guards UC1 1,900 MiB, stack 5,632 MiB, power watchdog, C: 4 GB and a drop of 1.0 GB; `-DockerAlreadyStopped` for a cold start after Docker Desktop was quit by hand). Tests: `tests/test_p8g.py`, `tests/test_p8g_b.py`.
  | Step (seconds) | run a: cold start 1 (Docker Desktop running, all seismic-* containers stopped) | run b: cold start 2 (Docker Desktop quit by hand, started by demo-start) |
  |---|---|---|
  | demo-start to READY | 115.4 (Docker 1.5, NameNode+DataNode+Kafka 52.5, Hive 24.7, Hive queries 21.3) | 163.2 (Docker 16.8, NameNode+DataNode+Kafka 69.0, Hive 34.1, Hive queries 24.7) |
  | READY to the first message / to UC1 streaming | 16.7 / 33.2 | 14.7 / 32.2 |
  | first message to the first trigger (poll / HDFS modification time) | 182.6 / 175.4 | 179.8 / 177.4 |
  | cold start to the first visible trigger (poll / HDFS modification time) | 314.7 / 307.5 | 357.7 / 355.3 |
  | demo-stop (compose stop) | 6.8 (4.1) | 8.5 (5.5) |
  | peaks: UC1 / HiveServer2 (sampler; raw cgroup) / stack | 1,043.5 / 665.1; 766.5 MiB / 3,680 MiB | 1,090.6 / 1,152.0; 1,296.6 MiB / 4,653 MiB |

  Both runs READY with exit code 0, 0 OOM, no restart, no guard fired, 0 `seis.*` topics, rules hash unchanged, 0 `max` events of HiveServer2; 5,100 messages, 30 UC1 batches, 10 trigger rows (5 ON, 5 OFF) in 4 files; full `/seismic` listing after each run equal to `out/p7g/k-serve_seismic_after.txt` (20,631 files, 0 removed, 0 changed, 0 foreign, 0 new). **Origin of the first trigger:** `CI.CLC..HHZ` TRIGGER_ON at 03:19:53.978, 0.94 s after the origin of the M7.1 in the course catalog (03:19:53.040, event 38457511); the other four stations follow within 5.9 s; no trigger before the M7.1 (the M4.14 at 03:17:13.5 lies in the first 30 s of the replay, the LTA window of the rule file: a hypothesis, not tested). The trigger rows of runs a and b are identical apart from `run_id` and `emitted_wall_ms`. The time to the first trigger is bound by the data: the M7.1 comes 173 s after the start of the window at speed 1.
- **Deviations and open items (8g):** (1) The first rehearsal (tag `x`, not counted) found that UC1 refuses its staging inside the output folder; the harness writes tables to `/spike/phase8/p8g-<tag>/out` and checkpoints to `.../work`; rehearsal `y` and runs `a` and `b` passed; the scratch topics and folders of `x`, `y`, `a` and `b` stay. (2) Cold start 2 was meant as a restart by the script (`docker desktop stop`); that was blocked, the owner quit Docker Desktop by hand and run b checked that the engine was down (`-DockerAlreadyStopped`); `demo-start.ps1`, `demo-stop.ps1` and `p8g_ready.py` were not changed between the runs. (3) **Kafka exit code 137 on compose stop** (accepted as a known item, nothing changed): Kafka ends 3.6 to 3.8 s after the start of the stop, before the 10 s grace period, OOMKilled false, while its log shows `LogManager` shutting down; the next start logs "Recovering 1223/1235 logs ... since no clean shutdown file was found" and loaded them in 22.3 s (run a) and 34.7 s (run b), 0 records recovered in every segment; that is most of Kafka's 32 s and 48 s to healthy. (4) HiveServer2 and the stack were higher in run b (raw cgroup peak 1,296.6 of 1,536 MiB, stack 4,653 of the 5,632 MiB guard) than in run a (766.5 MiB, 3,680 MiB); cause not investigated. (5) The trigger rows were read after run b in a short read-only session (NameNode and DataNode only, files copied as text through the HDFS client container), because the harness stops the cluster at its end.
- **8h DONE (2026-12-22, no cluster):** `docs/runbook.md` for a person new to the project: requirements, first-time setup from a clean clone, daily start and stop with `demo-start.ps1` / `demo-stop.ps1` (the READY summary of run a and what to do for each check), running UC1 to UC4 live and bounded, the scorer and Hive queries, stop and resume, checks after a run, troubleshooting (only problems that occurred: sleep or battery, the UC1 memory guard, `No space left on device`, the MSCK `RetryException`, HiveServer2 memory, Kafka exit 137, UTC sessions, the 07-15 producer crash, the C: drop), and a Demo heading left for 8i. Commands are taken from the scripts and the README; every script path and PowerShell parameter in it is checked by `tests/test_runbook.py`. The first-time setup as one sequence and the 40-station fetch with `fetch-waveforms.ps1 -Stations all` are marked "not yet tested from a clean clone". README: the prerequisites and the course-package check now point to the runbook.
- **8i DONE (2026-12-23, runs A `20261222-231515` and B `20261222-232433` accepted; harness uncommitted during the runs, no code change after rehearsal 3; committed in `c68b7b7`):** the demo in three commands, `scripts/demo-run.ps1` (the live part, WITHOUT HiveServer2 and the metastore: demo-start `-NoHive`, a new tag, the three topics `p6.demo-<tag>.*`, UC1 live with `--uc4-features` and the UC2+UC4 job live (rules and model v1, the live settings of Phase 7), then the waveform and the catalog producer with one shared wall zero, a live view in the window, a graceful end of input, a last dump of the output and the checks), `scripts/demo-hive.ps1` (starts the metastore and HiveServer2 after the jobs, external tables in the database `demo` on `/spike/demo/<tag>/out`, `sql/demo.sql`: counts, the triggers, the candidate states, the prediction, and the evidence query on the 07-06 run of `/seismic`; counts must equal the files) and `scripts/demo-stop.ps1`. Output only below `/spike/demo/<tag>`, nothing in `/seismic`, no `seis.*` topic. Pure logic in `scripts/demo_lib.py`, the Kafka follower of the view `scripts/demo_follow.py`, bounded calls `scripts/demo_bounded.ps1` (every wait and external call has a limit; a limit reached stops the run with "TIMEOUT after N s: <what>" and exit code 1). Runbook section 8 "Demo". Tests: `tests/test_demo.py`.
  - **Window and warm-up:** data 2019-07-06 03:17:00 to 03:22:00 UTC, 5 dev stations, speed 1, with the course producer options `--start 03:17:00 --align-at 03:19:00 --end 03:22:00` and one shared `--wall-zero` (the catalog producer with the same align time and wall zero): the 2 minutes before 03:19:00 go out at once, the rest in real time. Why: a 03:19:00 start (rehearsal 2) gave the STA/LTA detectors too little history, an extra CLC trigger 9.6 s before the M7.1 opened the candidate and the prediction was M 4.12; with the 03:17:00 history (as in 8g) the trigger rows from the origin on equal those of 8g. Both jobs had read the warm-up 49.9 s (A) and 49.7 s (B) before the M7.1 data was sent.
  - **Measured (A / B):** command start to READY 68.9 / 71.5 s, to both jobs ready 96.4 / 99.6 s, to real time 126.4 / 129.6 s; first M7.1 trigger on screen 7.4 / 5.8 s after the origin on the wall clock, candidate and magnitude 20.0 / 17.9 s (emitted 14.4 / 13.0 s); end of the live part 323.8 / 329.4 s; demo-hive READY 65.2 / 66.1 s, queries done 145.9 / 150.0 s; start to the last query 488.5 / 500.1 s. Peaks: UC1 1,219 / 1,176 MiB, UC2+UC4 1,249 / 1,291, stack with the producers 4,237 / 4,046 (guard 5,632), HiveServer2 1,234 / 1,250 (raw cgroup 1,328 / 1,343 of 1,536 MiB, 0 `max` events), VM MemAvailable at least 3,094 / 3,120 MiB.
  - **Results (both runs):** TRIGGER_ON from all 5 stations, 10 trigger rows, candidate `63590e3b5f9881b8` starting 0.94 s after the origin, PRELIMINARY (3 stations) -> CONFIRMED (4) -> PENDING_VALIDATION (5), no catalog match inside the window; prediction **M 4.739** (alerted) against 4.76 of `p6-lat-m71-a` (its trigger times differ: the p6 run had history from 02:45; the features of the two rows were not compared; accepted). Hive counts equal the files (triggers 10, candidates 3, station health 20, predictions 1, transitions 3). A and B row-equal in all 5 tables apart from `run_id` and the file name, plus `emitted_wall_ms` (triggers), `third_chunk_arrival_wall_ms`, `ready_wall_ms`, `emitted_wall_ms` (predictions) and `mean_delay_ms` (station health). The trigger rows from the origin on equal 8g runs a and b apart from `run_id` and `emitted_wall_ms`. 0 OOM, no restart, no guard fired, 0 `seis.*` topics, rules hash unchanged; `/seismic` after run B equal to `out/p7g/k-serve_seismic_after.txt` (20,631 files, 0 removed, 0 changed, 0 foreign, 0 new).
  - **Rehearsals:** 4 of 4 used. 1: stopped by a false power-watchdog gap (the baseline was taken at script start) and its stop routine left both job containers running (PowerShell `$n` = `$N`); fixed, every wait bounded. 2: clean but not met (the window above), and the live view showed no trigger (the follower read one message per turn behind 240 progress records; now batched). 3 and 4 passed. 0 fix rounds after rehearsal 4.
  - **After acceptance (8i close):** the 8g reference is now committed, `docs/results/p8g-m71-triggers.json` (the 10 trigger rows, written by `python -B scripts/demo_lib.py make-ref-8g` from the local dumps of 8g runs a and b); demo-run compares with it, and without it says "comparison skipped" and still completes. The first real run with this change is drill 1 of 8j. The test of 8h for the runbook Demo section was changed by owner decision (one-time exception: the section is filled and names the three scripts).
  - **Deviations (accepted):** (1) the stack guard counts the producers too (stricter than 8g); (2) the diagnostic JVM options of 7g (GC log, NMT) are not passed; (3) the warm-up times are upper bounds (2 s steps); (4) some log lines print decimal commas (Windows locale); (5) the reworked stop routine passed its tests but did not run against a real failure; (6) read-only diagnostics: the trigger files of `p6-lat-m71-a` read from `/seismic` with `-get`, the demo topic of rehearsal 2 read by a throwaway consumer; (7) Kafka exit 137 at every stop (known since 8g).
- **8j DONE (2026-12-23, accepted; failure drills run with the harness uncommitted, committed at the close of 8j in `3351930`):** `scripts/p8j-drill.ps1` (a harness around the unchanged demo scripts; it changes no guard of demo-run; the planned restart of Kafka is accepted only with `-TolerateRestart seismic-kafka-1`, off by default, for that one service once; every wait and call bounded), pure logic `scripts/p8j_lib.py`, read-only topic scan `scripts/p8j_topics.py`, tests `tests/test_p8j.py`; runbook 8.7 "If something fails during the demo". Scratch only (topics `p6.demo-<tag>.*`, output `/spike/demo/<tag>`). Expected outcomes written to the log before each drill (`out\p8j\<drill>_<stamp>_log.txt`).
  - **Drill 1, Kafka restart (tag `20261223-005003`, the repeat after fix round 1):** `docker restart seismic-kafka-1` at the first M7.1 TRIGGER_ON on screen; Kafka healthy 34.6 s after the command; first new output 11.3 s after that (45.9 s after the command); producers and both jobs waited and continued (warnings and retries in their logs, exit 0, no manual restart); demo-run exit 1 with the restart guard only (tolerated). The 5 tables equal run B (station_health identical, arrival fields included), 0 duplicate rows; topics 5,100 / 419 waveform and catalog messages as in run B, 0 duplicates in all three topics (the trigger topic held 1,000 messages against 1,084: progress records, 83 UC1 batches against 90). The magnitude was emitted 50.3 s after the origin (13.0 s in run B).
  - **Drill 3, abort by the UC1 guard (`-Uc1LimitMiB 1000`, tag `20261223-005715`):** `UC1 memory guard: 1032.2 MiB, more than 1000 MiB, while waiting for the producers`, exit 1, stopped in 6 s (2 producers, UC1, UC2+UC4, follower), 0 containers and 0 host processes of the tag left, services unchanged; the next demo-run without cleanup (tag `20261223-005914`) READY in 25.7 s, completed in 306.6 s, exit 0, rows equal run B.
  - **Drill 2, HiveServer2 killed (served tag `20261223-005914`, second tag `20261223-005003`):** after a good evidence query, `docker kill seismic-hiveserver2-1`; the same query through `hive.ps1` exit 1 after 11.1 s with no output at all (stderr dropped; fixed at the close of 8j); demo-hive for the served tag exit 2 at once (`ran before`); demo-hive for the second tag started HiveServer2 itself (demo-start READY 55.8 s) and completed with exit 0 in 169.6 s; the query answered again 196.4 s after the kill with the same result; row counts equal per table; the HDFS files of the served run unchanged (21 files).
  - **Fix rounds: 2 of 2.** (1) After drill 1: the Kafka follower of the live view ended at the first failed offset request (`get_watermark_offsets` raised), so the view showed no trigger after the restart: `demo_follow.py` now writes `{"kind": "error"}` and goes on, the view prints the KAFKA lines; and the harness counted the first start of the stopped cluster as restarts (a start from stopped is no longer a restart). (2) After the first attempt of drill 2: `demo_bounded.ps1` `Invoke-Native` inside a job of `Invoke-Bounded` inherited the job's stdin and never ended (demo-hive waited 60 s for a 0.5 s call); stdin is now redirected and closed.
  - **First attempts (not the drill results):** drill 1 tag `20261223-003946` (data equal to run B; the follower ended at the restart and the harness rejected the run with its restart count; repeated after fix round 1); drill 2 harness `hive_20261223-010610` (demo-hive inside the harness job stopped with `not a demo tag` after 62.5 s, nothing started; repeated after fix round 2).
  - **Three weaknesses fixed** (fix rounds 1 and 2 above): the follower of the live view during a Kafka outage, the restart count of the harness, `Invoke-Native` inside a job.
  - **Fixed at the close of 8j (approved by the owner outside the two fix rounds, no drill rerun):** (1) the counts comparison of drill 2 is per table name and independent of the row order (`scripts/p8j_lib.py compare_counts`; a missing, extra, duplicate or different table still fails); run on the recorded outputs of drill 2 it gives equal (triggers 10, candidates 3, station health 20, predictions 1, transitions 3): the recorded verdict "not accepted" stays in `out/p8j/hive_20261223-011210_result.json`, the new verdict is beside it (`..._reverdict.json`): **drill 2 accepted after the comparison fix, on recorded data, not rerun**. (2) `scripts/hive.ps1` writes one line to stderr when the client fails (`hive.ps1: the Hive client ended with exit code <n> - the query failed or HiveServer2 is not reachable; check it with scripts\demo-start.ps1`); stdout and the exit code unchanged, no caller reads its stderr; checked with the cluster stopped: exit 1 after 16.1 s with that line, no client container left. Results of all drills: `docs/results/p8j-drills.json` (written by `scripts/p8j_results.py` from the drill logs).
  - **Difference from the expectation of the 8j prompt (accepted):** with HiveServer2 down, demo-hive did not fail: its demo-start started HiveServer2 again and it completed (exit 0). The harness had predicted this in its written expectation; the owner accepted it as the better outcome.
  - **Open (documented, not fixed):** (a) a tag whose Hive part already ran cannot be served again by demo-hive (exit 2, `ran before`): a documented limit (runbook 8.6); (b) **HiveServer2 memory was not sampled in drill 2**: inside the harness job demo-hive's sampler recorded nothing (peak 0), only the raw cgroup peaks are known, 1,398 MiB (served tag) and 1,299 MiB (second tag) of 1,536, 0 `max` events.
  - **Final checks:** 0 OOM, no unplanned restart (Kafka twice, planned, once per drill-1 run; HiveServer2 once, planned, started again by demo-hive), the only guards that fired were the planned ones, 0 `seis.*` topics, rules hash unchanged, `/seismic` listing equal to `out/p7g/k-serve_seismic_after.txt` (20,631 files, 0 removed, 0 changed, 0 foreign, 0 new), cluster stopped with demo-stop. Cited, not run: engine kill (Experiment 4, `docs/results/p7x4-fault-tolerance.json`), late data (Experiment 2, `docs/results/p7i-late-data.json`).
- **8k DONE (2026-12-23, no cluster, no job):** the exit criteria of Phase 8 checked one by one (below, with the evidence and the differences), the consolidated list "Carried to Phase 9" (Phase 9 section), the change log of Phase 8, stale status wording fixed (no history deleted), README status and demo commands, all links in README, ROADMAP, runbook and `docs/results/phase7-summary.md` checked. Runbook 8.3 got the time from the start of `demo-run` to the first trigger on screen (186.9 / 188.5 s, runs A / B, from their summaries).
- **Decisions (Q1-Q12, 2026-12-18):** Q1 per-day run ids, the 4 days of Experiment 1 (07-04 to 07-07) reused, plus a derived 14-day aggregate (host-side relabelling of the per-day rows to `p8-14d-live` / `-bounded`, labelled derived, nothing written to `/seismic`; the report states the deviation from the literal continuous reading of course section 5, namely no cross-midnight state). Q2 cluster time above 2 hours approved in blocks of at most 3 hours, one block per prompt. Q3 the 8c reuse proof runs before the blocks. Q4 scratch `p6.*` topics, `seis.*` untouched, demo topics decided in 8i. Q5 scorer for the live run of all 14 days and the bounded run of 3 sample days (reconcile 0 for all). Q6 download limit 7.0 GB, the 3 source-missing files are station gaps. Q7 harness changes (a) a prefix map for the serve stage, (b) a light listing per session and the checksum listing per block, (c) `GROUP BY run_id` Hive counts: yes, in the 8d prompt; (d) a host-CPU pre-start wait: no, log only. Q8 no 14-day runs at parallelism 1 and 4; the M6.4 speed-1 window at 40 stations only after 8e if time permits. Q9 this split. Q10 the serve export may exceed 40 minutes under all guards. Q11 two new drills, two cited. Q12 Hive query outputs saved as text, screenshots by the owner.
- **UC3** is reused (`p7-exp1c-uc3-live` / `-bounded` cover the whole catalog feed and so the 14-day window).
- **Goal:** a presentation and demo that start from a cold machine and work without manual repair (§8.2).
- **Prerequisites:** Phase 7 results; a stable cluster configuration.
- **Deliverables:**
  - Clean-start script: start the cluster, wait until healthy, check topics, tables and engine, and print a readiness summary.
  - Runbook covering start, demo steps, stop and the checks to run between steps.
  - Short-window replay for the demo: triggers and candidates arriving and queried in Hive.
  - Failure drills with expected outcomes: engine kill and restart, broker restart, late data, unavailable Hive.
- **Exit criteria** (checked in 8k, 2026-12-23; "met" only where the evidence covers the text literally):

  | Criterion | Verdict | Evidence and difference |
  |---|---|---|
  | The demo runs end to end from a cold start twice in a row without manual fixes. | **met for the cold start of 8g run a; not shown for a colder start** | 8i runs A (`20261222-231515`) and B (`20261222-232433`), one after the other, each `demo-run`, `demo-hive`, `demo-stop` with exit 0, no manual fix and no code change between them (commit `c68b7b7`, `docs/runbook.md` 8.3). Start state of both: all five seismic containers stopped by `demo-stop.ps1` just before (23:14:33 before A, 23:23:27 between A and B, compose stop exit 0 each time, local logs `out/demo/stop_*.json`), Docker Desktop running (engine reachable in 1.3 s), the machine not restarted. That is the state of 8g's "cold start 1" (run a). The colder start, Docker Desktop quit by hand and started by `demo-start.ps1`, was shown only by 8g run b, which ran `p8g-run.ps1` (producer and UC1 to the first trigger), not the full demo with UC2+UC4 and Hive. No demo run started after a reboot. |
  | Time from cold start to first visible trigger is measured and recorded in the runbook. | **met** | 8g: 314.7 s (run a) and 357.7 s (run b) to the first trigger seen by the HDFS poll (`docs/runbook.md` 4.2: "5.2 and 6.0 minutes"; ROADMAP 8g table). 8i: 186.9 s and 188.5 s from the start of `demo-run` to the first trigger on screen, runs A and B (`docs/runbook.md` 8.3, added in 8k from the run summaries). |
  | Each failure drill has been executed once and its outcome matches the runbook. | **met for broker restart and unavailable Hive (and the abort drill); not literally for engine kill and late data** | 8j: broker restart (drill 1, tag `20261223-005003`, accepted), Hive unavailable (drill 2, accepted after the comparison fix on recorded data, not rerun), abort (drill 3, accepted); `docs/results/p8j-drills.json`, commit `3351930`. Engine kill and late data were not executed as Phase 8 drills: they were cited from Experiment 4 (`docs/results/p7x4-fault-tolerance.json`, 12 runs) and Experiment 2 (`docs/results/p7i-late-data.json`), scratch runs at speed 20 on the 40-station hour, not the demo replay (decision Q11 of 2026-12-18: two new drills, two cited). "Matches the runbook": runbook 8.7 was written from the drill results, so the match holds by construction; the comparison that was made before each drill is with the expected outcome in the drill log: drill 1 as expected apart from the follower of the view (it ended at the restart, fixed in fix round 1); drill 2 as the harness expected, but unlike the 8j prompt demo-hive restarted HiveServer2 itself instead of failing (accepted as the better outcome); drill 3 as expected. |
- **Deviations:** recorded per step above (8b, 8d1 to 8d6, 8e, 8g, 8i, 8j); the ones the report must state are in "Carried to Phase 9" below.

### Phase 9: Report and submission

- **Status:** In progress (started 2026-12-23). Steps (each RISKY step stops before git):

  | # | Content | Label | Acceptance |
  |---|---|---|---|
  | 9a | coverage matrix of the course requirements, `docs/report/coverage.md` | SIMPLE | one row per requirement, judged literally, gaps ranked with the cheapest way to close each |
  | 9b | report draft, `docs/report/report.md` | SIMPLE | every section with question, method, run_id, result, scorer output, screenshot placeholder, meaning, limits; links, run ids and placeholders checked by a test |
  | 9c | Hive evidence pack: external tables in database `report` over the scratch folders, one SQL file per screenshot, `scripts/report-hive.ps1` | RISKY (code only) | no object outside database `report` changed; dropping a table never deletes data |
  | 9d | Hive session and screenshots | RISKY | every query answers, counts equal the committed results, HiveServer2 within its limit |
  | 9e | clean-clone check and archive | RISKY | setup from a fresh clone works as the runbook says; the .zip unpacks |
  | 9f | slides and full rehearsal starting with Docker Desktop closed | RISKY | demo without manual fixes |

- **9a DONE (2026-12-23, no cluster):** `docs/report/coverage.md`: 59 rows (29 met, 16 met with a deviation, 5 partial, 9 missing), the differences between the prompt's list and the assignment text, and the gaps ranked by points at risk with the cheapest way to close each (nothing carried out).
- **9b DONE as a draft (2026-12-23, no cluster):** `docs/report/report.md` (title page, summary with the main results and limits, track, spike, architecture with a Mermaid deployment diagram from the compose limits, storage and ML platform, UC1 to UC4, Experiments 1 to 6 with the demo, hardest data problems, Kafka Streams and Flink (reasoning only), limits and deviations (items 4 to 18 of the carried list), how to run, citations, appendices with the 14 live runs, run lists and aborted runs). Placeholders only `[[NAMES]]`, `[[STUDENT NUMBERS]]` and 15 `[[SCREENSHOT <id>: ...]]`. `tests/test_report.py` checks links, run ids against the committed records and the placeholder kinds; every number of its tables (296) and of its text (184) was found in the source files at the report's precision, and 32 text numbers were checked against their exact fields.
- **9c DONE (2026-12-23, no cluster, code only):** the Hive evidence pack. `sql/report/`: `ddl-tables.sql` (database `report` in its own new folder `/spike/report/report.db`, external tables `report.triggers`, `candidates`, `station_health`, `predictions`, `predictions_v2` (Avro reader schema with the defaulted field `calibration`) and `catalog_csv`), `ddl-registry.sql` (`report.model_registry`), three partition files (24 partitions registered one by one, no MSCK), and 16 screenshot queries, each with its id, title and run_id scope. Every table is EXTERNAL with `external.table.purge` false; `scripts/report_hive_lib.py guard` refuses any statement outside database `report` and every deleting statement. `scripts/report-hive.ps1`: the whole pack with a check of each output against the committed results, `-Only <id>`, and `-Interactive` / `-From <id>` for the owner's screenshot session (registers only what is missing, one query per screen of 160 x 45, waits for Enter, logs the start time of each query). Additions decided after the 9a/9b review (host only):
  - Model registry: `scripts/p9_model_registry.py` -> `docs/results/p9-model-registry.tsv` (one row per model file, generated from the versioned JSON files after the runs; status default / tested, not adopted / probe); put once into `/spike/report/model_registry`.
  - UC4 exclusions by magnitude bin and station: `scripts/p9_uc4_exclusions.py` -> `docs/results/p9-uc4-exclusions.json` from the local 6c rows with the 6d correction, checked candidate by candidate against the 6d rows; totals 269 / 8 / 1 / 0 and 60 incomplete equal the funnel.
  - Ridgecrest figure 4-17 July with the M6.4 and M7.1 as lines: `scripts/p9_ridgecrest_figure.py` -> `docs/results/p9-ridgecrest-cell-0704-0717.json` (56 slots from the local export of `p5-backtest-d1`) and `docs/figures/p9/ridgecrest_cell_0704_0717.png`.
  - Experiment 2 recall: the scorer counts only the picks of stations with a `TRIGGER_ON` (`scorer.py` lines 107-108); in cell jitter 5 / L = 1 s only 5 of 40 stations triggered, so 10 of 92 picks (0.109); 10 / 1,084 = 0.009 on the basis of the other cells (own calculation). 22 scored runs checked, no other recall affected (`scripts/p9_recall_denominators.py` -> `docs/results/p9-recall-denominators.json`).
  - Experiment 5: the 14 bounded evidence days at `local[2]` from the session logs (`scripts/p9_throughput_14d.py` -> `docs/results/p9-14day-uc1-throughput.json`: 59,301,449 messages, UC1 397-818 s a day, median 9,464 messages per second).
  - Report: reasons for the track, working language removed and terms explained at first use, section 1 rewritten for a reader outside the project; "the course reconcile tool" corrected to the project's own `src/replay/reconcile.py` (the same wording in `docs/results/phase7-summary.md` is left as written). `docs/report/coverage.md` updated: 36 met, 15 met with a deviation, 4 partial, 4 missing. Tests: `tests/test_report_hive.py`, `tests/test_p9_results.py`; 1,270 host tests pass, 1 skipped.
- **Goal:** deliver the final .zip and report (§8.2).
- **Prerequisites:** Phase 7 results; Phase 8 runbook.
- **Deliverables:**
  - Archive with code (producers, shared module, live and bounded launchers, training jobs, v2 deployment) and configuration
    (cluster and topic setup, Hive DDL, Avro schemas, rule files, model JSON files).
  - Report (PDF or Markdown) with names and student numbers; the track and why; the technology spike; a deployment diagram; how
    to run everything; one section per acceptance check (§4) and per experiment (§5), each with its `run_id`, the scorer output
    and Hive screenshots; a short discussion of the hardest data problems and what another track would have done differently;
    the honesty note on limits; data citations (SCEDC doi:10.7909/C3WD3xH1; network CI doi:10.7914/SN/CI).
  - Presentation with the live demo.
- **Optional item from Phase 4:** copy-only compaction to `/seismic_compact`: one file per table, partition and run,
  written beside the originals, which are never deleted. The copy keeps the table folder names, so an export holds either
  `/seismic` or `/seismic_compact`, never both (the scorer reads every folder named like a table). Not needed for the
  Phase 4 exit criterion (at most 60 files in a folder today).
- **Open items from Phase 6** (merged into "Carried to Phase 9" below): HiveServer2's raw cgroup reached its 1,536 MiB limit (12 `max` events, 0 OOM) in the 6e Hive stage; Kafka's exit code 137 on `compose stop` (reported, not yet measured); `p6-lat-m64-a` aborted by host power loss and not evidence (86 files in `/seismic`, no `experiment_runs` row); `p6-val2018-a` not run; both 6e runs record `2afd895-dirty`.
- **Report item from Phase 3** (item 10 of "Carried to Phase 9" below): the scorer keeps the highest `(state rank, catalog_version)` row of a candidate
  (`scorer.py` lines 129-138), not the latest one. On the Dev day (offline reference of 3a, confirmed by run `p3-live-dev-a`)
  4 candidates show a replaced match: each replacing event has a single version, published 28 hours to 3 days late, which
  cannot outrank the version 2 row of the event it replaced.

  | Candidate | Scorer shows | Latest match |
  |---|---|---|
  | `99061fe580f06c66` | 37230884 v2 | 38459167 v1 |
  | `3b36c09fb31cb387` | 37493797 v2 | 37493781 v1 |
  | `a4883ab759696d09` | 37419812 v2 | 37419804 v1 |
  | `4f68be506e6f16f5` | 37498253 v2 | 37498261 v1 |
- **Carried to Phase 9** (consolidated at the close of Phase 8, 2026-12-23, from the open items of Phases 3, 6, 7 and 8, with the Phase 5 items added so the list is complete; each item once; the per-phase lists above stay as history, and the two Phase 9 items just above, "Open items from Phase 6" and "Report item from Phase 3", are merged here):
  - **To do before submission**
    1. **Clean-clone setup check.** Run the first-time setup of runbook section 2 from a fresh clone as one sequence, including `fetch-waveforms.ps1 -Stations all`; the runbook still marks both "not yet tested from a clean clone". This is the first exit criterion of Phase 9 (the archive unpacks and runs from a clean checkout).
    2. **Hive screenshots per use case and per experiment** (Phase 7 exit criterion; decision Q12: the query outputs are saved as text, the screenshots are taken by the owner). Hive tables exist for: the contract tables of the default database over `/seismic`, which hold every run written there (the Dev runs of Phases 2 to 6 with their result files under `docs/results/`, `p5-backtest-d1`, `p6-live-dev-a`, `p6-lat-m71-a`, `p6-lat-m64-b`, and the 30 evidence run ids of Experiment 1 at 14 days; 8e: partitions registered equal the export, Hive counts equal per run id), the serving tables of Phase 4 over the bounded copies, and the scratch database `demo` (one demo run at a time; last pointed at `20261223-005003` in 8j). **No Hive table** for: Experiment 2 (`p7i*`), Experiment 3 (`p7k-*`), Experiment 4 (`p7x4-*`), Experiment 5 (`p7h-*`) and every other scratch run (7c to 7f probes and gate runs, 8c, 8g, the demo rehearsals and drill runs that were not served): they were verified on HDFS exports with the course reconcile tool, and the report must say so instead of showing a screenshot; the derived 14-day set `p8-14d-live` / `-bounded` exists only on the host (never in HDFS); `p6-val2018-a` was never run.
    3. **Demo preparation.** Before the talk: the checklist of runbook 8.1 and one completed demo run that was never served (runbook 8.6: a served tag cannot be served again, a documented limit kept by owner decision).
  - **To state in the report**
    4. **Deviations of the 14-day completion (8A):** per-day runs with a derived 14-day aggregate, labelled derived, no state across midnight (Q1), the 4 days of Experiment 1 reused after the 8c proof; `CI.CLC..HHZ` missing at the source on 07-12 to 07-14; 07-15 replayed with the tiebreak producer because of 14 duplicate chunks (8d5); the SHA-256 values of the 7g download lost, the manifest regenerated from the files (8b); `p8-0710` marked aborted by a false alarm of the row check and kept as evidence by owner decision (8d1); slow live producers on 07-08, 07-13 and 07-17 with the host CPU busy, cause unknown; the C: drop during block B3 (external, not identified) and the repartition of the drives before block B4; the 8e export folders moved after the session.
    5. **Aborted runs, not evidence** (their files stay in `/seismic`, they are never exported, registered, reconciled or scored; ids in `scripts/p8_serve.py` `ABORTED`; table in `docs/results/phase7-summary.md`): `p6-lat-m64-a` (86 files), `p7-exp1-0704-live` (518), `p7-exp1-0704-bounded` (118), `p7-exp1b-0707-live` (281), `p8-0714-bounded` (140), `p8-0715-live` (458); `p8-0715-bounded` never started; scratch-only aborts: 7i session a, 7k tag a.
    6. **Deviations of the demo (8g to 8j):** the demo window 03:17:00 to 03:22:00 with a 2-minute warm-up sent at once (a 03:19:00 start gave an early trigger and M 4.12); the M7.1 estimate 4.739 against 4.76 of `p6-lat-m71-a` (different trigger times; features not compared); the stack guard counts the producers; cold starts shown only with Docker Desktop running for the full demo (exit criteria of Phase 8); engine kill and late data cited, not drilled; demo-hive restarts HiveServer2 by itself instead of failing; HiveServer2 memory not sampled in drill 2 (raw cgroup peaks 1,398 and 1,299 MiB only); the three weaknesses fixed by the drills and the two fixes after review (ROADMAP 8j); Kafka exit 137 at every stop (item 20).
    7. **HiveServer2 memory margin:** 1,275 of 1,280 MiB in Phases 2 and 3 (limit raised to 1,536 MiB in 4c); raw cgroup at the limit in 5d (36 `max` events) and 6e (12), 0 OOM; peaks 1,396 MiB (7f run C), 1,431 (7g), 1,506 (8e, accepted as a risk for the demo), 1,328 / 1,343 (8i), 1,398 / 1,299 (8j), 0 `max` events in each of these readings from 7f on.
    8. **UC4 underestimation:** model `eew_magnitude` v1 trained on 2010-2017 (M 2.5 to 4.45), every M >= 5 event estimated between 4.45 and 4.84; v2 (a stretch) tested in Experiment 3 and not adopted (false alarms 105 to 454; the 2018 validation on matched events could not show that cost) (`docs/results/p7k-reprocessing-v2.json`).
    9. **UC1 rule v2** (ON 3.5, the Phase 2 candidate) reprocessed in Experiment 3 and not adopted; defaults stay v1.
    10. **Scorer rank rule:** the scorer keeps the highest `(state rank, catalog_version)` row, which hides 4 replaced matches on the Dev day (table above).
    11. **UC1 minima-slope deviation of run A3** (+96 MiB per 10 minutes against +20; heap flat; peak 1,603 MiB), accepted in 7f.
    12. **Hour-boundary pause of UC1** (10.6 s in run A3), cause not isolated.
    13. **Interpretation of the scorer figures**, now over 14 days (`docs/results/p8e-14day.json`): UC1 precision and recall, UC2 recall, UC4 MAE and the false alarms at 40 stations.
    14. **Reduced scope of the experiments:** Experiment 1 at 14 days, the others on one hour or one day of 2019-07-06 (decision of 2026-12-17), speed 20 for Experiments 2 and 4.
    15. **Provenance with a dirty tree:** both 6e runs record `2afd895-dirty`; the model `eew_magnitude.v1` records `0477731-dirty`; block h of 8d4 ran with the harness uncommitted.
    16. **`p6-val2018-a` not run:** the 2018 validation MAE 0.251 comes from the training rows of 6c, not from a pipeline run.
    17. **UC3 (Phase 5):** AUC below the base rate (0.793 against 0.839 in 2018, 0.880 against 0.902 in 2019); base rate 0 in 36 of the 140 cells; `region_profiles_pq` written only by scratch runs (`/seismic` holds the live predictions and side tables of UC3); the MSCK `RetryException` (`hive-register.ps1` has no retry; run C needed a third pass); the Spark container at its 2 GiB limit during the MLlib fits.
    18. **Host load and items not investigated:** host CPU 31-95 % at the start of the sessions (`vmmemWSL` cannot be read); HiveServer2 and the stack higher in 8g run b than in run a; the 10 mixed GC pauses of `p8-0716-bounded`.
  - **Optional**
    19. Copy-only compaction to `/seismic_compact` (Phase 4); a derived latest-row snapshot of the candidates to show the 4 hidden matches (Phase 3 option); the M6.4 speed-1 window at 40 stations (Q8, "if time permits", not run); the 8g hypothesis that the M4.14 at 03:17:13.5 gives no trigger because it lies in the first 30 s (the LTA window); a retry for MSCK in `hive-register.ps1`.
  - **Closed by later phases** (kept here with the evidence)
    20. Kafka exit code 137 on `compose stop` (Phases 6 and 7: "to be measured"): measured in 8g, Kafka ends after 3.6 to 3.8 s, before the 10 s grace period, OOMKilled false, the next start recovers all logs with 0 records lost (ROADMAP 8g deviation 3, runbook section 7); the same at every stop since (8i, 8j). To mention in the report as a known item.
    21. UC1 memory near the 2,048 MiB container limit at 5 stations (Phase 6): fixed in 7d (allocator arenas 2, RocksDB changelog checkpointing, 4 state partitions; `docs/results/p7d-fixes.json`); peaks 1,476 to 1,806 MiB at 40 stations under the 1,900 MiB guard in 7e to 8d, 1,176 to 1,219 MiB in the demo.
    22. Decision on the 14-day run (Phase 7): done in 8A (`docs/results/p8e-14day.json`, Phase 7 summary section "14 days"); its deviations are item 4.
    23. v2 of `eew_magnitude` and UC1 rule v2 (Phases 2 and 6): decided in 7k (items 8 and 9).
    24. Review of the HiveServer2 limit (Phases 2 and 3): 1,536 MiB since 4c (item 7).
- **Exit criteria:**
  - The archive unpacks and runs from a clean checkout following the report's instructions.
  - Every number in the report names its `run_id`.
  - Submission delivered by 30 December 2026.
- **Deviations:** none.

## 4. Dependencies and parallel work

- Critical path: 0 -> 1 -> 2 -> 3 -> 6 -> 7 -> 8 -> 9. Phase 1 gates everything else.
- Phase 5 (UC3) needs only the catalog feed, static files and the Phase 4 table and bounded-run basics, so it can run in parallel
  with Phases 2 and 3.
- Phase 4 is incremental: each use case adds its tables, and the generic parts (reconciliation, v2 mechanism, file layout) are
  built once after the Phase 1 bounded skeleton exists.
- Phase 6 starts after Phases 2 and 3 produce `PRELIMINARY` candidates; its training-row job reuses their code unchanged. Model
  format and registry come from Phase 5, so the shared parts of Phases 5 and 6 should be built once.
- Phases 7 and 8 are serial because they share the cluster and its memory budget. Report drafting (Phase 9) can start as soon as
  Phase 2 has results.

## 5. Change log

| Date | Phase | Change | Reason |
|---|---|---|---|
| 2026-12-09 | 0 | Phase 0 recorded as done (host setup, cluster runtime verified) | Baseline for the roadmap |
| 2026-12-09 | all | Roadmap created | Planning baseline for phases 1-9 |
| 2026-12-09 | 1 | Phase 1 split into 1a (runtime, replay, bounded skeleton, Avro through Hive) and 1b (recovery, timer probe, cleanup); 1a done | Keep each step verifiable; findings recorded under Phase 1 Deviations |
| 2026-12-10 | 1 | Phase 1 recorded as done: live mode, graceful and hard-kill restart, stateful timer probe, scratch cleanup | Phase 1b results and deviations under Phase 1; two open items added to Phase 4 |
| 2026-12-10 | 2 | Phase 2 split into 2a-2d; 2a done (trigger core, fixtures, real-hour reference, throughput) | Keep each step verifiable |
| 2026-12-10 | 2 | Phase 2 recorded as done: full Dev day scored, recall analysed | Phase 2d results and deviations under Phase 2; two Phase 4 open items closed for UC1 |
| 2026-12-10 | 3 | Phase 3 split into 3a-3e; 3a done (UC2 core, offline Dev-day reference) | Keep each step verifiable |
| 2026-12-10 | 3 | 3b done: UC1 can publish triggers and partition clocks to a `p3.*` topic; tables unchanged | UC2 input without a watermark or a chained operator |
| 2026-12-10 | 3 | 3c done: UC2 Spark job, live and bounded equal on the Dev hour; history in `side/candidate_transitions_avro` | The candidate contract has no event time for a step |
| 2026-12-10 | 3 | 3d done: UC2 and UC1 interrupted and resumed, UC2 rows exactly once | Required before the contract tables are written |
| 2026-12-11 | 3 | Phase 3 done: full Dev day in the contract tables, scored (UC2 matched rate 0.898, 72 false candidates a day) | Phase 3 results under Phase 3; three Phase 4 open items added |
| 2026-12-11 | 4 | Phase 4 split into 4a-4d, 4f and 4g; compaction moved to Phase 9 as optional | The largest folder holds 60 files |
| 2026-12-11 | 4 | 4a done: the sink cleanup lists uncommitted files and deletes them only on request, never below `/seismic` | It deletes files and once removed a committed one |
| 2026-12-11 | 4 | 4b done: reconciliation tool; Dev-day live and bounded runs show no difference; the run id check moved from 4c to 4b | It needs no cluster |
| 2026-12-11 | 4 | 4c done: serving tables and views over the bounded Parquet copies; HiveServer2 1,536 MiB with queries from a client container; UTC sessions | A client inside HiveServer2's container took it to 1,525 MiB |
| 2026-12-11 | 4 | 4d done: `*_ts` columns in bounded Parquet; one `experiment_runs` row per run (segments + `finalize_run`); `--live-trigger-seconds`; the Dev hour live and bounded under `/spike/phase4` equal and reconciled | Course section 7 asks for TIMESTAMP in Parquet; one row per run |
| 2026-12-11 | 4 | 4f done: `rules.v2.json` (ON 3.5) run on the Dev hour (526 triggers against 476), a view switched to v2 and back, old Avro files read with a new field only through `avro.schema.literal`; NameNode 708 MiB traced to HDFS clients inside its container | Minimal v2 and schema-evolution evidence; the real experiment is Phase 7 |
| 2026-12-11 | 4 | 4g done, Phase 4 done: the Dev day through the Phase 4 code into `/seismic` (`p4-*-dev-a`), scores equal to Phase 3e, live and bounded reconciled, 312 old files unchanged | Acceptance of Phase 4; the HDFS clients of all harnesses moved out of the NameNode first |
| 2026-12-11 | 5 | 5a done: UC3 core, shared model format, history producer; features and labels checked against the course scorer's rule on the real feed | Plan approved; no cluster needed |
| 2026-12-12 | 5 | 5b done: the UC3 Spark job live and bounded on scratch topics, reconcile extended, revision fixtures through Kafka and Spark, Hive check of `n_30d`; `max_mag_7d` and the pseudo count set to the course-literal values | The course text gives no basis for M >= 1.5 in `max_mag_7d` or for smoothing |
| 2026-12-13 | 5 | 5c done: the UC3 model trained with Spark MLlib on 2001-2017, regularization chosen on 2018, reported on 2019; the unchanged live job loads it | Reference model `forecast_m3_7d.v1` (course-literal) and `v1-5a` |
| 2026-12-13 | 5 | 5d done: `p5-backtest-d1` (2018-2019) in `/seismic`, scored with `--uc 3 --run-id` (2019 Brier skill 0.262), reconciled with a bounded run in `/spike`, read by Hive, other run ids unchanged | Acceptance of UC3; the bounded run stays in scratch, one run id in `/seismic` |
| 2026-12-14 | 5 | 5e done, Phase 5 done: five UC3 figures from the existing results, README results table, open items of Phase 5 listed | No new run, no number changed |
| 2026-12-14 | 6 | 6a done: UC4 core, default-off feature hook in the UC1 core, offline Dev-day features, membership checked against UC2 for 986 of 986 candidates | Plan approved with 6b and 6c as stop-before-git steps; no cluster used |
| 2026-12-14 | 6 | 6b done: UC4 flag in UC1, UC2+UC4 job with a placeholder model, Dev hour and Dev day through the live path, recovery cases exact, Hive; `sinks._check_same` made MAP-safe | Scratch runs only; the model is trained in 6c |
| 2026-12-14 | 6 | 6c done: training rows from the 7,962 windows through the unchanged 6a core (533 usable), MLlib OLS fit, 2018 validation MAE 0.251; model `eew_magnitude.v1` | Scratch only; 3 membership mismatches to fix in 6d |
| 2026-12-14 | 6 | 6d done: UC4 member triggers taken from UC2's own group, Dev-day run `p6-live-dev-a` in `/seismic` with `eew_magnitude` v1 (986 of 986, reconcile 0 differences, scorer MAE 0.481), Hive | `p6-val2018-a` not run; 6c exclusion counts corrected (269 / 8 / 1 / 0) |
| 2026-12-16 | 6 | 6e done: `p6-lat-m71-a` and `p6-lat-m64-b` at `--speed 1` into `/seismic` (reconcile 0 differences, alert 18.6 s after the origin for both events, blind zone Ridgecrest and Trona), Hive; UC1 container peak 2,014 / 2,004 MiB measured limit; `p6-lat-m64-a` aborted by host power loss | Power watchdog added after the abort; the 1,950 MiB gate was breached and accepted as run |
| 2026-12-16 | 6 | 6f done, Phase 6 done: four figures (estimate against catalog magnitude, error and alerts by magnitude bin, latency by run) from the committed results, README results table, underestimation stated as measured, open items carried to Phases 7 and 9 | No run, no cluster, no new number |
| 2026-12-16 | 7 | Phase 7 plan approved (7a-7l, UC1 memory and lag first); 7a: provenance of the Kafka 137 line corrected; 7b: analysis of the existing UC1 logs and the 7c probe design | Fixes wait for a measurement; no run, no cluster |
| 2026-12-17 | 7 | 7c UC1 probe: instrumentation off by default, sweeps, a real-speed run and station runs on scratch; batch cost is per batch, native allocator arenas hold most of the unexplained memory; 40-station rate corrected to 49.5 messages/s | Measure before changing; no fix applied |
| 2026-12-17 | 7 | 7d UC1 fixes measured: allocator arenas capped at 2, RocksDB changelog checkpointing and 4 state partitions are the UC1 defaults (peak 1,544 / 1,558 MiB at 5 / 40 stations); the lag misses the gate (5.86 s median) until the Kafka read wait is cut (1.5 s median, option adopted on 2026-12-17, off until 7e prep) | Real speed lost 2.8 s a batch in the Kafka read stage; the gate decision was taken on 2026-12-17 (see Phase 7 status) |
| 2026-12-17 | 7 | 7e: the UC1 fetch wait of 10 ms is the default (same rows as the 279b7ec replay); 2019-07-04 data for the 40 stations (465.7 MB, 40 files valid); 40-station UC1 drains 7,100 messages/s (11,522 steady) at max speed; the real-speed chain at 40 stations: UC1 peak 1,476 MiB, lag 1.54 / 2.88 s median / p95, UC2+UC4 peak 1,714 MiB | The 24.9 s lag of 7d was a pause of the input at the hour boundary, not UC1; the 7d day estimate (56 + 20 minutes) is replaced by 25-43 minutes a day; the strict minima-slope reading fails (-93, a fall) |
| 2026-12-17 | 7 | 7f: 40-station full-chain hour at speed 1: with the producers at 768m and no HiveServer2 the hour-boundary pause is 11-14 s (255 s at 512m in run A); lag 1.34-1.49 s median, 2.4-2.6 s p95; defaults changed: producers 768m, UC1 driver heap 640m; A3 (the defaults) passes every gate item except the minima slope (+96 MiB per 10 minutes; UC1 peak 1,603, stack 5,545 MiB), accepted as a documented deviation (2026-12-17); harness: samplers cover the whole run, UC1 memory guard at 1,900 MiB; run C (the full day 2019-07-04 at max speed): the live chain 401 s, bounded 432 s, UC3 633 + 381 s, reconcile 0 differences, UC1 peak 1,758 MiB; the UC3 Hive registration (MSCK of 730 partitions) failed in pass 2 as in 5d and was complete and counted (408,800 rows) in pass 3; HiveServer2 peak 1,396 of 1,536 MiB, 0 `max` events | Run A's slowdown (HiveServer2 on, 512m producers, no VM readings) stays unproven; the heap is not what rises in A3 (heap after GC flat near 110 MiB); the sampler covers 55 of the 60 data minutes |
| 2026-12-17 | 7 | 7g preparation: data of 2019-07-05 and 07-07 (1,024.8 MB, ObsPy-valid, manifest not committed); batched partition registration judged by the partition count (no blind retry); harness `p7g.ps1` with the 7f guards and a `/seismic` append-only listing diff; scratch smoke passed (18.8 min of cluster time, above the 10 asked) | Prepares Experiment 1 (4 days, 40 stations) and Experiment 6; the run itself needs its own go |
| 2026-12-18 | 7 | 7l done, Phase 7 done: `docs/results/phase7-summary.md` (one section per step 7a-7k and per experiment, aborted runs, current defaults); status lines and the carried list | Documentation only; no run, no cluster, no new number |
| 2026-12-18 | 8 | Phase 8 plan approved (Q1-Q12); 8a scope amendment (8A 14-day completion, 8B demo hardening); 8b download of doy 189-198 (397 files, 4.78 GB); 8c reuse proof (all 9 tables row-equal to `p7-exp1b-0706-bounded`); 8d harness | Phase 7 had cut the 14-day run to 4 days |
| 2026-12-18 to 2026-12-22 | 8 | 8d1 to 8d6: 2019-07-08 to 07-17 into `/seismic` in four blocks (two aborted runs, the 07-15 tiebreak producer); 14 of 14 days, 30 evidence run ids | One block per approval, each under its guards |
| 2026-12-22 | 8 | 8e serve and host scoring (Hive counts equal the export, reconcile 0, derived 14-day set), 8f results JSON and figures: 8A done; 8g clean start (`demo-start.ps1`, `demo-stop.ps1`, two cold starts); 8h runbook | Evidence for the 14 days; a demo that starts without manual repair |
| 2026-12-23 | 8 | 8i demo replay (`demo-run.ps1`, `demo-hive.ps1`; runs A and B accepted; 8g reference committed); 8j failure drills (Kafka restart, Hive unavailable, abort; two fix rounds, two fixes after review; `docs/results/p8j-drills.json`) | Demo and drills of the Phase 8 deliverables |
| 2026-12-23 | 8 | 8k done, Phase 8 done: exit criteria checked one by one (two with a stated difference), the consolidated list "Carried to Phase 9", README status and demo commands | No run, no cluster; one failing Hive client call in 8j close |
| 2026-12-23 | 9 | Phase 9 started (9a-9f); 9a coverage matrix `docs/report/coverage.md` | The report needs one section per acceptance check and experiment |
| 2026-12-23 | 9 | 9b report draft `docs/report/report.md` with `tests/test_report.py` | Draft for review; screenshots, names and numbers still open |
| 2026-12-23 | 9 | 9c Hive evidence pack (`sql/report/`, `scripts/report-hive.ps1` with `-Interactive`), model registry, UC4 exclusions, Ridgecrest figure, recall denominators, 14-day throughput; report corrections | Code and host files only; the Hive pass and the one-day Experiment 5 run follow in 9d |
