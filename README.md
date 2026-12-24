# Seismic Pulse

A Kappa pipeline for earthquake detection, forecasting and early magnitude estimation, built for the
High Performance Data Processing term project. Two weeks of 2019 Ridgecrest seismometer data are replayed through
Kafka; results are written to HDFS and queried through Hive.

Status (2026-12-24):
- **Done:** all four use cases (UC1 station triggers, UC2 event candidates, UC3 7-day forecasts, UC4 early magnitude) and the
  six experiments. The evidence is 14 days (2019-07-04 to 07-17, 40 stations, one live and one bounded run per day), written to
  HDFS, queried in Hive and scored with the course scorer.
- **Results:** the report [docs/report/report.md](docs/report/report.md), the requirement-by-requirement check
  [docs/report/coverage.md](docs/report/coverage.md), and the result files in `docs/results/`.
- **Group:** Tuğra Hekimoğlu (05230000391) and Burak Efe Yıldız (05240000812), named in the report and on the title slide.
- **Submission:** the 16 Hive screenshots are in the report; its PDF is built by `scripts/report-pdf.ps1` (not committed) and
  goes with the files of the final commit into the submission archive (2026-12-24).
- **Open:** a full rehearsal of the talk by the owner (interview on 30 December). The slides, the talk plan and likely questions
  are in `docs/presentation/`.
- **Setup from a clean clone:** tested on the same computer on 2026-12-24, without starting the cluster (runbook section 2).
- **How to run it:** the [runbook](docs/runbook.md) covers setup, daily start and stop, the jobs, the scorer, Hive, troubleshooting
  and the demo. Phases, decisions and the change log are in [docs/ROADMAP.md](docs/ROADMAP.md).

## Demo

The M7.1 of 2019-07-06 at real speed on the 5 Dev stations, then the same rows in Hive (scratch only: topics `p6.demo-<tag>.*`,
files below `/spike/demo/<tag>`, Hive database `demo`):

```powershell
.\scripts\demo-run.ps1      # the live part without Hive: cluster READY, both jobs, the producers, the live view
.\scripts\demo-hive.ps1     # metastore and HiveServer2, external tables of database demo, the prepared queries
.\scripts\demo-stop.ps1     # stop the cluster
```

Preparation, what appears on screen and when, what to say, the fallback and what to do if something fails: [runbook section 8](docs/runbook.md#8-demo).

## Prerequisites and course package

Requirements (Windows, Docker Desktop, the WSL memory cap, free disk, Python), where the course package and the data go, and the
check of the course package are in the [runbook](docs/runbook.md), sections 1 and 2.

## Python environment

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
```

ObsPy-dependent code runs in Linux containers; Windows Smart App Control blocks its native extension.
The scorer, `fastavro` and `pyarrow` work in the Windows environment. To run the helper tests in a Linux container:

```powershell
docker run --rm -e PYTHONDONTWRITEBYTECODE=1 -e PIP_CACHE_DIR=/cache/pip `
  -v "${PWD}:/work:ro" -v "${PWD}/out:/out" -v "${PWD}/cache/pip-linux:/cache/pip" `
  python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 `
  sh -c 'python -m venv /tmp/venv && /tmp/venv/bin/pip install -r /work/requirements.txt && cd /work && /tmp/venv/bin/python -m pytest -q -p no:cacheprovider course-assets-v1/seismohelpers/python/tests'
```

(`out/` and `cache/pip-linux/` must exist; both are ignored by git.)

## Running the cluster

Kafka 4.1 (KRaft), HDFS 3.4, Hive 4.0.1 from `course-assets-v1/docker/docker-compose.yml`, extended by
`docker/compose.override.yml`: named volumes for all state, healthchecks with ordered start, memory limits, a NameNode
format guard. Always use the wrapper, which sets the project name `seismic` and loads both files:

```powershell
.\scripts\compose.ps1 config -q      # validate
.\scripts\compose.ps1 up -d --wait   # start and wait until healthy
.\scripts\compose.ps1 ps
.\scripts\compose.ps1 stop           # halt, keep containers and data
```

A start waits until every service reports healthy (about one minute on a warm machine). All state lives in four named
volumes (`seismic_kafka-data`, `seismic_namenode-data`, `seismic_datanode-data`, `seismic_metastore-db`), so `stop`
followed by `start` keeps Kafka topics, HDFS files and Hive tables.

Apply the course contract to Hive once, after the first start (the DDL is not idempotent):

```powershell
docker exec seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -n hive -f /contract/contract.hql
```

Then create the tables beside the contract and register the partitions. Repeat it whenever a job has written a new day or
rule version; it only adds what is missing:

```powershell
.\scripts\hive-register.ps1
```

It creates the history side table (`sql/uc2_transitions.sql`) and the serving layer (`sql/serving.sql`): the bounded
Parquet copies as `triggers_pq`, `candidates_pq` and `station_health_pq` (same columns as the Avro tables), the views
`*_pq_v` whose `*_ts` columns are UTC `TIMESTAMP`s beside the epoch milliseconds (the files of bounded runs since Phase 4d
hold them; for older files the views derive them), and `experiment_runs_by_run`, one row per `run_id`.
`.\scripts\check-serving.ps1 -Name <name>` queries all of it several times while recording the memory of HiveServer2 and
the metastore, and `scripts/check_serving.py` compares the results with an export and with `/seismic` listings taken
before and after.

Every Hive query of these scripts (`scripts/hive.ps1`) runs in a throwaway client container (the Hive image on the compose
network, 512 MiB, `-Xmx256m`, removed afterwards) in a session with `hive.local.time.zone=UTC`. HiveServer2 has 1,536 MiB
for itself: its JVM alone takes about 1.3 GiB, so a client inside its container does not fit.

Never use `down -v`, `docker volume rm` or `prune` on these volumes unless you want to lose all cluster data.
`down` removes the containers but keeps the volumes, and the wrapper refuses it without `-Force`.

Deliberate reset (loses all Kafka topics, HDFS data and Hive tables; the contract must be applied again):

```powershell
.\scripts\compose.ps1 down -Force -v
.\scripts\compose.ps1 up -d --wait
```

Host ports: Kafka 9092, HDFS UI 9870 and RPC 8020, HiveServer2 10000
(UI 10002); override with `KAFKA_PORT`, `HDFS_UI_PORT`, `HDFS_RPC_PORT`, `HIVE_PORT`, `HIVE_UI_PORT`.

The HDFS DataNode port is not published, so engines that write to HDFS must run inside the compose network.

## Replay and Spark jobs

Run from the project root in PowerShell with the cluster up (`.\scripts\compose.ps1 up -d --wait`). The plan and status of
each phase are in `docs/ROADMAP.md`.

1. Images, once. The Linux replay image: `docker build -f docker/replay/Dockerfile -t seismic-replay:1 .`. The Spark image
   needs the Kafka and Avro jars that Spark does not ship: `.\scripts\spark-jars.ps1` resolves them with Maven and puts the
   five jars of `docker/spark/jars.lock` into `cache/jars`, checked by SHA-256. Then
   `docker build -f docker/spark/Dockerfile -t seismic-spark:4.0.2 .` (runbook section 2, step 4).
2. Prefetch the Dev-tier waveforms, resumable (93 MiB, 98 MB): `.\scripts\fetch-waveforms.ps1`.
3. Replay into scratch topics. Only topics named `p1.*` are accepted; the real replay-set topics are never written by these
   scripts. A dry run (`--out`) writes the messages to a file instead of Kafka and gives the expected counts and fingerprint:

   ```powershell
   $wz = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + 5000
   .\scripts\replay.ps1 run_producer waveform p1.seis.waveform.chunks --bootstrap kafka:19092 --stations dev `
       --start 2019-07-06T03:00:00Z --end 2019-07-06T04:00:00Z --speed max --align-at 2019-07-06T03:00:00Z `
       --wall-zero $wz --log /out/replay/waveform_log.jsonl --cache /cache
   .\scripts\replay.ps1 verify_topic --topic p1.seis.waveform.chunks --compare /out/replay/waveform_dryrun.jsonl
   ```

4. Spark job, bounded (the same query runs live with `--mode live`). Each run writes to its own `run_id=<id>` folder, because a
   file-sink directory that has already committed a batch silently skips a new run's batch:

   ```powershell
   .\scripts\spark-submit.ps1 phase1_chunk_index --mode bounded --topic p1.seis.waveform.chunks
   ```

5. Hive: create the scratch tables once with `.\scripts\hive.ps1 -File sql\phase1_spike.sql`, register new partitions with
   `.\scripts\hive.ps1 -Query 'MSCK REPAIR TABLE spike.chunk_index_runs_pq'`, then query, for example
   `.\scripts\hive.ps1 -Query 'SELECT run_id, count(*) FROM spike.chunk_index_runs_pq GROUP BY run_id'`.
6. Avro through Hive: `.\scripts\spark-submit.ps1 phase1_avro_probe`, then `.\scripts\check-avro-probe.ps1`. Avro is written with
   the `deflate` codec so that the course scorer's reader needs no extra package.

7. Live mode, recovery and the timer probe (Phase 1b). `.\scripts\recovery-test.ps1 -Name x -Speed 20 -Action graceful|kill|none`
   replays into its own scratch topic, runs the live chunk index, interrupts it (stop file between micro-batches, or
   `docker kill`), resumes it with the same `--run-id`, and compares the Hive result with the producer dry run. On resume the
   launcher lists data files the sink's commit log does not name (written by a batch that was killed before its commit);
   Hive reads the directory, not the log, so those rows appear twice until the files are gone. `--reconcile-delete`, which
   this test passes, deletes them; it is refused below `/seismic`, and when the log cannot be fully read.
   `.\scripts\spark-submit.ps1 phase1_timer_probe --mode bounded|live` runs the stateful event-time timer probe
   (`transformWithStateInPandas`). Peak memory: `scripts/sample-stats.ps1` and `python scripts/summarize-stats.py <csv>`.
   Scratch tables with an empty run folder need `SET hive.msck.path.validation=skip;` before `MSCK REPAIR TABLE`
   (`hive-register.ps1 -Tables spike.<table>` does that).

Settings live in `conf/rules.v1.json` (tagged `rule_version=v1`). Every job of a run leaves a row of its own in
`<output_root>/side/experiment_run_segments` when it ends. After the last job, `finalize_run` writes the run's single
`experiment_runs` row (`part-<run_id>.parquet`) from them:

```powershell
.\scripts\spark-submit.ps1 finalize_run --run-id <run id> --output-root /seismic --work-root /spike/phase4
```

It fails if the jobs disagree on a value (code commit, replay offset, ...), and a second call changes nothing. Runs before
Phase 4d have one `experiment_runs` row per job; the Hive view `experiment_runs_by_run` shows both kinds as one row per run.

## UC1 station triggers

The trigger logic (reorder buffer, band-pass and STA/LTA of the course helpers, triggers, station health) is
`src/seismic/uc1.py`, plain Python without Spark. Thresholds and the default lateness are the `uc1` section of
`conf/rules.v1.json`.

- Unit tests (ordering fixtures, state round trips, re-chunking), from the project root:
  `.\.venv\Scripts\python -B -m pytest -q -p no:cacheprovider tests`
- Offline reference on real data (replay image): the helpers run over the unchunked trace must give the same ON/OFF
  times as the core fed chunk by chunk, and the core is timed:
  `.\scripts\replay.ps1 reference_uc1 --start 2019-07-06T03:00:00Z --hours 1`

Running the job (cluster up; scratch topics `p2.*` only):

- `.\scripts\spark-submit.ps1 uc1_triggers --mode bounded --topic p2.hour.waveform.chunks` (`--mode live` for the
  continuous query). Live output is Avro under `<output_root>/live/`, bounded output Parquet under
  `<output_root>/bounded/`; `uc1.output_root` is a scratch path unless `--output-root` is given.
- Bounded Parquet files hold a `*_ts` TIMESTAMP column (UTC, microseconds) beside every `_ms` point in time, written with
  the table (`src/seismic/timecols.py`); the `_ms` columns stay BIGINT, which the scorer reads, and the Avro tables are
  unchanged. A live run's `--live-trigger-seconds N` (default 10, `sink.live_trigger_seconds`) sets the time between two
  micro-batches, and so how often files are rolled: one file per table with rows per micro-batch.
- The tables are not written by Spark's file sink: each micro-batch is staged outside the table directories and every
  file is renamed to `part-<run_id>-b<batch>`. A batch processed again after a crash keeps the existing files (after
  comparing their rows), so nothing in a table is deleted or overwritten.
- `.\scripts\uc1-fixtures.ps1 -Tag a`: the five ordering fixtures through Kafka and Spark, L = 1 s and 5 s.
- `.\scripts\uc1-hour.ps1 -Tag a`: one real hour, bounded against live and against a failed and resumed run, and the
  scorer with live and bounded copies in one export.
- `.\scripts\uc1-recovery.ps1 -Name g1 -Action graceful|kill|kill-publish`: the live job interrupted while the replay of
  that hour is still arriving, then resumed. Compare the result with a bounded run of the hour:
  `python src/replay/compare_uc1.py runs --export out/export/<export> --a <bounded run> --b p2-uc1-g1`.
- Offline detectors against a run: `.\scripts\replay.ps1 reference_uc1 --events /out/logs/events.json`, then
  `python src/replay/compare_uc1.py reference --export out/export/<export> --run <run> --events out/logs/events.json`
  (exact ON/OFF times of the course helpers; ObsPy's own detector within 20 ms).

Publishing triggers for UC2: `--triggers-topic p3.<name>` (a topic with one partition, created beforehand) makes the job
write, after each micro-batch's table files, the triggers and then one progress record per input partition holding its
event-time clock. This is at-least-once; the tables are the same with or without it. `--work-root /spike/phase3` moves the
checkpoint and staging directories. `.\scripts\uc1-publish.ps1 -Data hour|day -Tag a` runs both modes with and without
publishing, compares the tables row by row with each other and with the Phase 2 runs, and checks the topic
(`src/replay/check_publish.py`).

Full Dev day into the contract tables, and its score:

1. Replay, as above, with `--start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z` into `p2.dev.waveform.chunks`
   (about 1.47 million messages), and a dry run with `--out` to verify the topic.
2. `.\scripts\spark-submit.ps1 uc1_triggers --mode live --topic p2.dev.waveform.chunks --run-id <id> --output-root /seismic --replay-log /out/replay/<log>.jsonl --stop-at-offset-sum 1468800`
   and the same with `--mode bounded` and another run id (without the last option).
3. `.\scripts\export-hdfs.ps1 -Path /seismic -Name <name>`, then
   `python -B src/replay/score_uc1.py --export out/export/<name> --run-id <id> --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z`
   writes `docs/results/<id>.json` (course scorer output plus F1 and the run's provenance row).
4. Missed picks by cause: `src/replay/diagnose_uc1.py` in the replay image (see its header).

## UC2 event candidates

The association, catalog matching and candidate lifecycle are `src/seismic/uc2.py`, plain Python without Spark; its
settings are the `uc2` section of `conf/rules.v1.json` and its rules are described at the top of the file.

The job `src/jobs/uc2_candidates.py` runs that core over two topics, UC1's derived trigger topic and the catalog feed
(`--triggers-topic`, `--catalog-topic`, both `p3.*`), live or bounded. It writes `candidates_avro` and two side tables,
`side/candidate_transitions_avro` (every step of every candidate with its event time) and `side/late_triggers`. A bounded
run needs a closed trigger topic: after UC1 has finished, `replay.ps1 feed_uc2 --topic <topic> --end-of-input`.

- `.\scripts\uc2-fixtures.ps1 -Tag a`: the course catalog fixtures and a lifecycle case through Kafka and Spark.
- `.\scripts\uc2-hour.ps1 -Tag a`: the Dev hour, live (replay at 20x, UC1 and UC2 side by side) and bounded; both are
  compared with the core run offline and with each other. It needs the catalog dry run below, and keeps Windows from
  sleeping while it runs.
- `.\scripts\uc2-hive.ps1 -Tag a`: that run's history side table through Hive, with fetch-only queries.
- `.\scripts\uc2-day.ps1 -Tag b`: the full Dev day into the contract tables under `/seismic` (append only), live and
  bounded, UC1 and UC2 under one run id per mode. `scripts/check_uc2_day.py` then checks the export (counts, repeats,
  schema, UC1 unchanged, and from `scripts/list-seismic.sh` listings that nothing existing changed),
  `src/replay/score_uc2.py` writes `docs/results/<run_id>.json` (`--uc 1,2`), and `.\scripts\uc2-hive-day.ps1` counts
  the rows in Hive and shows example histories (`sql/uc2_transitions.sql` declares the history table).
- `python -B scripts/check_scorer_rank.py <new directory>`: which row of a candidate the course scorer uses.
- `.\scripts\uc2-recovery.ps1 -Tag a -Source b`: UC2 interrupted (graceful stop, `docker kill` at the start of a batch, mid-batch
  and between the renames of one batch, injected failure) and a UC1 killed between publishing a batch and committing it, so that the
  trigger topic holds repeated messages; every resumed run must hold exactly the rows of an uninterrupted one
  (`scripts/check_uc2_recovery.py`). It uses the topics of the hour run tagged `-Source`.

Offline reference on a UC1 run (host; `catalog_producer.py --out` writes the catalog feed without Kafka):

```powershell
.\.venv\Scripts\python -B course-assets-v1\producers\catalog_producer.py --start 2019-07-06T00:00:00Z `
    --end 2019-07-14T00:00:00Z --out out\replay\p3_catalog_dryrun.jsonl --log out\replay\p3_catalog_dryrun_log.jsonl
.\.venv\Scripts\python -B src\replay\reference_uc2.py --export out\export\<export> --uc1-run <run> `
    --catalog out\replay\p3_catalog_dryrun.jsonl --out out\p3\<name> --start 2019-07-06T00:00:00Z --end 2019-07-07T00:00:00Z
```

It fails unless the latest row of every candidate agrees with the course scorer's matching over the final catalog.

## Phase 4d: the Dev hour into scratch tables

`.\scripts\p4-hour.ps1 -Tag a` runs the Dev hour 03:00-04:00 live (replay at 20x, UC1 with `--live-trigger-seconds 15`
publishing its triggers, and UC2) and bounded into `/spike/phase4/hour-<Tag>` with scratch topics `p3.p4d.*`, finalizes both
runs twice, reports list-only (`jobs/sink_report.py`) on the sink folders of Phase 1, exports the folder and runs the host
checks (offline core, `reconcile.py`, `check_timestamps.py`). `.\scripts\p4-hive.ps1 -Tag a` reads the result through Hive in
a UTC session, and
`python -B scripts\check_p4d.py --tag a --export out\export\p4d-hour-a --out out\logs\p4d_a_verdict.json` gives the verdict.
Neither writes under `/seismic` or to the topics `seis.*`. Keep other programs from holding `out/logs/p4d_<Tag>_events.txt`
open while the first one runs: it cannot append to a file that is open elsewhere.

## Phase 4f: v2 rules and schema evolution

`conf/rules.v2.json` is `rules.v1.json` with `rule_version` "v2" and the trigger-on threshold 3.5 instead of 4.0.
`.\scripts\p4-v2.ps1 -Tag a` runs UC1 with it (`--config /work/conf/rules.v2.json`) on the Dev hour from the earliest offset of
the Phase 4d source topic into `/spike/phase4/hour-f-<Tag>` and samples the NameNode meanwhile (needs kafka, namenode and
datanode only). `.\scripts\p4-v2-hive.ps1 -Tag a` then compares v1 and v2 in scratch tables, switches the view
`spike.triggers_current` from v1 to v2 and back, and reads synthetic Avro files of two schemas (`scripts/p4_evo.py`) through
`spike.predictions_evo`. Neither writes under `/seismic` or to the topics `seis.*`.

HDFS commands run in a throwaway client container, not in the NameNode's: `.\scripts\hdfs-client.ps1 -Script list-hdfs.sh
-Path /spike/phase4 -Out out\logs\x.txt` (also `list-seismic.sh`, `hdfs-exists.sh`). A `docker exec seismic-namenode-1 hdfs ...`
starts a client JVM inside the NameNode's 768 MiB cgroup and can take it close to its limit. Every harness now uses the client
container: `-Command '<command line>'` runs a line such as `hdfs dfs -ls -R x | grep y` (output with errors), and
`.\scripts\export-hdfs.ps1` copies a folder to `out\export\<Name>` through a bind mount.

## Phase 4g: the Dev day through the Phase 4 code

`.\scripts\p4-day.ps1 -Tag a` writes the full Dev day into `/seismic` as `p4-live-dev-<Tag>` and `p4-bounded-dev-<Tag>` (UC1
publishing its triggers and UC2 live, then the bounded twin, then `finalize_run` for each), with checkpoints in `/spike/phase4`
and the derived topics `p3.dev.p4live-<Tag>.triggers` and `p3.dev.p4bounded-<Tag>.triggers`. It refuses a tag whose run ids,
topics or checkpoints exist, stops if the tree is not clean (every run records its commit), keeps Windows awake, lists and
exports `/seismic`, starts the Hive services after the Spark jobs, registers and queries the serving layer in a UTC session, runs
the host checks (`check_uc2_day.py`, `reconcile.py`, `check_timestamps.py`, `score_uc2.py` for both runs) and ends with
`scripts/check_p4g.py`, the verdict. A failed run leaves its rows (the tables are append only); the next attempt needs a new tag. `p4-live-dev-a` and `p4-bounded-dev-a`
(code commit `d7c0957`) passed every check; their scores are `docs/results/p4-*-dev-a.json`, equal to those of Phase 3e.

## Phase 5a: UC3 core

`src/seismic/uc3.py` is the whole of UC3 without Spark: it reads the catalog feed (publications and 6-hourly slot ticks) and returns
the features of the 140 cells at every slot, the forecasts of the models it is given, the labels decided 14 days later and the
evaluation of both. `src/seismic/mlplatform.py` holds the model JSON format and the one `score()` function (also for UC4).
`src/replay/catalog_history.py` writes the feed without heartbeats into a scratch topic `p5.*` (for 2000-01-01 to 2019-06-04); the
reference producer, unchanged, takes over from 2019-06-04. `python -B scripts/check_uc3_core.py --out docs/results/p5a-uc3-core-check.json`
runs the core over the real feed and compares features (200 random slots and the first live slot, all cells) with a stateless
numpy recomputation and the labels of 2018 and 2019 with the course scorer's rule.

## Phase 5b: the UC3 job

`src/jobs/uc3_forecast.py` runs the UC3 core in Spark over a scratch topic `p5.*` that holds the whole catalog feed (`--window` names a
window of `conf/uc3.v1.json`; `--model` a model JSON): live into `.../live/predictions_avro` (Avro), bounded into `.../bounded/` (Parquet,
also `region_profiles_pq`), and the side tables `side/uc3_labels` and `side/uc3_evaluation`. `.\scripts\p5b.ps1 -Tag b -Stage probe|main|hive`
times a probe, builds the topic (history producer, then the reference producer), runs live and bounded, the revision fixtures
(`scripts/p5b_fixtures.py`) and the Hive check; `python -B scripts\check_p5b.py --tag b --export out\export\p5b-b --out ...` gives the verdict and
`reconcile.py --uc3` compares the live and the bounded run (slot features and forecasts). `scripts/p5b_extrapolate.py` turns a probe log into run
times. The parameters of the features are in `conf/uc3.v1.json`: `max_mag_7d` over every event and no smoothing of the long-term rates, as the
course text says; the values of Phase 5a are an override.

## Phase 5c: training the UC3 model

`src/jobs/uc3_training_set.py` runs the same core and the same Spark query as the forecast job over the whole feed and writes the training
rows (`uc3_train_features`, `uc3_train_labels`, Parquet, one partition per month, resumable with the same run id); `--override` runs it with
the Phase 5a parameter values. `src/jobs/uc3_train.py` fits Spark MLlib `LogisticRegression` on 2001-2017 (log1p of the counts, times and
ratios, then a scaling by mean and standard deviation, five L2 strengths). `scripts/p5c_evaluate.py` does everything that needs a choice on the
host from those rows: it checks the training rows (50 random slots against a stateless recomputation, every label against `scorer.labels`),
chooses the regularization on 2018 only and writes `conf/models/forecast_m3_7d.<version>.json` and the metrics JSON of 2018 and 2019. Order:
`.\scripts\p5c.ps1 -Tag c1 -Stage time|topic|features|train|export|live` (`-Set lit|5a`), `scripts/p5c_extrapolate.py` (run time from the timing
run), `scripts/p5c_evaluate.py`, `scripts/p5c_check_live.py` (the live job loaded the model).

## Phase 5d: the UC3 acceptance run

`.\scripts\p5d.ps1 -Tag d1 -Stage check|topic|slice|main|hive` runs the unchanged live job (`src/jobs/uc3_forecast.py`) with the trained model
`forecast_m3_7d.v1` over the window `backtest` (2018-2019: 140 cells x 2,920 slots = 408,800 forecasts) on a scratch topic `p5.*` and writes
into `/seismic` under the run id `p5-backtest-d1` (append only; `finalize_run` writes its `experiment_runs` row). A bounded run of the same
query goes to a scratch folder under `/spike/phase5d` (not `/seismic`) so that live and bounded can be reconciled. `scripts/p5d_overlap.py`
shows that on 2019-06-04 to 2020-01-15 the history producer's JSON equals the reference producer's (heartbeats dropped), `scripts/p5d_extrapolate.py`
turns a 181-day slice into a run time, and `python -B scripts\check_p5d.py --tag d1 ...` gives the verdict (scorer `--uc 3 --run-id`, Hive
against Spark, other run ids unchanged, reconcile, memory). Evidence: `docs/results/p5d-*-d1.json`, `reconcile-p5d-d1.json`.

## Phase 5e: UC3 results and figures

Scorer output for `p5-backtest-d1` (`docs/results/p5d-score-p5-backtest-d1.json`; log loss and AUC are host numbers over the same rows,
`p5d-metrics-p5-backtest-d1.json`; they equal the offline numbers of Phase 5c to 1e-9). Model: `forecast_m3_7d.v1`, course-literal features,
fitted on 2001-2017, regularization chosen on 2018, no tuning on 2019.

| Year | Cell-slots | Positives | Brier | Brier, base rate | Brier skill | Log loss | Log loss, base rate | AUC | AUC, base rate |
|---|---|---|---|---|---|---|---|---|---|
| 2018 | 204,400 | 2,365 | 0.01113 | 0.01563 | 0.288 | 0.0541 | 0.0649 | 0.793 | 0.839 |
| 2019 | 204,400 | 4,165 | 0.01477 | 0.02000 | 0.262 | 0.0646 | 0.0763 | 0.880 | 0.902 |

The model beats the base rate in Brier score and log loss in both years but ranks cells worse than the base rate does (AUC below the
base rate's in both years); the base rate is exactly 0 in 36 of the 140 cells with the course-literal definition. Figures
(`python -B scripts/p5e_plots.py`, which reads only the result files and the export of the `/seismic` rows; `tests/test_p5e_plots.py` checks
that every number in a figure text is a value of those files):

| Figure | Content |
|---|---|
| [`fig1_reliability_2019.png`](docs/figures/uc3/fig1_reliability_2019.png) | Reliability diagram, 2019: model and base rate, with the cell-slots per bin |
| [`fig2_skill_and_log_loss.png`](docs/figures/uc3/fig2_skill_and_log_loss.png) | Brier skill and log loss for 2018 and 2019, course-literal and 5a parameter sets |
| [`fig3_roc_2019.png`](docs/figures/uc3/fig3_roc_2019.png) | ROC curve 2019, model and base rate |
| [`fig4_ridgecrest_cell_2019.png`](docs/figures/uc3/fig4_ridgecrest_cell_2019.png) | Forecast and base rate of the Ridgecrest cell `35.5_-118.0` in 2019, with a zoom on 27 June to 18 July |
| [`fig5_map_after_m64.png`](docs/figures/uc3/fig5_map_after_m64.png) | Forecast of the 140 cells at the first slot after the M6.4 (2019-07-04 18:00 UTC) |

## Phase 6f: UC4 results and figures

Scorer output of the three UC4 runs (`--uc 2,4`, model `eew_magnitude` v1: a linear model of three P-wave features, alert at an estimate of 4.0 or more, fitted in
Phase 6c with no tuning; files `docs/results/p6d-scorer-uc4-p6-live-dev-a.json`, `p6e-scorer-p6-lat-m71-a.json`, `p6e-scorer-p6-lat-m64-b.json`). The first run is a
max-speed day, so its latencies mean nothing; the other two are real-speed (`--speed 1`) hours.

| Run | Window | Predictions | MAE | Hits | Misses | False alarms | Scoring latency, median / p95 (s) | End to end, median / p95 (s) |
|---|---|---|---|---|---|---|---|---|
| `p6-live-dev-a` | 2019-07-06, max speed | 986 | 0.481 | 12 | 60 | 5 | 9.16 / 14.10 | 9.62 / 14.70 |
| `p6-lat-m71-a` | 2019-07-06 02:45-03:45, speed 1 | 40 | 0.598 | 5 | 35 | 4 | 2.94 / 7.49 | 7.58 / 10.33 |
| `p6-lat-m64-b` | 2019-07-04 17:00-18:00, speed 1 | 26 | 0.435 | 1 | 4 | 0 | 3.14 / 8.63 | 3.84 / 9.56 |

On the 2018 validation rows (32 rows, `docs/results/p6c-uc4-training-c1.json`) the MAE is 0.251 and the bias -0.020. The model underestimates large events: the
bias of `p6-live-dev-a` is -0.10, -0.30, -0.57 and -1.34 in the catalog bins 3.5-4.0, 4.0-4.5, 4.5-5.0 and 5.0+ (`p6d-dev-day-bias-a.json`), and the M7.1 and the
M6.4 are estimated 4.76 and 4.84 (the training magnitudes end at 4.45). It is reported as measured and not corrected. In the two live windows the alert row of the
M7.1 and of the M6.4 was written 18.56 s and 18.58 s after the origin; Ridgecrest and Trona were inside the blind zone for both, the best lead time is Las Vegas
(45.98 s and 44.07 s) (`p6e-m71-a-latency.json`, `p6e-m64-b-latency.json`). Open items (UC1 memory, HiveServer2's cgroup, the exit code of Kafka on stop) are in
`docs/ROADMAP.md`. Figures (`python -B scripts/p6e_plots.py` and `python -B scripts/p6f_plots.py`, which read only the committed result files;
`tests/test_p6e_plots.py` and `tests/test_p6f_plots.py`):

| Figure | Content |
|---|---|
| [`fig1_lead_time_per_city.png`](docs/figures/uc4/fig1_lead_time_per_city.png) | Lead time per city for the M7.1 and the M6.4, L = 1 s measured and L = 5 s analytic |
| [`fig2_latency_breakdown.png`](docs/figures/uc4/fig2_latency_breakdown.png) | Where the time goes between the third trigger and the alert, both windows |
| [`fig3_estimate_vs_catalog.png`](docs/figures/uc4/fig3_estimate_vs_catalog.png) | Estimate against catalog magnitude: the 2018 validation rows; the M 4+ events of the live windows and the M 5+ events of the Dev day |
| [`fig4_error_by_magnitude_bin.png`](docs/figures/uc4/fig4_error_by_magnitude_bin.png) | Bias and mean absolute error by catalog magnitude bin, 2018 validation and Dev day |
| [`fig5_alerts_by_magnitude_bin.png`](docs/figures/uc4/fig5_alerts_by_magnitude_bin.png) | Alerted and not alerted predictions by catalog magnitude bin, Dev day |
| [`fig6_latency_by_run.png`](docs/figures/uc4/fig6_latency_by_run.png) | Scoring and end-to-end latency of the three runs |

## Live against bounded

`src/replay/reconcile.py` (host, on an export of `/seismic`) compares the final logical state of a live and a bounded run by
key: triggers, station health, the latest state of every candidate, and which candidate holds each catalog event. It reads
only the rows of the two run ids, ignores wall-clock and derived `_ts` columns, and counts every difference as `only_live`,
`only_bounded`, `value_differs` or `duplicate`. It writes a JSON report and a short summary and exits 1 if anything differs
(2 if a run has no rows, so that a mistyped id cannot pass):

```powershell
.\.venv\Scripts\python -B src\replay\reconcile.py --export out\export\<export> --live-run-id <live run> `
    --bounded-run-id <bounded run> --out docs\results\reconcile-<name>.json
```

`scripts/check_reconcile.py` checks on copies of an export that other runs under `/seismic` never mix into the comparison
or the scores, and that injected differences are each counted once (it needs `docs/results/<run_id>.json` of both runs; the
four scorer runs take about a quarter of an hour on a full day).

## Layout

| Path | Content |
|---|---|
| `docker/` | compose override for the course cluster (adds the `spark` service); `spark/` and `replay/` image definitions |
| `scripts/` | cluster wrapper, waveform prefetch, replay, Spark and Hive helpers |
| `src/seismic/` | shared module: configuration, Spark session, run provenance, live/bounded launcher, UC1 and UC2 cores |
| `src/jobs/` | Spark jobs: UC1 triggers; probes and the Phase 1 chunk index skeleton |
| `src/replay/` | wrapper for the reference producers, topic verifier, dry-run comparison, UC1 and UC2 offline references, live against bounded reconciliation |
| `tests/` | unit tests |
| `conf/` | rule/config files, one per `rule_version` |
| `sql/` | Hive DDL beside the course contract: scratch tables, history side table, serving layer |
| `docs/runbook.md` | operating guide: setup, daily start and stop, jobs, scorer, Hive, troubleshooting |
| `docs/ROADMAP.md` | phases, status, deviations, change log |
| `docs/results/` | scorer output per run id, reconciliation reports |
| `docs/figures/uc3/` | UC3 figures (Phase 5e) |
| `docs/figures/p8e/` | the three figures of the 14 days (Phase 8f) |
| `requirements.txt`, `requirements-replay.txt` | pinned Python packages (host; replay image) |
| `course-assets-v1/` | fixed course package (not tracked) |

## Data and citations

Waveforms, picks, catalog and station metadata: Southern California Earthquake Data Center (SCEDC),
doi:10.7909/C3WD3xH1; network CI, doi:10.7914/SN/CI; served from the AWS Open Data bucket `s3://scedc-pds`.
Faults: California Geological Survey, Fault Activity Map of California. The catalog publication delays and
revisions are simulated by the course package.

All times are UTC.
