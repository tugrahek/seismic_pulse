# Seismic Pulse runbook

This is the operating guide for someone who has never seen the project. Every command is taken from a script or document in this
repository. Measured times come from the runs named in [`ROADMAP.md`](ROADMAP.md); a step without a measured time has none.
Steps marked **not yet tested from a clean clone** were run in this project, but never from a fresh clone (section 2 says what was).

Conventions:
- Open PowerShell (Windows PowerShell 5.1) in the project root; every command below starts there.
- All times in the data and in Hive are UTC.
- `course-assets-v1/` is read-only. Never edit it.
- Never run `.\scripts\compose.ps1 down -v`, `docker volume rm` or `docker system prune`: they delete all Kafka topics, HDFS
  data and Hive tables. To halt the cluster use `stop` (or `scripts\demo-stop.ps1`), never `down`.
- Run ids, topic names and output folders are never reused: a repeated run needs a new tag.

## 1. Requirements

| Item | What is needed | Evidence in this project |
|---|---|---|
| Windows | Windows 11, Windows PowerShell 5.1, Git and Git Bash | the development host |
| Docker Desktop | WSL2 backend; the CLI lives in `%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin` (the scripts add it to `PATH` themselves; for the `docker build` commands of section 2, see step 4) | Docker Engine 29.10.1 |
| Maven and a JDK | only to resolve the Spark image's extra jars (section 2, step 4); `mvn` on `PATH` | Maven 3.9.10 with JDK 21 |
| WSL memory | cap the WSL VM in `%USERPROFILE%\.wslconfig`, for example `memory=8GB`; restart WSL and Docker Desktop after a change | 8 GB on a 15.7 GB host; the cluster limits add up to 5,248 MiB |
| Free disk | at least 4 GB on C: and 10 GB on D: for a demo start (`demo-start.ps1` checks this); the 14-day waveforms take 6.5 GB in `data\waveforms`, an export of `/seismic` about 221 MB | |
| Python | Python 3.12 (`py -3.12`) in `.venv` (section 2) | |
| Course package | `course-assets-v1/` in the project root (section 2, step 2) | 8,020 files, checked with `SHA256SUMS` |
| Data | miniSEED day files in `data\waveforms` (section 2, step 6) | 557 files for the 14 days at 40 stations |

ObsPy cannot run on this Windows host (Smart App Control blocks its native library): everything that reads miniSEED runs in the
Linux replay image `seismic-replay:1`. Do not switch Smart App Control off.

## 2. First-time setup from a clean clone

**Tested from a clean clone on 2026-12-24** (ROADMAP 9e), on the development computer, as one sequence: a fresh `git clone`,
steps 1 to 4, step 6 with the Dev files only, step 7 and `compose.ps1 config -q`. **Not tested from a clean clone:** starting the
cluster (step 5 and everything after it), the 40-station downloads of step 6, and a second computer: the Docker build cache, the
pip cache and the images of the project were present, so both builds came from the cache.

1. Clone the repository and open PowerShell in it (2.2 s in the clone check).
2. Course package: `course-assets-v1.zip` is the course package handed out with the assignment; it is not in git and not in the
   submission archive. Extract it into the project root, so that `course-assets-v1\README.md` exists. Check it in Git Bash:
   ```bash
   cd course-assets-v1 && sha256sum -c --quiet SHA256SUMS
   ```
   You should see no output and exit code 0 (all 8,020 files match). In the clone check: 30 s to extract, 3 s to check.
3. Python environment (venv 9 s, install 67 s in the clone check, with a filled pip cache):
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\python -m pip install -r requirements.txt
   ```
4. Images (once). If `docker` is not found in this window, add the Docker Desktop CLI first (the scripts do this themselves):
   ```powershell
   $env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
   ```
   The replay image:
   ```powershell
   docker build -f docker/replay/Dockerfile -t seismic-replay:1 .
   ```
   The Spark image needs the Kafka and Avro jars that Spark does not ship. `scripts/spark-jars.ps1` resolves `docker/spark/pom.xml`
   with Maven (section 1) into `cache\jars-all`, copies only the five jars listed in `docker/spark/jars.lock` into `cache\jars` and
   checks their SHA-256 (the other resolved jars are already part of Spark); exit code 0 when all five match. Then build:
   ```powershell
   .\scripts\spark-jars.ps1
   docker build -f docker/spark/Dockerfile -t seismic-spark:4.0.2 .
   ```
   In the clone check Maven took 35 s with an empty local repository (about 86 MB from Maven Central). Both builds took 11 s and 5 s,
   all layers from the build cache of earlier builds; a build without the cache was not timed.
5. Containers, volumes and Hive tables (once per machine; **not yet tested from a clean clone**). The compose project name is always
   `seismic`, so a second checkout on the same computer acts on the same containers and volumes as the first:
   ```powershell
   .\scripts\compose.ps1 config -q
   .\scripts\compose.ps1 up -d --wait
   ```
   `up` creates the containers and the four named volumes (`seismic_kafka-data`, `seismic_namenode-data`, `seismic_datanode-data`,
   `seismic_metastore-db`); it waits until every service is healthy (about one minute on a warm machine). Every later start is
   `compose start` of these containers (section 3), never `up` again.
   Apply the course contract once (the DDL is not idempotent). The README documents:
   ```powershell
   docker exec seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -n hive -f /contract/contract.hql
   ```
   This runs a client inside the HiveServer2 container, which has only 1,536 MiB and once reached 1,525 MiB that way (Phase 4c).
   Run it once on an otherwise idle cluster. Then create the tables beside the contract and register the partitions:
   ```powershell
   .\scripts\hive-register.ps1
   ```
   HDFS folders: the contract tables point at `/seismic/live/...`, `/seismic/bounded/...` and `/seismic/side/...`; the jobs create
   their folders when they write. No script contains a separate `mkdir` for `/seismic`.
   On a new cluster `/seismic` is therefore empty, and `demo-start.ps1` (section 3) stops with NOT READY: at the check `seismic`
   until a job has written below `/seismic`, and with Hive also at `runs` until the evidence runs `p8-0717-live` and
   `p8-0717-bounded` exist (section 4.1). `demo-run.ps1` starts with `demo-start -NoHive` and stops with it. This was read from
   the code (`scripts/p8g_ready.py`), not tried on a new cluster.
6. Waveform data into `data\waveforms` (public SCEDC bucket; the files are not in git):
   ```powershell
   .\scripts\fetch-waveforms.ps1                                              # the 5 Dev stations, 2019-07-06 (93 MiB, 98 MB)
   .\scripts\fetch-waveforms.ps1 -Dates 2019-07-04,2019-07-06 -Stations all  # the 40 stations of stations.csv
   .\scripts\p7g-data.ps1 -Dates 2019-07-05,2019-07-07                       # 40 stations, 1.5 GB limit, ObsPy check, manifest
   .\scripts\p8-data.ps1 -Dates 2019-07-08,2019-07-09,2019-07-10,2019-07-11,2019-07-12,2019-07-13,2019-07-14,2019-07-15,2019-07-16,2019-07-17 -LimitBytes 7000000000
   ```
   `p8-data.ps1` reported 397 files, 4.78 GB in 872 s, and three station-days that are missing at the source
   (`CI.CLC..HHZ` on 07-12, 07-13 and 07-14); they are gaps, not errors. `p7g-data.ps1` and `p8-data.ps1` check the size of every
   file before the first byte and write a SHA-256 manifest (`data\p7g_manifest.json`, `data\p8_manifest.json`, not committed).
   In the clone check the first command fetched the 5 files (93.2 MiB) in 49 s; they equal the project's files byte for byte.
   The second command with `-Stations all` is **not yet tested from a clean clone** in this form (the 2019-07-04 files of the 40
   stations were fetched in Phase 7e); the clone check confirmed only its file list: the script's selection gives 80 files, 40
   stations for each of the two dates.
7. Tests (one container test needs Docker and the replay image):
   ```powershell
   .\.venv\Scripts\python -B -m pytest -q -p no:cacheprovider tests
   ```
   In the project folder, with all data and the local files of the runs: 1,303 passed and 1 skipped (a test module that needs
   `pyspark` on the host), in about 11 minutes. **From the extracted submission archive with only the Dev files of step 6** (9j: a
   trial archive of the files of the 9j commit, extracted into a new folder, course package extracted and checked, a new `.venv`,
   the Docker image `seismic-replay:1` present): 1,289 passed, 15 skipped, 0 failed, in 329 s:
   - 13 of the skips need local files of earlier runs below `out\` (not in git: exports, run logs, training rows); one is the
     `pyspark` module.
   - `tests/test_p8d_tiebreak.py::test_real_days_offline_07_14_is_identical_to_the_course_producer_and_07_15_sends_every_duplicate`
     skips: it needs the 40-station files of 2019-07-14 and 07-15
     (`.\scripts\fetch-waveforms.ps1 -Dates 2019-07-14,2019-07-15 -Stations all`).

## 3. Daily start and stop

Start (Docker Desktop is started by the script if it is not running):
```powershell
.\scripts\demo-start.ps1
.\scripts\demo-start.ps1 -NoHive        # without metastore and HiveServer2 (no Hive checks)
```
Measured: 115 s to READY with Docker Desktop running and the cluster stopped, 163 s when Docker Desktop was not running
(8g runs a and b); 39 s when everything was already up (it is safe to run twice). It only starts existing containers, in the
order NameNode, DataNode, Kafka, metastore, HiveServer2, and waits for each to be healthy. The exit code is 0 only for READY.
The log and the results are in `out\demo\start_<time>_*`.

What you should see (run a of 8g):
```text
---- readiness summary
OK   power          0.4 s  power line Online
OK   keepawake      0.2 s  keep-awake requested: True
OK   space          0.3 s  C: 203.5 GB, D: 243.3 GB free
OK   docker         1.5 s  engine reachable (Docker Engine 29.10.1)
OK   images         0.6 s  images present: seismic-spark:4.0.2, seismic-replay:1
OK   rules          0.2 s  conf/rules.v1.json SHA-256 equals the accepted file
OK   jobs           0.4 s  no job container is running
OK   services      52.5 s  healthy: seismic-namenode-1, seismic-datanode-1, seismic-kafka-1
OK   hive          24.7 s  healthy: seismic-metastore-1, seismic-hiveserver2-1
OK   hdfs           6.3 s  safe mode OFF, missing blocks 0
OK   seismic        3.8 s  /seismic readable (3 entries)
OK   kafka          2.3 s  Kafka answers, 316 topics listed, 0 seis.* topics
OK   tables         6.9 s  9 Hive tables exist
OK   runs          14.4 s  experiment_runs has one row for each of p8-0717-live, p8-0717-bounded
READY
```
The first failed check stops the script and prints `NOT READY: <check> failed (...). What to do: ...`. What to do for each
check (the same text as `scripts/p8g_ready.py`):

| Check | What it tests | What to do when it fails |
|---|---|---|
| power | mains power | plug in the adapter; on battery Windows suspends the containers |
| keepawake | the script could ask Windows to stay awake | run it from a normal PowerShell window |
| space | C: at least 4 GB, D: at least 10 GB free (`-MinFreeCGB`, `-MinFreeDGB`) | free space and run again |
| docker | the engine answers (Docker Desktop started and awaited for up to `-DockerTimeoutSec` 300 s) | start Docker Desktop by hand, wait until its engine runs, run again |
| images | `seismic-spark:4.0.2` and `seismic-replay:1` exist | build them (section 2, step 4) |
| rules | `conf/rules.v1.json` has the accepted SHA-256 | `git checkout conf/rules.v1.json` |
| jobs | no job container (any `seismic-*` container that is not one of the five services) runs | wait for it, or stop it with `docker stop <name>` |
| services | NameNode, DataNode, Kafka healthy (`-CoreHealthSec` 300 each) | see `docker logs <container>`; a missing container is created only by `compose up` (section 2) |
| hive | metastore and HiveServer2 healthy (`-HiveHealthSec` 600 each) | see `docker logs seismic-hiveserver2-1`; or start with `-NoHive` |
| hdfs | safe mode OFF and `Missing blocks` 0 (retried for `-HdfsSec` 180) | wait a minute and run again; with missing blocks stop and ask before anything else |
| seismic | `/seismic` can be listed | check the NameNode and DataNode logs |
| kafka | the topic list can be read | `docker logs seismic-kafka-1` |
| tables | the 9 tables of the serving layer exist (retried for `-HiveQuerySec` 180) | `.\scripts\hive-register.ps1` |
| runs | `experiment_runs` has one row each for `p8-0717-live` and `p8-0717-bounded` | `.\scripts\hive-register.ps1` |

Stop:
```powershell
.\scripts\demo-stop.ps1
.\scripts\demo-stop.ps1 -Force          # also while a job container runs (that job's data is then not evidence)
```
It refuses (exit 2) while a job or replay container runs, then runs `compose stop` and prints exit code, OOMKilled and the end
time of every service. Measured 7 to 9 s. Expected exit codes: 143 for every service except Kafka, which ends with 137 (see
section 7).

## 4. Running UC1, UC2, UC3 and UC4

UC1 (station triggers), UC2 (event candidates) and UC4 (early magnitude) run as a chain: the waveform producer feeds UC1, UC1
publishes its triggers to a topic, and one job (`src/jobs/uc4_magnitude.py`) does UC2 and UC4 on that topic and the catalog
feed. UC3 (7-day forecasts) runs on its own over the catalog feed. Live mode is a continuous query; bounded mode reads the same
topics once. Writing into `/seismic` is append-only and needs new run ids.

### 4.1 One day of the experiment (what produced the evidence)

The older phase harnesses `p4-day`, `p4-hour`, `p6b`, `p6b-day`, `p6b-recovery`, `p6d`, `p6e`, `p7c` to `p7f`, `p7g`, `p7h`, `p7i`, `p7k`,
`p7x4`, `p8c`, `p8g-run`, `p9-exp5-day`, `recovery-test`, `uc1-recovery`, `uc2-day`, `uc2-hour` and `uc2-recovery` must be started from a
PowerShell window opened in the project root: unlike the demo scripts, they read their logs with relative .NET paths, which a `cd`
alone does not move. `p8d` needs only the `cd`: it starts each `p7g` session as a new process, which begins in the current location.

`scripts/p7g.ps1` runs one session per call: prerequisites, guards (UC1 memory 1,900 MiB, power watchdog, OOM scan, C: free
space), `/seismic` listings before and after, and `compose stop` at the end. It needs `-ExpectedHead`, the commit it must run on
(`git rev-parse --short HEAD`).
```powershell
.\scripts\p7g.ps1 -Kind live -Day 2019-07-16 -Tag j -RunPrefix p8- -ExpectedHead <commit> -MinFreeGB 4
.\scripts\p7g.ps1 -Kind bounded -Day 2019-07-16 -Tag j -RunPrefix p8- -ExpectedHead <commit> -MinFreeGB 4
```
The live session replays the day at `--speed max` with 40 stations and runs UC1 and the UC2+UC4 job live (10.9 to 15.9 minutes in
8d6); the bounded session reads the same topics (10.1 to 12.3 minutes). Several days in a row: `scripts/p8d.ps1` (one block of days,
see its header; `-DryRun` prints the plan without starting anything). UC3 over the whole catalog feed:
`.\scripts\p7g.ps1 -Kind uc3 -Tag <tag> -RunPrefix <prefix> -ExpectedHead <commit>` (22.1 minutes in 7g).

### 4.2 Single jobs

Every Spark job runs in the Spark container through `scripts/spark-submit.ps1` (cluster up). Examples from the project:
```powershell
.\scripts\spark-submit.ps1 uc1_triggers --mode bounded --topic p2.hour.waveform.chunks
.\scripts\spark-submit.ps1 uc1_triggers --mode live --topic p2.dev.waveform.chunks --run-id <id> --output-root /seismic --replay-log /out/replay/<log>.jsonl --stop-at-offset-sum 1468800
.\scripts\spark-submit.ps1 finalize_run --run-id <run id> --output-root /seismic --work-root /spike/phase4
```
Live output is Avro under `<output root>/live/`, bounded output Parquet under `<output root>/bounded/`. Topics come from the
replay wrapper (`scripts/replay.ps1 run_producer waveform|catalog ...`); the scripts use scratch topics (`p1.*` to `p6.*`) and
never write the `seis.*` topics. The arguments of the UC2+UC4 and UC3 jobs are in `Uc4Args` and `Uc3Args` of `scripts/p7g.ps1`.

A short real-speed run from a cold start to the first trigger (5 Dev stations, 2019-07-06 03:17 to 03:22, scratch only):
```powershell
.\scripts\p8g-run.ps1 -Tag <new tag> -FullListing
```
It runs `demo-start.ps1`, the producer and UC1 live, measures the time to the first trigger (5.2 and 6.0 minutes from the cold
start in 8g, bound by the data: the M7.1 comes 173 s into the window), and ends with `demo-stop.ps1`.

### 4.3 The scorer

The course scorer reads an export of `/seismic` on the host. Export (a throwaway HDFS client container):
```powershell
.\scripts\export-hdfs.ps1 -Path /seismic -Name <name>
```
The export of 20,631 files took 1,716 s in 8e. Score one run:
```powershell
.\.venv\Scripts\python -B course-assets-v1\scorer\scorer.py --export out\export\<name>\seismic --assets course-assets-v1\data --run-id <run id> --uc 1,2,4 --start 2019-07-16T00:00:00Z --end 2019-07-17T00:00:00Z
```
Several runs, at most 3 at a time, on the per-day subsets of a serve session: `scripts/p8e_score.py score` (see its header). One
day took 1 to 4 minutes; the derived 14-day set about 52 minutes.

### 4.4 Hive queries

Hive is queried only through `scripts/hive.ps1`, which runs beeline in a throwaway client container (512 MiB) in a UTC session:
```powershell
.\scripts\hive.ps1 -Query 'SHOW TABLES'
.\scripts\hive.ps1 -Query 'SELECT run_id, count(*) FROM triggers_avro GROUP BY run_id'
```
After a job has written a new day or partition, register it: `.\scripts\hive-register.ps1`. Partitions of many days at once:
the serve stage of `scripts/p7g.ps1` (`-Kind serve`, `MSCK REPAIR` in batches of `-MsckBatch` 100) did the 14 days in 380 s.
After an interrupted query: `docker rm -f seismic-hiveclient`. beeline's own messages are dropped; when the client fails, `hive.ps1`
writes one line to stderr with the exit code (the query failed or HiveServer2 is not reachable) and exits with that code.

## 5. Stop and resume

- Graceful stop of a running job between two micro-batches: `docker exec <container> touch /tmp/stop` (the container name is
  `SPARK_RUN_NAME`, for example `seismic-uc1-p7g-0716-live`). Measured: 12 s for UC1, 36 s for UC2+UC4 (Experiment 4).
- After a killed job (`docker kill`, kill -9, a crash), start the same job again with the **same** `--run-id`: it continues from
  its checkpoint (source offsets and the sink's commit log). In Experiment 4 all 12 interrupted runs were row-equal to an
  uninterrupted run in all 9 tables, reconcile 0 differences; kill to first output again 26 to 29 s, restart to caught up 31 to
  44 s. The trigger topic is at-least-once (a kill between publishing and committing repeats that batch); the UC2+UC4 job absorbs
  the repeats, and the tables stay exactly-once.
- A run that a harness marked aborted stays aborted: its files stay in `/seismic` (append-only), it is never exported, registered
  or scored, and the next attempt uses a new run id (list of aborted runs: [`results/phase7-summary.md`](results/phase7-summary.md)).
- The recovery tests themselves: `.\scripts\uc1-recovery.ps1 -Name <name> -Action graceful|kill|kill-publish` and
  `.\scripts\uc2-recovery.ps1 -Tag <tag> -Source <hour run tag>`.

## 6. Checks after a run

- `/seismic` must never lose or change a file: `.\scripts\hdfs-client.ps1 -Script list-seismic.sh -Out out\logs\<name>.txt`
  (full listing with checksums, 123 to 153 s for 20,631 files), then compare two listings with
  `scripts/p7g_listing_diff.py` (see its options).
- Live against bounded: `src/replay/reconcile.py` on an export ([README, "Live against bounded"](../README.md#live-against-bounded)).
- HDFS commands only through `scripts/hdfs-client.ps1` (a throwaway client); never `docker exec seismic-namenode-1 hdfs ...`
  (a client inside the NameNode took it from 430 to 680 of its 768 MiB).

## 7. Troubleshooting (problems that occurred in this project)

| Problem | What happened | Fix that worked |
|---|---|---|
| Sleep or battery | the host went on battery and slept during a real-speed replay; UC1 then failed with a Kafka timeout (`p6-lat-m64-a`, aborted) | run only on mains power with keep-awake; the harnesses stop on battery or on a gap of more than 60 s between two polls (power watchdog) and the run is repeated under a new tag |
| UC1 memory guard | the bounded UC1 of a session that also ran the live chain reached 1,907.7 MiB and was stopped by the 1,900 MiB guard (`p7-exp1-0704-bounded`) | live and bounded in separate sessions (`p7g.ps1 -Kind live`, then `-Kind bounded`); the guard is never raised |
| `No space left on device` in UC1 | Spark's block files filled the 512 MiB tmpfs of the Spark container (`p7-exp1b-0707-live`) | `spark.cleaner.periodicGC.interval` 1 minute as the UC1 default (7g) |
| MSCK `RetryException` | the first `MSCK REPAIR TABLE predictions_avro` with 730 new partitions failed after 4 retries; the partitions were registered anyway | repeat the MSCK once (0.4 s, all partitions present); for many partitions use batches (`p7g.ps1 -Kind serve -MsckBatch 100`) |
| HiveServer2 memory | beeline inside the HiveServer2 container took it to 1,525 of 1,536 MiB; the serve of 14 days peaked at 1,506 MiB with 0 `max` events | queries only through `scripts/hive.ps1` (client in its own container); the limit stays; treat the margin as a risk in the demo |
| Kafka exit code 137 | on every `compose stop` Kafka ends with 137 after 3.6 to 3.8 s (before the 10 s grace period), OOMKilled false; the next start recovers all logs ("no clean shutdown file", 22 to 35 s) with 0 records lost | accepted as a known item, nothing changed; Kafka needed 28 to 48 s to become healthy after a start in 8g |
| Times in Hive | `unix_timestamp()` of a `*_ts` column depends on the session time zone; a session in another zone fails the time checks for every row | `scripts/hive.ps1` sets `hive.local.time.zone=UTC` in every connection |
| Waveform producer crash on 07-15 | the course producer stopped with `TypeError: '<' not supported between instances of 'dict' and 'dict'` on 14 duplicate chunk starts of `CI.CLC..HHZ` (`p8-0715-live`, aborted) | that day was run with the tiebreak wrapper (`p7g.ps1 -Tiebreak`, `src/replay/waveform_tiebreak.py`); the course file stays unchanged |
| C: free space dropped during a run | C: lost 1.32 GB inside one session (`p8-0714-bounded`, 8.54 GB free at its start, aborted, cause external); C: lost 1.12 GB during the final steps of the owner's demo run of 2026-12-26 (`20261226-003737`, 200.94 GB free at its start, aborted, likely the screen recording, not proven) | the older phase harnesses stop below `-MinFreeGB` and on a drop of more than 1.0 GB in one session (unchanged); repeat under a new run id. The demo (`demo-run.ps1`, 9j) stops below `-MinFreeGB` (4 GB) and on a drop of more than 1.0 GB only while less than 20 GB is free; with 20 GB or more free it prints one note and goes on (see 8.1) |

## 8. Demo

The demo replays the M7.1 of 2019-07-06 at real speed on the 5 Dev stations, shows triggers, the candidate and the magnitude
estimate as they appear, and then queries the same rows in Hive. It writes only scratch data: topics `p6.demo-<tag>.*`, files
below `/spike/demo/<tag>`, external tables in Hive database `demo`. Nothing goes to `/seismic`, and no `seis.*` topic or contract table
is touched.

**Data window.** 03:17:00 to 03:22:00 UTC with a fast warm-up. The course producers (`--start 03:17:00 --align-at 03:19:00 --end 03:22:00
--speed 1`, one shared `--wall-zero`) send the two minutes before 03:19:00 at once, then the rest in real time. The detectors
then have the same history as in 8g when the M7.1 (03:19:53.04) arrives. A window that started at 03:19:00 gave an extra CLC
trigger 9.6 s before the origin and an estimate of M 4.1 (rehearsal 2 of 8i). In 8i, both jobs had read the warm-up 49.9 and
49.7 s before the M7.1 data was sent.

### 8.1 Before the talk

- Mains power and the lid open; rclone not running; at least 4 GB free on C: (`demo-start.ps1` checks power, keep-awake and space).
- The C: guard of `demo-run` (9j): it stops the run below 4 GB free (`-MinFreeGB`), and on a drop of more than 1.0 GB since the
  start of the run only while less than 20 GB is free. With 20 GB or more free, a larger drop (for example from a screen
  recording) prints one line `Note: C: free dropped by ... so the run goes on (shown once)` and the run continues.
- Docker Desktop running. If a cluster is up from earlier work, run `.\scripts\demo-stop.ps1`.
- No job containers of other work running: `demo-start` refuses otherwise.
- Open a PowerShell window with a large font (the live view prints one line per event). It may start in any folder (for example
  from the Start menu): `cd` to the project root is enough, because the demo scripts set the process folder themselves (9i).
- Have `docs/figures/p8e/` open in an image viewer for the Hive start (see 8.4).

### 8.2 Commands, in order

```powershell
.\scripts\demo-run.ps1      # the live part: cluster without Hive, the two jobs, the producers, the live view, the summary
.\scripts\demo-hive.ps1     # Hive: metastore and HiveServer2, external tables of database demo, the prepared queries
.\scripts\demo-stop.ps1     # stop the cluster (never 'down')
```
- `demo-run` exits 0 only when every check passes: the M7.1 seen at all 5 stations, a candidate starting after the origin with
  its prediction, trigger rows equal to 8g (`docs/results/p8g-m71-triggers.json`; if that file is missing the line says
  "comparison skipped" and the run still completes), the warm-up read before the M7.1, no guard fired, 0 `seis.*` topics, rules unchanged.
  It refuses while HiveServer2 or the metastore runs (stop them with `.\scripts\compose.ps1 stop hiveserver2 metastore`).
- `demo-hive` takes the latest completed run (or `-Tag <tag>`), refuses while a demo job runs, and changes only tables of database `demo`.
- Every phase has a time limit. A limit that is reached prints `TIMEOUT after N s: <what>`, stops only this run's containers,
  and exits 1. Logs are in `out\demo\demo_<tag>_*`.

### 8.3 What appears on screen, and when

Measured in the two accepted 8i runs (A / B). Times count from the start of `demo-run.ps1`, except where a line says otherwise.

| Step | A | B | On screen |
|---|---|---|---|
| cluster READY (without Hive) | 68.9 s | 71.5 s | readiness table, `READY` |
| both jobs ready | 96.4 s | 99.6 s | `JOBS READY` (12.4 and 12.5 s after their start) |
| producers started | 96.4 s | 99.6 s | `WARM-UP warm-up: 2 minutes of data ... sent at once`, then `COUNTDOWN real time from 03:19:00 UTC in 30 s` |
| real time starts (wall zero) | 126.4 s | 129.6 s | `REPLAY 03:19:00 UTC real time from 03:19:00` |
| warm-up read by both jobs | 3.2 s after the wall zero | 3.3 s after the wall zero | `WARM-UP warm-up read by both jobs ..., 49.9 s before the M7.1 data reaches them` (49.7 s in B) |
| M7.1 origin | wall zero + 53.0 s | wall zero + 53.0 s | `REPLAY 03:19:53.0 UTC catalog reference: origin time of the M7.1 (not computed by the system)` |
| first M7.1 trigger (CLC, data time origin + 0.94 s) | 7.4 s after the origin | 5.8 s after the origin | `TRIGGER CLC ON ...` (Kafka: the five ON triggers 4.9 to 7.5 s after their data time) |
| first trigger on screen, counted from the start of `demo-run` (all seismic containers stopped before it, Docker Desktop running) | 186.9 s | 188.5 s | the CLC trigger above; no trigger comes before the M7.1 |
| candidate and magnitude | 20.0 s after the origin | 17.9 s after the origin | `CANDIDATE 63590e3b ... 3 stations PRELIMINARY`, then `MAGNITUDE M 4.7 predicted by the system ... emitted 14.4 s` (13.0 s in B) `after the M7.1 origin` |
| candidate states | `CONFIRMED` 19 s, `PENDING_VALIDATION` 27 s after the first trigger | 24 s and 32 s | 4 and then 5 stations; these lines come from HDFS polls (median 5.3 s per poll) |
| end of the live part | 323.8 s | 329.4 s | `SUMMARY` lines, `RESULT: OK` |
| Hive READY | 65.2 s after `demo-hive` started | 66.1 s | readiness table with Hive |
| end of the queries | 145.9 s after `demo-hive` started | 150.0 s | counts, triggers, candidates, magnitude, evidence run |
| total, `demo-run` start to the end of the queries | 488.5 s | 500.1 s | |

The view never shows the catalog magnitude, and it labels the catalog origin time as the catalog's. Warm-up rows show no latency,
because they did not arrive in real time. A candidate that started before the origin would be printed with `BEFORE the M7.1 origin`.

### 8.4 While Hive starts (about 65 s)

Show the 14-day figures in `docs/figures/p8e/` (results in `docs/results/p8e-14day.json`): what the same pipeline produced over
2019-07-04 to 07-17 on 40 stations. The demo shows one event in real time; the figures show the whole 14-day evaluation.

### 8.5 What to say

- **The low magnitude.** The system estimates M 4.74 for an M7.1 (4.759 in run `p6-lat-m71-a`, `docs/results/p6e-m71-a-latency.json`;
  4.76 in the evidence run). This is the known saturation of a linear model trained on 501 rows of 2010 to 2017 (events of M 2.5 to
  4.45; 2018 only for validation, 32 rows; no 2019 data; `conf/models/eew_magnitude.v1.json`, `docs/results/p6c-uc4-training-c1.json`)
  with features from the first seconds of the P wave. The highest estimate of any M >= 5 event in the Phase 6 results is 4.84
  (4.839 for the M6.4, `docs/results/p6e-m64-b-latency.json`; M5.44 4.83, M5.5 4.45, `docs/results/p6d-dev-day-bias-a.json`).
  No tuning was done for the demo; models and rules are v1.
- **The catalog match comes later.** In the demo window the candidate stays `PENDING_VALIDATION` with no catalog match, because
  the catalog version of the M7.1 is published after the window ends. The last query shows the finished evidence run
  `p7-exp1b-0706-live`: the same event, candidate `08e5e2fa`, becomes `MATCHED` with event 38457511 at 03:28:48, then `REVISED`
  (catalog version 2) at 11:25:33 (event time), as printed by that query in runs A and B of 8i.
- **Ridgecrest and Trona are in the blind zone.** For them the estimate comes after the strong shaking: lead times -13.0 s and
  -12.3 s in run `p6-lat-m71-a` (`docs/results/p6e-m71-a-latency.json`).

### 8.6 If the live run fails

- Read the last lines of `demo-run`: `STOPPED ... <reason>` or `TIMEOUT after N s: <what>`. The script has already stopped this
  run's containers; the services keep running.
- Fallback: show the finished evidence runs in Hive. Run `.\scripts\demo-start.ps1` (full READY, with Hive), then
  `.\scripts\hive.ps1 -File out\demo\demo_<tag>_evidence.sql -Format table`. That file is the `evidence` section of `sql/demo.sql`,
  rendered for any tag by `python -B scripts\demo_lib.py render --tag <tag> --dir out\demo`; its query does not depend on the tag
  (run id `p7-exp1b-0706-live`). Or point database `demo` at an earlier completed demo run: `.\scripts\demo-hive.ps1 -Tag <tag>`
  (completed runs: `out\demo\demo_<tag>_summary.json` with `"completed": true`). The run must not have been served before: for a
  tag whose Hive part already ran, demo-hive stops at once with exit 2 (`... the Hive part of <tag> ran before`); prepare one
  completed run that was never served before the talk.
- Then `.\scripts\demo-stop.ps1`. Do not repeat the live run during the talk; a new run with its Hive part needs about 8.5 minutes
  (488.5 and 500.1 s in 8i).

### 8.7 If something fails during the demo

Measured in the failure drills of 8j (`.\scripts\p8j-drill.ps1 -Drill kafka|hive|abort`, logs in `out\p8j`, 2026-12-23; results in
`docs/results/p8j-drills.json`) and,
for the last two rows, in the experiments of Phase 7 (no new run).

| Case | What you see | What to do | How long it took |
|---|---|---|---|
| Kafka restarts during the live part (drill 1: `docker restart seismic-kafka-1` after the first M7.1 trigger) | the view prints `KAFKA the trigger follower cannot reach Kafka (...)`, then `Kafka answers the trigger follower again`; the remaining triggers appear together, about 45 s after their data time; the magnitude 50 s after the origin instead of about 13 s; `demo-run` ends with `SERVICE STATE: ... seismic-kafka-1 ...` and `RESULT: CHECK`, exit 1 (the restart guard) | nothing during the run: producers and both jobs wait and continue by themselves, no manual restart; the 5 tables equal run B, 0 duplicate rows, 0 duplicate messages; then `.\scripts\demo-hive.ps1 -Tag <tag>` (the run is not marked completed, so give the tag) | Kafka healthy 34.6 s after the restart; first new output 11.3 s later (45.9 s after the restart); the live part ended 288.5 s after the start of `demo-run` (cluster already up: READY after 29.1 s) |
| HiveServer2 down (drill 2: `docker kill seismic-hiveserver2-1` after a good query) | `.\scripts\hive.ps1` prints no rows and exits 1 (after 11.1 s in the drill, which printed nothing at all); since the close of 8j it writes one line to stderr: `hive.ps1: the Hive client ended with exit code 1 - the query failed or HiveServer2 is not reachable; check it with scripts\demo-start.ps1` (checked with the cluster stopped: exit 1 after 16.1 s); `demo-hive -Tag <served tag>` exits 2 at once (`ran before`, a documented limit) | `.\scripts\demo-start.ps1` (starts HiveServer2 again and waits until healthy), or `.\scripts\demo-hive.ps1 -Tag <a tag not served yet>`, which runs demo-start itself; then the query again; the HDFS files are not touched | demo-hive with the restart of HiveServer2 169.6 s (READY 55.8 s); kill to the same query answering again 196.4 s; same result and the same row counts |
| The demo is stopped by a guard (drill 3: UC1 limit set to 1,000 MiB) | `STOPPED, the demo run <tag> is aborted: UC1 memory guard: 1032.2 MiB, more than 1000 MiB, while waiting for the producers`, then `stopped this run's containers: ...; containers of this run left: none`, exit 1 | nothing to clean up (no container or host process of the run is left; the services keep running); run `.\scripts\demo-run.ps1` again, or use the fallback of 8.6 | stop 6 s; the next run READY after 25.7 s and done after 306.6 s, rows equal run B |
| A job is killed (Experiment 4, `docs/results/p7x4-fault-tolerance.json`) | in the demo `STOPPED ... a job ended during the replay` | outside the demo: start the same job with the same `--run-id` (section 5); in the demo: run again or the fallback | kill to first output again 26 to 29 s, caught up 31 to 44 s; all 12 runs row-equal to the uninterrupted run |
| Late data (Experiment 2, `docs/results/p7i-late-data.json`) | `chunks_too_late` above 0 in `station_health_avro` | nothing in the demo: the replay at speed 1 has no jitter (0 late chunks in every demo run); with 5 s jitter a lateness of 1 s drops 31.5 % of the chunks and 95 % of the triggers, 5 s covers it | no run |
