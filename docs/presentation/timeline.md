# Talk plan: 10 minutes with the live demo

The course has announced that 30 December is held as an interview, not as a presentation: the slides then serve as visual support
for the answers, and the demo stays ready to be started on request. The plan below is for a 10-minute talk; its timings also tell
how long each part of the demo takes when it is asked for.

The full demo (live part and Hive part) took 488.5 s and 500.1 s in the two accepted runs A and B of ROADMAP 8i (runbook section
8.3), about 8 min 20 s. So it cannot wait until the slides are done: `demo-run.ps1` starts at the first word and runs while the
first slides are shown. All times below are measured in runs A and B (runbook 8.3) or in the failure drills of 8j (runbook 8.7). A
time written as a sum of two measured parts is marked *derived*: nobody measured it in one run.

T = the talk clock, from the first word.

## Before the talk

| When | What | Source |
|---|---|---|
| a day or a few hours before | One complete demo run with its Hive part, which becomes the **prepared run** for the fallback (b): `.\scripts\demo-run.ps1`, then `.\scripts\demo-hive.ps1`, then `.\scripts\demo-stop.ps1` (about 8.5 min). Write down its tag. Serve **no other tag after it**: database `demo` points at the last served run | runbook 8.2, 8.6 |
| 15 min before | Checklist of runbook 8.1: mains power, at least 4 GB free on C:, Docker Desktop running, all seismic containers stopped (`.\scripts\demo-stop.ps1`), no job containers | runbook 8.1 |
| 10 min before | Window 1: PowerPoint in presenter view. Window 2: PowerShell in the project root, large font, `.\scripts\demo-run.ps1` typed but not started. Window 3: PowerShell with the fallback commands of option (b) typed, not started | runbook 8.1 |
| 10 min before | Hive must **not** run: `demo-run` refuses while HiveServer2 or the metastore runs | runbook 8.2 |

## Minute by minute

The demo timings count from the start of `demo-run.ps1` at T 0:00, with all containers stopped and Docker Desktop running, as in runs A and B.
The Hive part is option (a), the main plan.

| T | Slide or screen | Demo state (A / B) | The speaker |
|---|---|---|---|
| 0:00 | press Enter in window 2, then slide 1 | `demo-run` starts | title, names (0:15) |
| 0:15 | slide 2 | | the problem and the data (0:35) |
| 0:50 | slide 3 | cluster READY at 1:09 / 1:12 (68.9 / 71.5 s) | architecture, why Spark (0:45) |
| 1:35 | slide 4 | JOBS READY, warm-up sent at 1:36 / 1:40 (96.4 / 99.6 s) | UC1 and UC2 (0:40) |
| 2:15 | slide 5 | real time starts at 2:06 / 2:10 (126.4 / 129.6 s) | UC3 (0:25) |
| 2:40 | slide 6 | M7.1 origin in the data at 2:59 / 3:03 (wall zero + 53.0 s; *derived*) | UC4: "watch for the magnitude" (0:25) |
| 3:05 | **slide 7, then window 2** | first trigger (CLC) on screen at 3:07 / 3:09 (186.9 / 188.5 s) | "here come the triggers" |
| 3:19 | window 2 | `CANDIDATE ... 3 stations PRELIMINARY` and `MAGNITUDE M 4.7` at 3:19 / 3:21 (origin + 20.0 / 17.9 s; *derived*) | "the magnitude: 4.7, the catalog says 7.1" |
| 3:26 | window 2 | `CONFIRMED` at 3:26 / 3:33, `PENDING_VALIDATION` at 3:34 / 3:41 (first trigger + 19 / 24 s and + 27 / 32 s; *derived*) | "the catalog match comes later" (runbook 8.5) |
| 3:55 | slide 8 | the live part keeps running until its summary | the experiments (1:15) |
| 5:10 | window 2 | `SUMMARY`, `RESULT: OK` at 5:24 / 5:29 (323.8 / 329.4 s) | "the run checks itself: all 5 stations, rows equal to the reference" |
| 5:30 | window 2: `.\scripts\demo-hive.ps1` (option (a)) | Hive starting | |
| 5:30 | slide 9 | Hive starting | limits and lessons (0:50) |
| 6:20 | a figure of `docs/figures/p8e/` | Hive READY at 6:35 / 6:36 (5:30 + 65.2 / 66.1 s; *derived*) | "the same pipeline over 14 days" (runbook 8.4) |
| 6:36 | window 2 | the tables of database `demo` pointed at the run just watched, then the five prepared queries, each with its SQL | "the rows we just watched, now as Hive tables; the row counts equal the output files" |
| 8:00 | slide 9 | end of the queries at 7:56 / 8:00 (5:30 + 145.9 / 150.0 s; *derived*) | close (0:15) |
| 8:15 | | buffer of 1:45 for delays and questions | |
| after the talk | window 2 | `.\scripts\demo-stop.ps1` (7 to 9 s) | |

The spoken text of slides 1 to 9 has 636 words (`scripts/p9_slides.py` prints the count); at the target times that is about 2 words
per second.

## Hive: main plan and fallback

Both options start Hive only **after** `demo-run` has ended, because the live part runs without HiveServer2 and the metastore
(runbook 8.2). Neither writes to `/seismic`.

| | (a) main plan: `demo-hive.ps1` for the live run of the talk | (b) fallback: prepared queries on the run served before the talk |
|---|---|---|
| Commands | `.\scripts\demo-hive.ps1` (it takes the latest completed run) | `.\scripts\demo-start.ps1`, then `.\scripts\hive.ps1 -File out\demo\demo_<prepared tag>_triggers.sql -Format table` and the same with `_magnitude.sql` |
| What it does | full READY with Hive, points the external tables of database `demo` at the new run, runs the five prepared queries | full READY with Hive; reads the tables of database `demo`, which still point at the prepared run; changes no table |
| Time | Hive READY 65.2 / 66.1 s, end of the queries 145.9 / 150.0 s after its start (runs A, B) | READY 55.8 s (drill 2) to 65.2 / 66.1 s (runs A, B); a small query 8.1 s (`demo-hive` query in the Hive pass of 9d, `docs/results/p9-hive-pass.json`); about 70 to 85 s for two queries (*derived*) |
| Shows | the rows of the run the audience just watched | the rows of an earlier run of the same window; the speaker must say so |
| Depends on the live run | yes: it needs a completed run (`out\demo\demo_<tag>_summary.json` with `"completed": true`) | no: it also works when the live run failed |
| Served-tag limit | serves the new tag; a second attempt with the same tag stops at once with exit 2 (`the Hive part of <tag> ran before`) | serves nothing during the talk; the prepared tag was served once, before the talk |
| Other risks | the longest step at the end of the talk; DDL and five queries on HiveServer2, whose raw cgroup reached its limit in the Hive pass of 9d (0 OOM) | the prepared run must be the last served one, and its files `out\demo\demo_<tag>_*.sql` must exist (`demo-hive` renders them, line 93); `demo-start` with Hive also checks the tables and runs of the serving layer |
| End of the Hive part at T (live part done at 5:30) | 7:56 / 8:00 (*derived*) | about 6:50 to 7:00 (*derived*) |

Checked against runbook section 8 and the present scripts:
- the live part runs without Hive in both options (`demo-run.ps1` calls `demo-start -NoHive` and refuses while HiveServer2 runs);
- (a) is the documented second command (runbook 8.2); it refuses a served tag with exit 2 (`demo-hive.ps1` line 63);
- (b) uses only commands of the documented fallback (runbook 8.6: `demo-start.ps1`, then `hive.ps1 -File out\demo\demo_<tag>_<query>.sql -Format table`);
  `demo-run` does not touch Hive, so database `demo` keeps pointing at the prepared run until (a) points it at the new run.

**Main plan: option (a).** The audience sees in Hive the rows of the run they just watched, and the counts are checked against the
output files on screen. Its cost: it ends at about 8:00 instead of about 7:00 and leaves 1:45 of buffer instead of 2:45, and it
depends on a completed live run. **Fallback: option (b)**, the prepared run, when the live run fails or (a) stops (below).
**Final decision after the rehearsal of 2026-12-25:** option (a) stays the main plan, option (b) the fallback.

## Rehearsal of 2026-12-25

The owner's demo rehearsal, values from `out\demo\` (tag `20261225-223006`, both commands with `RESULT: OK`). The spoken talk was
not rehearsed.

- **Live part** (`demo-run.ps1`), started with Docker Desktop closed (`demo-start` started it): READY after 67.1 s, end of the live
  part after 320.1 s. 10 trigger rows, the M7.1 at 5 of 5 stations, 1 candidate, M 4.74, trigger rows equal to the reference
  (`docs/results/p8g-m71-triggers.json`). Memory peak of the stack 4,530 MiB, 0 OOM events.
- **Hive part** (`demo-hive.ps1`): Hive READY after 57 s, total 128.8 s, all five row counts equal to the output files. Memory peaks:
  HiveServer2 1,256.4 MiB, stack 3,793 MiB.
- **Live plus Hive:** 448.9 s (*derived*: the owner paused about 15 minutes between the two commands, so it was not one continuous run).
- **Try 1** (tag `20261225-221647`) stopped with `TIMEOUT after 300 s waiting for both jobs to start`: the PowerShell window was
  opened from the Start menu in System32 and moved to the project with `cd`, which does not move the .NET process folder, so the OOM
  scan of the job logs looked for its relative path in System32. Since 9i the demo scripts set that folder themselves.
- **Run of 2026-12-26** (tag `20261226-003737`, aborted, not evidence): opened in System32, then `cd` to the project, so the 9i fix
  works; READY after 84.1 s, the M7.1 at 5 of 5 stations and M 4.7 (seen by the owner), UC1 read 5,100 of 5,100 messages, both jobs
  stopped with exit code 0. During the final steps it stopped with `C: free dropped by 1,12 GB since the start of the run (rule: 1.0 GB)`
  (200.94 GB free at the start); the likely cause is the owner's screen recording, not proven. Since 9j the drop stops the demo only
  while less than 20 GB is free (otherwise one note); the changed script has not yet been run live.

## What cannot be decided without a rehearsal

- The spoken pace: whether 636 words fit the target times.
- Whether the talk with option (a) ends by about 8:30 (the spoken talk was not rehearsed).
- Whether to start the core services before the talk (`demo-start.ps1 -NoHive`): READY then took 25.7 s and 29.1 s in the drills
  instead of 68.9 / 71.5 s, so the first trigger would come about 40 s earlier (*derived*, never measured in one run); the slide
  times would have to move.
- The time to switch windows on the room's projector, and whether the live view is readable from the back.

## If the demo fails (at most 30 seconds)

- **Signal:** `demo-run` prints `STOPPED ...` or `TIMEOUT after N s: ...`, or there is no `TRIGGER` line by T 3:30 (20 s after the
  later measured first trigger).
- **Do (at most 30 s):** one sentence: "The live run stopped. Here is what it shows in the rehearsals." Stay on slide 7, which shows
  the measured times, then go on with slide 8. Do not debug and do not start it again: a new run with its Hive part needs about
  8.5 minutes (runbook 8.6). The script has already stopped its own containers; the services keep running.
- **Hive after a failed live run:** do not start (a); use the fallback (b) in window 3, which does not need the live run.
- **If (a) stops** (`STOPPED ...` from `demo-hive`): if it stopped before the line `tables pointed and partitions registered`,
  database `demo` still points at the prepared run: run the (b) queries of window 3. If it stopped after that line, the tables
  already point at the run just watched: run the same two queries with the files of the new tag,
  `out\demo\demo_<new tag>_triggers.sql` and `_magnitude.sql` (rendered by `demo-hive` before its DDL, line 93). Both cases are read
  from the script, not rehearsed.
- **If Hive also fails** (`demo-start` prints `NOT READY`, also inside `demo-hive`): skip it and say that all 16 Hive queries of the
  report were run and matched the committed results (`docs/results/p9-hive-pass.json`).
- **Kafka restarts during the live part** (drill 1, runbook 8.7): do nothing. Triggers appear late, about 45 s after their data time,
  and the run ends with `RESULT: CHECK`; then use (b). Whether `demo-hive.ps1` without `-Tag` takes such a run was not tested
  (with `-Tag` it served the drill run `20261223-005003` in drill 2, `docs/results/p8j-drills.json`).
- After the talk: `.\scripts\demo-stop.ps1` (with `-Force` only if a demo container is still running).
