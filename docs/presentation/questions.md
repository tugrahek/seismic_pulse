# The 20 questions a lecturer is most likely to ask

Each answer has 2 to 4 sentences and names its source. Every number is taken from `docs/report/report.md` (sections named as §) or
from the runbook. A cause that was not proven is called a hypothesis.

1. **Why a Kappa architecture?**
   One code path serves both the live stream and the replay of the stored stream, so there is no second batch code base that must
   be kept equal to the streaming one. A bounded run is the same streaming query started with `Trigger.AvailableNow`. Experiment 1
   shows the property: 0 differences between live and bounded for all 14 days and for UC3.
   Source: report §1, §2, §10; `docs/results/p8e-14day.json`.

2. **Why Spark and not Flink?**
   Three reasons: the course helpers are Python and run unchanged inside `transformWithStateInPandas`; one streaming query serves
   live and bounded; Spark writes to HDFS and trains with MLlib without extra components. The cost is micro-batch latency (a UC1
   micro-batch took about 5-6 s at real speed) and memory. Flink would likely have lower latency and per-partition watermarks, but
   that is reasoning, not measurement: no other track was run.
   Source: report §2, §17.

3. **Exactly-once or at-least-once, and where?**
   Exactly-once in all tables: the checkpoint holds the source offsets and the sink's commit log, and our own writer keeps the files
   already written when a batch is processed again, after comparing their rows. At-least-once on the derived trigger topic: UC1
   publishes a batch before it commits it, so a kill between the two repeats the batch (5 and 137 repeated messages in Experiment 4),
   and the UC2+UC4 job absorbs the repeats. All 12 interrupted runs were row-equal to the uninterrupted run.
   Source: report §5, §13; `docs/results/p7x4-fault-tolerance.json`.

4. **What happens to late data?**
   Per channel, chunks are reordered with an allowed lateness L (1 s by default); a chunk later than L is dropped, counted in
   `chunks_too_late` and treated as a gap. With 5 s jitter and L = 1 s, 31.5 % of the chunks were late and 95 % of the triggers were
   lost; with L = 5 s the output equals the no-jitter baseline. The late catalog is handled in UC2: revisions trigger re-matching,
   and an `UNMATCHED` candidate can later become `MATCHED`.
   Source: report §6, §7, §11; `docs/results/p7i-late-data.json`.

5. **How is state recovered after a crash?**
   The state of each Kafka partition lives in the RocksDB state store of the checkpoint. The job is started again with the same
   `--run-id` and continues from the checkpointed offsets and commit log. In Experiment 4 the time from the kill to the first new
   output was 26-29 s and from the restart to caught up 31-44 s.
   Source: report §3, §13; runbook section 5.

6. **Why is the UC1 recall low?**
   Over 14 days the recall is 0.473 at precision 0.244, with the course thresholds and no tuning. STA/LTA keeps a 30 s average, so a
   station still loud from earlier shaking misses the next arrival: on the Dev day 57 % of the missed picks had a ratio below 1.5
   within 2 s of the pick. On that day recall was 0.54-0.63 in the three hours before the M7.1 and 0.24-0.33 after it.
   Source: report §6, §16; `docs/results/p8e-14day.json`.

7. **Why is the M7.1 estimated at about 4.7?**
   The reference model `eew_magnitude` v1 is linear in three features of the first 3 s of P wave and was trained on 501 events of
   2010-2017 with magnitudes 2.5 to 4.45, so it saturates: in the 5-station runs (`p6-live-dev-a`, `p6-lat-m71-a`, `p6-lat-m64-b`)
   every M >= 5 event is estimated between 4.45 and 4.84; in the 40-station run `p7-exp1b-0706-live` the M5.5 got 4.35 (alerted)
   and the M5.44 3.99 (no alert). The M7.1 got 4.76
   in the real-speed run `p6-lat-m71-a` and 4.739 in the demo. A stretched v2 raised it to 6.09 but the false alarms went from 105 to
   454, so v2 was not adopted.
   Source: report §9, §12; `docs/results/p6e-m71-a-latency.json`, `docs/results/p7k-reprocessing-v2.json` (`events_m5_plus`).

8. **Why Avro and Parquet?**
   The course contract asks for Avro with epoch milliseconds in live runs and Parquet with TIMESTAMP columns in bounded runs; our
   bounded files keep both. In Experiment 5 Parquet was larger on disk for three of four tables, and Hive read it 1.8-2.6 times
   faster than Avro.
   Source: report §5, §14; `docs/results/p7h-performance.json`.

9. **How is v2 switched and rolled back?**
   v1 and v2 are separate partitions (`rule_version`, `model_version`) of the same tables, so nothing is overwritten. Readers use a
   view; switching and rolling back is one `CREATE OR REPLACE VIEW`, shown on the Dev hour as 476 rows (v1), 526 (v2), 476 (v1). The
   new prediction field `calibration` has a default, so Hive reads the old files as "uncalibrated".
   Source: report §12; `docs/results/p9-hive-pass.json`.

10. **What would you do differently?**
    Our view, from the limits we found: we would make one continuous 14-day run, because the per-day runs carry no state across
    midnight, and we would run Experiments 2 and 4 on a full day instead of one hour. We would train the magnitude model with larger
    events than M 4.45. With Flink or Kafka Streams the reorder buffer and the exactly-once outputs would likely need less own code
    (reasoning only).
    Source: report §10, §17, §18.

11. **How do you know live equals bounded?**
    `src/replay/reconcile.py` compares the two runs by deterministic keys (triggers, station health, the latest state of every
    candidate, matches, predictions, UC3 features and forecasts), ignores wall-clock columns, and classifies every difference. It
    found 0 differences for all 14 days and for UC3, and Hive's row counts per run equal the export in all 9 tables.
    Source: report §10.

12. **Why does the UC2 matched rate fall over the two weeks?**
    It falls from 0.611 on 07-06 to 0.242 on 07-17, while the candidates per day stay at 3,192-3,832 from 07-07. Our hypothesis, not
    proven: candidates come mainly from noise-triggered station groups that do not decay, while matchable events do.
    Source: report §7; `docs/results/p8e-14day.json`.

13. **The UC3 model beats the base rate in Brier score. Why is its AUC lower?**
    Brier skill is 0.288 (2018) and 0.262 (2019), but the AUC is 0.793 against 0.839 and 0.880 against 0.902. The course features carry
    a cell's long-term rate only through `rate_ratio_7d`, so the model ranks cells worse than the base rate does. The base rate is 0
    in 36 of the 140 cells with the course definition.
    Source: report §8; `docs/results/p5d-metrics-p5-backtest-d1.json`.

14. **How fast is the alert, and why is there a blind zone?**
    For the M7.1 the third trigger came 3.49 s after the origin and the alert row 18.56 s after it; the largest part of the budget is
    the lag from a chunk being sent to UC1 being ready (7.1 s median). Ridgecrest and Trona are so close that the S wave arrives
    before the alert; Las Vegas gets 45.98 s.
    Source: report §9; `docs/results/p6e-m71-a-latency.json`.

15. **How do you move event time on quiet partitions?**
    Spark's watermark is global to a query, so busy partitions advance quiet ones. UC1 therefore uses no watermark and moves event
    time per partition itself, through the chunks and the heartbeats; the spike showed that the heartbeat-only partitions fired their
    timer in the first batch whose watermark passed it.
    Source: report §3, §6.

16. **Experiment 2 shows recall 0.109 for jitter 5 s and L = 1 s. Is that right?**
    It is the scorer's figure, but it is not comparable: the scorer counts only the picks of stations with at least one `TRIGGER_ON`,
    and only 5 of 40 stations triggered, so it counts 92 picks instead of 1,084. On all 1,084 picks the recall is 0.009, our own
    calculation. No other recall of the report is affected (22 runs checked).
    Source: report §11; `docs/results/p9-recall-denominators.json`.

17. **Why did you not write the `seis.*` topics?**
    On purpose: the project wrote scratch topics `p1.*` to `p6.*` with the same partitioning and the unchanged course producers, so no
    run could corrupt the canonical set. This is listed as a deviation.
    Source: report §4, §18.

18. **Does it fit and scale on one laptop?**
    The Docker VM has 8 GB; the services have 5,248 MiB together and each Spark job container 2,048 MiB. UC1 at 4 threads did not fit
    a full day into its container (the memory guard stopped it at 1,916.9 MiB), and HiveServer2 runs close to its 1,536 MiB limit.
    On one day 2 threads gave 52 % more messages per second than 1.
    Source: report §4, §14, §16; `docs/results/p9-exp5-day.json`.

19. **Is the 14-day result one continuous run?**
    No: 14 runs of one day each, live and bounded, scored together as a derived 14-day set. No detector or candidate state crosses
    midnight; a continuous run could differ near 00:00, which we did not measure.
    Source: report §10, §18.

20. **How is provenance recorded?**
    Every run writes one row to `experiment_runs` with the code commit, source offsets, replay speed, lateness and the rule, feature
    and model versions; the 30 evidence runs have 30 rows. Five of them record a commit with uncommitted changes (`-dirty`), which the
    report states.
    Source: report §15.
