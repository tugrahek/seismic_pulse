-- @screenshot exp5-formats: the same aggregate over triggers_avro and triggers_pq with its time
-- @scope p7-exp1b-0704 ... p7-exp1c-0707, -live (Avro) and -bounded (Parquet)
-- The four days of Experiment 1: the live rows in Avro, the bounded rows in Parquet; scripts/report-hive.ps1 prints the time of the query.
SELECT run_id, 'avro' AS format, count(*) AS trigger_rows, round(avg(peak_ratio), 3) AS mean_peak_ratio
FROM default.triggers_avro
WHERE dt BETWEEN '2019-07-04' AND '2019-07-07' AND run_id IN ('p7-exp1b-0704-live', 'p7-exp1b-0705-live', 'p7-exp1b-0706-live', 'p7-exp1c-0707-live')
GROUP BY run_id
UNION ALL
SELECT run_id, 'parquet' AS format, count(*) AS trigger_rows, round(avg(peak_ratio), 3) AS mean_peak_ratio
FROM default.triggers_pq
WHERE dt BETWEEN '2019-07-04' AND '2019-07-07' AND run_id IN ('p7-exp1b-0704-bounded', 'p7-exp1b-0705-bounded', 'p7-exp1b-0706-bounded', 'p7-exp1c-0707-bounded')
GROUP BY run_id
ORDER BY run_id;
