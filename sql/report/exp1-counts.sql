-- @screenshot exp1-counts: rows per table for a live and a bounded run of one day, side by side
-- @scope p7-exp1b-0706-live (Avro) and p7-exp1b-0706-bounded (Parquet)
-- 2019-07-06: the live run in the Avro contract tables, the bounded run in the Parquet copies of the serving layer (sql/serving.sql).
SELECT t.run_id, t.fmt AS table_format, t.trigger_rows, h.health_rows, c.candidate_rows
FROM (SELECT run_id, 'avro' AS fmt, count(*) AS trigger_rows FROM default.triggers_avro WHERE dt = '2019-07-06' AND run_id = 'p7-exp1b-0706-live' GROUP BY run_id
      UNION ALL
      SELECT run_id, 'parquet' AS fmt, count(*) AS trigger_rows FROM default.triggers_pq WHERE dt = '2019-07-06' AND run_id = 'p7-exp1b-0706-bounded' GROUP BY run_id) t
JOIN (SELECT run_id, count(*) AS health_rows FROM default.station_health_avro WHERE dt = '2019-07-06' AND run_id = 'p7-exp1b-0706-live' GROUP BY run_id
      UNION ALL
      SELECT run_id, count(*) AS health_rows FROM default.station_health_pq WHERE dt = '2019-07-06' AND run_id = 'p7-exp1b-0706-bounded' GROUP BY run_id) h ON h.run_id = t.run_id
JOIN (SELECT run_id, count(*) AS candidate_rows FROM default.candidates_avro WHERE dt = '2019-07-06' AND run_id = 'p7-exp1b-0706-live' GROUP BY run_id
      UNION ALL
      SELECT run_id, count(*) AS candidate_rows FROM default.candidates_pq WHERE dt = '2019-07-06' AND run_id = 'p7-exp1b-0706-bounded' GROUP BY run_id) c ON c.run_id = t.run_id
ORDER BY t.run_id;
