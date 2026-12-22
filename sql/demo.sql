-- Phase 8i: the Hive part of the demo (scripts/demo-hive.ps1). External tables in a separate database "demo", with the columns and formats of
-- the contract tables (course-assets-v1/contract/contract.hql) and of sql/uc2_transitions.sql, pointed at the output of one demo run below
-- /spike/demo/<tag>/out. Nothing here writes to /seismic or changes a table of the default database: scripts/demo_lib.py (render, guard) fills
-- in the placeholders and refuses any statement that changes a table outside database demo, a managed table or a purge of files.
-- A table is dropped and created again to point it at another run: it is external and keeps external.table.purge false, so no file is deleted
-- (demo-hive.ps1 first checks every existing demo table with DESCRIBE FORMATTED). Sessions run in UTC (scripts/hive.ps1).

-- @ddl
CREATE DATABASE IF NOT EXISTS demo;

DROP TABLE IF EXISTS demo.triggers_avro;
CREATE EXTERNAL TABLE demo.triggers_avro (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '{{OUT}}/live/triggers_avro'
TBLPROPERTIES ('external.table.purge'='false');

DROP TABLE IF EXISTS demo.candidates_avro;
CREATE EXTERNAL TABLE demo.candidates_avro (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '{{OUT}}/live/candidates_avro'
TBLPROPERTIES ('external.table.purge'='false');

DROP TABLE IF EXISTS demo.station_health_avro;
CREATE EXTERNAL TABLE demo.station_health_avro (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  duplicates INT,
  chunks_too_late INT,
  gap_seconds DOUBLE,
  mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '{{OUT}}/live/station_health_avro'
TBLPROPERTIES ('external.table.purge'='false');

DROP TABLE IF EXISTS demo.predictions_avro;
CREATE EXTERNAL TABLE demo.predictions_avro (
  run_id STRING,
  entity_id STRING,
  features MAP<STRING,DOUBLE>,
  prediction DOUBLE,
  baseline DOUBLE,
  alerted BOOLEAN,
  is_warmup BOOLEAN,
  event_ms BIGINT,
  third_chunk_arrival_wall_ms BIGINT,
  ready_wall_ms BIGINT,
  emitted_wall_ms BIGINT)
PARTITIONED BY (model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO
LOCATION '{{OUT}}/live/predictions_avro'
TBLPROPERTIES ('external.table.purge'='false');

DROP TABLE IF EXISTS demo.candidate_transitions_avro;
CREATE EXTERNAL TABLE demo.candidate_transitions_avro (
  candidate_id STRING,
  state STRING,
  state_event_ms BIGINT,
  catalog_event_id STRING,
  catalog_version INT,
  run_id STRING)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '{{OUT}}/side/candidate_transitions_avro'
TBLPROPERTIES ('external.table.purge'='false');

MSCK REPAIR TABLE demo.triggers_avro;
MSCK REPAIR TABLE demo.candidates_avro;
MSCK REPAIR TABLE demo.station_health_avro;
MSCK REPAIR TABLE demo.predictions_avro;
MSCK REPAIR TABLE demo.candidate_transitions_avro;

-- @query counts: Rows per demo table (compared with the rows read from the output files)
SELECT 'triggers_avro' AS demo_table, count(*) AS n FROM demo.triggers_avro
UNION ALL SELECT 'candidates_avro', count(*) FROM demo.candidates_avro
UNION ALL SELECT 'station_health_avro', count(*) FROM demo.station_health_avro
UNION ALL SELECT 'predictions_avro', count(*) FROM demo.predictions_avro
UNION ALL SELECT 'candidate_transitions_avro', count(*) FROM demo.candidate_transitions_avro;

-- @query triggers: Triggers of this run by station and time (UTC)
SELECT split(seed_id, '[.]')[1] AS station, kind,
       concat(from_unixtime(trigger_event_ms DIV 1000, 'HH:mm:ss'), '.', lpad(cast(trigger_event_ms % 1000 AS STRING), 3, '0')) AS utc_time,
       round(peak_ratio, 2) AS peak_ratio
FROM demo.triggers_avro
WHERE run_id = '{{RUN_ID}}'
ORDER BY utc_time, station;

-- @query candidates: Candidates of this run: number of stations and state
SELECT substr(candidate_id, 1, 8) AS candidate, state, size(stations) AS n_stations,
       concat(from_unixtime(first_trigger_event_ms DIV 1000, 'HH:mm:ss'), '.', lpad(cast(first_trigger_event_ms % 1000 AS STRING), 3, '0')) AS first_trigger_utc,
       catalog_event_id
FROM demo.candidates_avro
WHERE run_id = '{{RUN_ID}}'
ORDER BY first_trigger_utc, candidate, n_stations;

-- @query magnitude: The magnitude prediction(s) of this run (model eew_magnitude v1)
SELECT substr(entity_id, 1, 8) AS candidate, model_name, model_version, round(prediction, 2) AS predicted_magnitude, alerted,
       concat(from_unixtime(event_ms DIV 1000, 'HH:mm:ss'), '.', lpad(cast(event_ms % 1000 AS STRING), 3, '0')) AS first_trigger_utc,
       emitted_wall_ms - third_chunk_arrival_wall_ms AS ms_from_third_chunk_to_emit
FROM demo.predictions_avro
WHERE run_id = '{{RUN_ID}}'
ORDER BY first_trigger_utc, candidate;

-- @query evidence: Finished evidence run {{EVIDENCE_RUN}} (contract tables): the M7.1 candidate, its states with their event time, its catalog match and its prediction
SELECT substr(c.candidate_id, 1, 8) AS candidate, c.state, size(c.stations) AS n_stations,
       from_unixtime(t.state_event_ms DIV 1000, 'HH:mm:ss') AS state_event_utc,
       c.catalog_event_id, c.catalog_version, p.model_version, round(p.prediction, 2) AS predicted_magnitude, p.alerted
FROM candidates_avro c
LEFT JOIN (SELECT candidate_id, state, state_event_ms FROM candidate_transitions_avro
           WHERE run_id = '{{EVIDENCE_RUN}}' AND dt = '2019-07-06') t
  ON t.candidate_id = c.candidate_id AND t.state = c.state
LEFT JOIN (SELECT entity_id, model_version, prediction, alerted FROM predictions_avro
           WHERE run_id = '{{EVIDENCE_RUN}}' AND model_name = 'eew_magnitude' AND dt = '2019-07-06') p
  ON p.entity_id = c.candidate_id
WHERE c.run_id = '{{EVIDENCE_RUN}}' AND c.dt = '2019-07-06'
  AND c.first_trigger_event_ms BETWEEN {{M71_FROM}} AND {{M71_TO}}
ORDER BY candidate, state_event_utc, n_stations;
