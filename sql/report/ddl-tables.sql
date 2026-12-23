-- Phase 9c: database "report" and its external tables over existing scratch folders (no data is copied). Run by scripts/report-hive.ps1.
-- Safety: every table is EXTERNAL with external.table.purge false, so DROP TABLE or DROP PARTITION never deletes a file; the database has
-- its own new, empty folder below /spike/report (never an existing data folder, because DROP DATABASE would delete its folder; this pack
-- never drops the database). The tables' own locations are empty folders below that database folder; the data is reached only through
-- partitions registered one by one (ddl-partitions-*.sql) on folders listed in the committed results and the local exports. Nothing here
-- reads or writes /seismic, the default database or database demo; checked by scripts/report_hive_lib.py guard.

CREATE DATABASE IF NOT EXISTS report LOCATION '/spike/report/report.db';

CREATE EXTERNAL TABLE IF NOT EXISTS report.triggers (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (src STRING, rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/report/report.db/triggers'
TBLPROPERTIES ('external.table.purge'='false');

CREATE EXTERNAL TABLE IF NOT EXISTS report.candidates (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (src STRING, rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/report/report.db/candidates'
TBLPROPERTIES ('external.table.purge'='false');

CREATE EXTERNAL TABLE IF NOT EXISTS report.station_health (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  duplicates INT,
  chunks_too_late INT,
  gap_seconds DOUBLE,
  mean_delay_ms BIGINT)
PARTITIONED BY (src STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/report/report.db/station_health'
TBLPROPERTIES ('external.table.purge'='false');

CREATE EXTERNAL TABLE IF NOT EXISTS report.predictions (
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
PARTITIONED BY (src STRING, model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/report/report.db/predictions'
TBLPROPERTIES ('external.table.purge'='false');

-- Experiment 3: one table whose Avro reader schema is the course schema plus the defaulted v2 field (src/seismic/v2.py extend_schema:
-- ["string","null"], default "uncalibrated"); v1 files have no such field and read it as the default, v2 files as written.
CREATE EXTERNAL TABLE IF NOT EXISTS report.predictions_v2
PARTITIONED BY (src STRING, model_name STRING, model_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/report/report.db/predictions_v2'
TBLPROPERTIES ('external.table.purge'='false', 'avro.schema.literal'='{"type":"record","name":"predictions_avro","namespace":"edu.hpdp.seismic","fields":[{"name":"run_id","type":"string"},{"name":"entity_id","type":"string"},{"name":"features","type":{"type":"map","values":"double"}},{"name":"prediction","type":"double"},{"name":"baseline","type":["null","double"],"default":null},{"name":"alerted","type":["null","boolean"],"default":null},{"name":"is_warmup","type":"boolean"},{"name":"event_ms","type":"long"},{"name":"third_chunk_arrival_wall_ms","type":["null","long"],"default":null},{"name":"ready_wall_ms","type":["null","long"],"default":null},{"name":"emitted_wall_ms","type":"long"},{"name":"calibration","type":["string","null"],"default":"uncalibrated"}]}');

-- UC3 acceptance: the course catalog CSV that Phase 5b put into HDFS (log out/logs/p5b_b_hive_csv_put.txt, 797,911 rows); read only.
CREATE EXTERNAL TABLE IF NOT EXISTS report.catalog_csv (
  available_at STRING,
  event_id STRING,
  version INT,
  origin_time STRING,
  lat DOUBLE,
  lon DOUBLE,
  depth_km DOUBLE,
  magnitude DOUBLE,
  mag_type STRING,
  is_slot_tick STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/spike/phase5/catalog_csv-b'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');
