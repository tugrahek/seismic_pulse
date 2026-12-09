-- Phase 1 scratch tables (database "spike"): external tables over files written by the Spark jobs.
-- Idempotent on purpose (IF NOT EXISTS), unlike the course contract DDL. The contract tables in the default database are not touched.
CREATE DATABASE IF NOT EXISTS spike;

-- Bounded skeleton output (Parquet), one row per waveform chunk. Each run writes to its own folder run_id=<id>: Spark's
-- file sink keeps a commit log per output directory and silently skips a batch that a directory has already committed,
-- so two runs must never share one. run_id is therefore a partition column here, not a data column.
-- (An earlier table, spike.chunk_index_pq with run_id as a data column, holds the first run and is superseded.)
CREATE EXTERNAL TABLE IF NOT EXISTS spike.chunk_index_runs_pq (
  seed_id STRING,
  start_event_ms BIGINT,
  sampling_rate DOUBLE,
  n_samples INT,
  kafka_partition INT,
  kafka_offset BIGINT,
  kafka_ts_ms BIGINT)
PARTITIONED BY (run_id STRING, rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/spike/phase1/bounded/chunk_index_runs_pq/';

-- Same columns as the contract table experiment_runs.
CREATE EXTERNAL TABLE IF NOT EXISTS spike.experiment_runs (
  run_id STRING,
  track STRING,
  run_kind STRING,
  assets_version STRING,
  code_commit STRING,
  rule_version STRING,
  feature_version STRING,
  model_versions STRING,
  source_offsets STRING,
  replay_speed STRING,
  replay_offset_ms BIGINT,
  reorder_lateness_ms BIGINT,
  start_time TIMESTAMP,
  end_time TIMESTAMP)
STORED AS PARQUET
LOCATION '/spike/phase1/bounded/experiment_runs/';

-- Avro probe: same columns and partitions as the contract tables candidates_avro and predictions_avro.
CREATE EXTERNAL TABLE IF NOT EXISTS spike.candidates_avro (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/phase1/live/avro_probe/candidates_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS spike.predictions_avro (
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
LOCATION '/spike/phase1/live/avro_probe/predictions_avro/';

-- Phase 1b: live-mode output of the chunk index (Avro, one folder per run, as above).
CREATE EXTERNAL TABLE IF NOT EXISTS spike.chunk_index_runs_avro (
  seed_id STRING,
  start_event_ms BIGINT,
  sampling_rate DOUBLE,
  n_samples INT,
  kafka_partition INT,
  kafka_offset BIGINT,
  kafka_ts_ms BIGINT)
PARTITIONED BY (run_id STRING, rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/phase1/live/chunk_index_runs_avro/';

-- Phase 1b: rows emitted by the event-time timer probe (one row per timer firing).
CREATE EXTERNAL TABLE IF NOT EXISTS spike.timer_probe_runs (
  kafka_partition BIGINT,
  expiry_ms BIGINT,
  watermark_ms BIGINT,
  first_seen_ms BIGINT,
  last_chunk_ms BIGINT,
  n_chunks BIGINT,
  n_heartbeats BIGINT)
PARTITIONED BY (run_id STRING, rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/spike/phase1/bounded/timer_probe_runs/';

-- Same probe rows when the probe runs in live mode (the launcher writes live output under /live/).
CREATE EXTERNAL TABLE IF NOT EXISTS spike.timer_probe_runs_live (
  kafka_partition BIGINT,
  expiry_ms BIGINT,
  watermark_ms BIGINT,
  first_seen_ms BIGINT,
  last_chunk_ms BIGINT,
  n_chunks BIGINT,
  n_heartbeats BIGINT)
PARTITIONED BY (run_id STRING, rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/spike/phase1/live/timer_probe_runs/';
