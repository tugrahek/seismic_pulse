-- Scratch tables of Phase 2b over test outputs under /spike/phase2 (not part of the output contract).
-- Late chunks of the fixture runs (bounded, Parquet) and the triggers and health of the live runs on the Dev hour (Avro).
CREATE DATABASE IF NOT EXISTS spike;

CREATE EXTERNAL TABLE IF NOT EXISTS spike.uc1_late_chunks_fix_pq (
  run_id STRING,
  seed_id STRING,
  start_event_ms BIGINT,
  n_samples INT,
  kafka_partition INT,
  kafka_offset BIGINT,
  clock_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/spike/phase2/fix/bounded/late_chunks';

CREATE EXTERNAL TABLE IF NOT EXISTS spike.uc1_triggers_hour_avro (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/phase2/hour/live/triggers_avro';

CREATE EXTERNAL TABLE IF NOT EXISTS spike.uc1_health_hour_avro (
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
LOCATION '/spike/phase2/hour/live/station_health_avro';
