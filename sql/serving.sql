-- Serving layer (Phase 4), beside the course contract: contract.hql stays as shipped and is not repeated here.
-- Apply with scripts/hive-register.ps1, which also registers the partitions. The tables are created if missing (they
-- are EXTERNAL: dropping one keeps its files). The views are dropped and created again every time, so that what Hive
-- holds always follows this file.

-- The Parquet copies written by the bounded runs, with the columns and partitions of their Avro contract tables. The
-- folders keep the contract table names, which the course scorer looks for. Times stay BIGINT epoch milliseconds.
CREATE EXTERNAL TABLE IF NOT EXISTS triggers_pq (
  run_id STRING,
  trigger_id STRING,
  seed_id STRING,
  kind STRING,
  trigger_event_ms BIGINT,
  peak_ratio DOUBLE,
  emitted_wall_ms BIGINT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/triggers_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS candidates_pq (
  run_id STRING,
  candidate_id STRING,
  state STRING,
  first_trigger_event_ms BIGINT,
  stations ARRAY<STRING>,
  catalog_event_id STRING,
  catalog_version INT)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/candidates_avro/';

CREATE EXTERNAL TABLE IF NOT EXISTS station_health_pq (
  run_id STRING,
  seed_id STRING,
  minute_event_ms BIGINT,
  chunks INT,
  duplicates INT,
  chunks_too_late INT,
  gap_seconds DOUBLE,
  mean_delay_ms BIGINT)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/seismic/bounded/station_health_avro/';

-- The same rows with UTC TIMESTAMP columns for the times. from_utc_timestamp reads an integer as epoch milliseconds,
-- whatever the session settings. mean_delay_ms is a duration and gets none.
DROP VIEW IF EXISTS triggers_pq_v;
CREATE VIEW triggers_pq_v AS
SELECT t.*,
  from_utc_timestamp(t.trigger_event_ms, 'UTC') AS trigger_event_ts,
  from_utc_timestamp(t.emitted_wall_ms, 'UTC') AS emitted_wall_ts
FROM triggers_pq t;

DROP VIEW IF EXISTS candidates_pq_v;
CREATE VIEW candidates_pq_v AS
SELECT c.*, from_utc_timestamp(c.first_trigger_event_ms, 'UTC') AS first_trigger_event_ts
FROM candidates_pq c;

DROP VIEW IF EXISTS station_health_pq_v;
CREATE VIEW station_health_pq_v AS
SELECT h.*, from_utc_timestamp(h.minute_event_ms, 'UTC') AS minute_event_ts
FROM station_health_pq h;

-- One row per run_id over experiment_runs, which holds one row per process segment (UC1 and UC2 of a pipeline run, or a
-- resumed job). The columns of the contract table, plus the number of segments. A text column on which segments disagree
-- lists the values, a numeric one is NULL; source_offsets of several segments is a JSON array.
DROP VIEW IF EXISTS experiment_runs_by_run;
CREATE VIEW experiment_runs_by_run AS
SELECT run_id,
  concat_ws(',', sort_array(collect_set(track))) AS track,
  concat_ws(',', sort_array(collect_set(run_kind))) AS run_kind,
  concat_ws(',', sort_array(collect_set(assets_version))) AS assets_version,
  concat_ws(',', sort_array(collect_set(code_commit))) AS code_commit,
  concat_ws(',', sort_array(collect_set(rule_version))) AS rule_version,
  concat_ws(',', sort_array(collect_set(feature_version))) AS feature_version,
  concat_ws(',', sort_array(collect_set(model_versions))) AS model_versions,
  CASE WHEN count(*) = 1 THEN max(source_offsets)
       ELSE concat('[', concat_ws(',', sort_array(collect_set(source_offsets))), ']') END AS source_offsets,
  concat_ws(',', sort_array(collect_set(replay_speed))) AS replay_speed,
  CASE WHEN min(replay_offset_ms) = max(replay_offset_ms) THEN max(replay_offset_ms) END AS replay_offset_ms,
  CASE WHEN min(reorder_lateness_ms) = max(reorder_lateness_ms) THEN max(reorder_lateness_ms) END AS reorder_lateness_ms,
  min(start_time) AS start_time,
  max(end_time) AS end_time,
  count(*) AS segments
FROM experiment_runs
GROUP BY run_id;
