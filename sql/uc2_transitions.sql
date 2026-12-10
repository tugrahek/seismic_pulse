-- History side table of the UC2 candidates (Phase 3): every step of every candidate with its event time, which the
-- contract table candidates_avro does not carry. Not part of the output contract; one table for live and bounded runs.
-- The folder is side/ because Windows, where the export is scored, reserves the name aux. Register partitions with
-- MSCK REPAIR TABLE.
CREATE EXTERNAL TABLE IF NOT EXISTS candidate_transitions_avro (
  candidate_id STRING,
  state STRING,
  state_event_ms BIGINT,
  catalog_event_id STRING,
  catalog_version INT,
  run_id STRING)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/seismic/side/candidate_transitions_avro';
