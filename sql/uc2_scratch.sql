-- Scratch table of Phase 3c over the history side table of the hour runs (Avro, live and bounded run in one table; not
-- part of the output contract). <TAG> is the tag of the hour run: scripts/uc2-hive.ps1 fills it in. Register partitions
-- with MSCK REPAIR TABLE, then read it with fetch-only queries.
CREATE DATABASE IF NOT EXISTS spike;

CREATE EXTERNAL TABLE IF NOT EXISTS spike.uc2_candidate_transitions_avro (
  candidate_id STRING,
  state STRING,
  state_event_ms BIGINT,
  catalog_event_id STRING,
  catalog_version INT,
  run_id STRING)
PARTITIONED BY (rule_version STRING, dt STRING)
STORED AS AVRO
LOCATION '/spike/phase3/uc2-hour-<TAG>/side/candidate_transitions_avro';
