-- Phase 9c, Experiment 4 (fault tolerance): the interrupted runs of tags b to e of 7i and their reference p7i-a-j0l1r1 (tag a of 7j).
-- Folders: /spike/phase7/<tag>/seismic/live/... as logged by the sessions (out/p7x4, out/p7i) and copied by the local exports out/export/<tag>.
-- The p7i-a partitions of report.triggers and report.candidates are registered by ddl-partitions-exp2.sql (ADD IF NOT EXISTS keeps one).
ALTER TABLE report.triggers ADD IF NOT EXISTS
  PARTITION (src='p7i-a', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7i-a/seismic/live/triggers_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-b', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-b/seismic/live/triggers_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-c', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-c/seismic/live/triggers_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-d', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-d/seismic/live/triggers_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-e', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-e/seismic/live/triggers_avro/rule_version=v1/dt=2019-07-06';

ALTER TABLE report.candidates ADD IF NOT EXISTS
  PARTITION (src='p7i-a', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7i-a/seismic/live/candidates_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-b', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-b/seismic/live/candidates_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-c', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-c/seismic/live/candidates_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-d', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-d/seismic/live/candidates_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-e', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-e/seismic/live/candidates_avro/rule_version=v1/dt=2019-07-06';

ALTER TABLE report.predictions ADD IF NOT EXISTS
  PARTITION (src='p7i-a', model_name='eew_magnitude', model_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7i-a/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-b', model_name='eew_magnitude', model_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-b/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-c', model_name='eew_magnitude', model_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-c/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-d', model_name='eew_magnitude', model_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-d/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06'
  PARTITION (src='p7x4-e', model_name='eew_magnitude', model_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7x4-e/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06';
