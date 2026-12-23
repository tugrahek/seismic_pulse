-- Phase 9c, Experiment 3 (v2): tag b of 7k holds run p7k-b-v2 (rules v2 + model v2) and p7k-b-r2 (rules v2 + model v1).
-- Folders: /spike/phase7/p7k-b/seismic/live/... as logged by the 7k session (out/p7k) and copied by the local export out/export/p7k-b.
-- The v1 baseline is p7-exp1b-0706-live in the default database (read there, not registered here).
ALTER TABLE report.triggers ADD IF NOT EXISTS
  PARTITION (src='p7k-b', rule_version='v2', dt='2019-07-06') LOCATION '/spike/phase7/p7k-b/seismic/live/triggers_avro/rule_version=v2/dt=2019-07-06';

ALTER TABLE report.predictions_v2 ADD IF NOT EXISTS
  PARTITION (src='p7k-b', model_name='eew_magnitude', model_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7k-b/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v1/dt=2019-07-06'
  PARTITION (src='p7k-b', model_name='eew_magnitude', model_version='v2', dt='2019-07-06') LOCATION '/spike/phase7/p7k-b/seismic/live/predictions_avro/model_name=eew_magnitude/model_version=v2/dt=2019-07-06';
