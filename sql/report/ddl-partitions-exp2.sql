-- Phase 9c, Experiment 2 (late data): the first-repeat cells of tags a (jitter 0) and b (jitter 5); each root holds the L = 1 s and L = 5 s run.
-- Folders: /spike/phase7/<tag>/seismic/live/<table>/... as logged by the 7j sessions (out/p7i) and copied by the local exports out/export/p7i-a, -b.
ALTER TABLE report.triggers ADD IF NOT EXISTS
  PARTITION (src='p7i-a', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7i-a/seismic/live/triggers_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7i-b', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7i-b/seismic/live/triggers_avro/rule_version=v1/dt=2019-07-06';

ALTER TABLE report.candidates ADD IF NOT EXISTS
  PARTITION (src='p7i-a', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7i-a/seismic/live/candidates_avro/rule_version=v1/dt=2019-07-06'
  PARTITION (src='p7i-b', rule_version='v1', dt='2019-07-06') LOCATION '/spike/phase7/p7i-b/seismic/live/candidates_avro/rule_version=v1/dt=2019-07-06';

ALTER TABLE report.station_health ADD IF NOT EXISTS
  PARTITION (src='p7i-a', dt='2019-07-06') LOCATION '/spike/phase7/p7i-a/seismic/live/station_health_avro/dt=2019-07-06'
  PARTITION (src='p7i-b', dt='2019-07-06') LOCATION '/spike/phase7/p7i-b/seismic/live/station_health_avro/dt=2019-07-06';
