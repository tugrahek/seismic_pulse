-- Phase 9: the model registry of the ML platform, one row per model file of conf/models/ (scripts/p9_model_registry.py,
-- docs/results/p9-model-registry.tsv). Generated from the versioned JSON files after the runs; no run wrote it.
-- scripts/report-hive.ps1 puts the file into the new folder /spike/report/model_registry before this file runs (never over an existing file).
-- External, external.table.purge false: dropping the table deletes no file.
CREATE EXTERNAL TABLE IF NOT EXISTS report.model_registry (
  model_name STRING, model_version STRING, model_type STRING, feature_version STRING, features ARRAY<STRING>, coefficients ARRAY<DOUBLE>,
  intercept DOUBLE, train_years STRING, source_file STRING, sha256 STRING, status STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' COLLECTION ITEMS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/spike/report/model_registry'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');
