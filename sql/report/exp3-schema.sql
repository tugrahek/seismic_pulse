-- @screenshot exp3-schema: v1 and v2 prediction files read through one table, calibration defaulted for v1
-- @scope p7k-b-r2 (model v1 files) and p7k-b-v2 (model v2 files)
-- One table (report.predictions_v2), one Avro reader schema with the new field calibration (default "uncalibrated"): the files of model v1
-- have no such field and read the default; the files of model v2 carry "stretch".
SELECT run_id, model_version, calibration, count(*) AS `rows`
FROM report.predictions_v2
WHERE src = 'p7k-b'
GROUP BY run_id, model_version, calibration
ORDER BY run_id, model_version;
