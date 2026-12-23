-- @screenshot demo-hive: rows per table of database demo for the demo run, triggers, candidate rows and the prediction
-- @scope the demo run that demo-hive.ps1 registered in database demo (one run id, shown in the result)
-- Rows per table of database demo (read only; demo-hive.ps1 points it at one demo run, see docs/runbook.md section 8).
SELECT 'triggers_avro' AS demo_table, max(run_id) AS run_id, count(*) AS n FROM demo.triggers_avro
UNION ALL SELECT 'candidates_avro', max(run_id), count(*) FROM demo.candidates_avro
UNION ALL SELECT 'predictions_avro', max(run_id), count(*) FROM demo.predictions_avro
ORDER BY demo_table;
