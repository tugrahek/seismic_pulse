-- @screenshot exp3-v1-v2: v1 beside v2 in Hive, trigger and prediction counts per rule_version and model_version
-- @scope p7-exp1b-0706-live (v1), p7k-b-r2 (rules v2, model v1), p7k-b-v2 (rules v2, model v2)
-- v1: the baseline p7-exp1b-0706-live in the default database; v2: the two 7k runs in database report (rules v2; model v1 for r2, v2 for v2).
SELECT t.run_id, t.rule_version, p.model_version, t.trigger_rows, p.prediction_rows, p.alerted
FROM (SELECT run_id, rule_version, count(*) AS trigger_rows FROM default.triggers_avro
      WHERE dt = '2019-07-06' AND rule_version = 'v1' AND run_id = 'p7-exp1b-0706-live' GROUP BY run_id, rule_version
      UNION ALL
      SELECT run_id, rule_version, count(*) AS trigger_rows FROM report.triggers
      WHERE src = 'p7k-b' AND rule_version = 'v2' GROUP BY run_id, rule_version) t
JOIN (SELECT run_id, model_version, count(*) AS prediction_rows, sum(CASE WHEN alerted THEN 1 ELSE 0 END) AS alerted FROM default.predictions_avro
      WHERE dt = '2019-07-06' AND model_name = 'eew_magnitude' AND run_id = 'p7-exp1b-0706-live' GROUP BY run_id, model_version
      UNION ALL
      SELECT run_id, model_version, count(*) AS prediction_rows, sum(CASE WHEN alerted THEN 1 ELSE 0 END) AS alerted FROM report.predictions_v2
      WHERE src = 'p7k-b' GROUP BY run_id, model_version) p ON p.run_id = t.run_id
ORDER BY t.run_id;
