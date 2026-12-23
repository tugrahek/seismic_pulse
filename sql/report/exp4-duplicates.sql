-- @screenshot exp4-duplicates: counts, distinct keys and duplicates per interrupted run and the reference in Hive
-- @scope the 12 runs p7x4-b-* ... p7x4-e-* and the reference p7i-a-j0l1r1
-- Each interrupted and resumed run against the uninterrupted reference p7i-a-j0l1r1: rows, and rows minus distinct keys (0 = no duplicate).
SELECT t.run_id, t.trigger_rows, t.trigger_dups, c.candidate_rows, c.candidate_dups, p.prediction_rows, p.prediction_dups
FROM (SELECT run_id, count(*) AS trigger_rows, count(*) - count(DISTINCT trigger_id) AS trigger_dups FROM report.triggers
      WHERE src IN ('p7i-a', 'p7x4-b', 'p7x4-c', 'p7x4-d', 'p7x4-e') AND (run_id LIKE 'p7x4-%' OR run_id = 'p7i-a-j0l1r1') GROUP BY run_id) t
JOIN (SELECT run_id, count(*) AS candidate_rows,
             count(*) - count(DISTINCT concat_ws('|', candidate_id, state, coalesce(catalog_event_id, ''), cast(coalesce(catalog_version, 0) AS STRING),
                                                 cast(first_trigger_event_ms AS STRING), concat_ws(',', stations))) AS candidate_dups
      FROM report.candidates WHERE src IN ('p7i-a', 'p7x4-b', 'p7x4-c', 'p7x4-d', 'p7x4-e') GROUP BY run_id) c ON c.run_id = t.run_id
JOIN (SELECT run_id, count(*) AS prediction_rows, count(*) - count(DISTINCT entity_id) AS prediction_dups FROM report.predictions
      WHERE src IN ('p7i-a', 'p7x4-b', 'p7x4-c', 'p7x4-d', 'p7x4-e') GROUP BY run_id) p ON p.run_id = t.run_id
ORDER BY t.run_id;
