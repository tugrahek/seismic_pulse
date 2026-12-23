-- @screenshot uc2-counts: candidates per state and run_id in Hive, Dev day and 14 days
-- @scope p3-live-dev-a (Dev day) and the 14 live runs p7-exp1b-0704-live ... p8-0717-live
SELECT run_id, count(*) AS candidate_rows,
       sum(CASE WHEN state = 'PRELIMINARY' THEN 1 ELSE 0 END) AS preliminary,
       sum(CASE WHEN state = 'CONFIRMED' THEN 1 ELSE 0 END) AS confirmed,
       sum(CASE WHEN state = 'DISCARDED' THEN 1 ELSE 0 END) AS discarded,
       sum(CASE WHEN state = 'MATCHED' THEN 1 ELSE 0 END) AS matched,
       sum(CASE WHEN state = 'REVISED' THEN 1 ELSE 0 END) AS revised,
       sum(CASE WHEN state = 'UNMATCHED' THEN 1 ELSE 0 END) AS unmatched
FROM default.candidates_avro
WHERE dt BETWEEN '2019-07-04' AND '2019-07-17'
  AND run_id IN ('p3-live-dev-a', 'p7-exp1b-0704-live', 'p7-exp1b-0705-live', 'p7-exp1b-0706-live', 'p7-exp1c-0707-live',
                 'p8-0708-live', 'p8-0709-live', 'p8-0710-live', 'p8-0711-live', 'p8-0712-live', 'p8-0713-live',
                 'p8-0714-live', 'p8b-0715-live', 'p8-0716-live', 'p8-0717-live')
GROUP BY run_id
ORDER BY run_id;
