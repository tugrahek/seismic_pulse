-- @screenshot uc1-counts: triggers and station-health rows per run_id in Hive, Dev day and the 14 live runs
-- @scope p2-uc1-live-dev-a (Dev day) and the 14 live runs p7-exp1b-0704-live ... p8-0717-live
SELECT t.run_id, t.trigger_rows, h.health_rows
FROM (SELECT run_id, count(*) AS trigger_rows FROM default.triggers_avro
      WHERE dt BETWEEN '2019-07-04' AND '2019-07-17'
        AND run_id IN ('p2-uc1-live-dev-a', 'p7-exp1b-0704-live', 'p7-exp1b-0705-live', 'p7-exp1b-0706-live', 'p7-exp1c-0707-live',
                       'p8-0708-live', 'p8-0709-live', 'p8-0710-live', 'p8-0711-live', 'p8-0712-live', 'p8-0713-live',
                       'p8-0714-live', 'p8b-0715-live', 'p8-0716-live', 'p8-0717-live')
      GROUP BY run_id) t
JOIN (SELECT run_id, count(*) AS health_rows FROM default.station_health_avro
      WHERE dt BETWEEN '2019-07-04' AND '2019-07-17'
        AND run_id IN ('p2-uc1-live-dev-a', 'p7-exp1b-0704-live', 'p7-exp1b-0705-live', 'p7-exp1b-0706-live', 'p7-exp1c-0707-live',
                       'p8-0708-live', 'p8-0709-live', 'p8-0710-live', 'p8-0711-live', 'p8-0712-live', 'p8-0713-live',
                       'p8-0714-live', 'p8b-0715-live', 'p8-0716-live', 'p8-0717-live')
      GROUP BY run_id) h ON h.run_id = t.run_id
ORDER BY t.run_id;
