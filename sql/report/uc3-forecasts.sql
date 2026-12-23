-- @screenshot uc3-forecasts: forecasts and base rate of the Ridgecrest cell around the M6.4 and M7.1 in Hive
-- @scope p5-backtest-d1, cell 35.5_-118.0, slots 2019-07-04 00:00 to 2019-07-06 06:00
-- The slots 2019-07-04 00:00 to 2019-07-06 06:00 of cell 35.5_-118.0 (model forecast_m3_7d v1 and the base rate beside it).
SELECT run_id, entity_id AS cell, from_unixtime(event_ms DIV 1000) AS slot_utc, round(prediction, 3) AS forecast, round(baseline, 3) AS base_rate
FROM default.predictions_avro
WHERE run_id = 'p5-backtest-d1' AND model_name = 'forecast_m3_7d' AND model_version = 'v1'
  AND dt BETWEEN '2019-07-04' AND '2019-07-06' AND entity_id = '35.5_-118.0'
  AND event_ms BETWEEN 1562198400000 AND 1562392800000
ORDER BY event_ms;
