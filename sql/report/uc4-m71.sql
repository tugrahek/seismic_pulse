-- @screenshot uc4-m71: the predictions of the M7.1 window by alert flag, with the largest estimate and the median latencies from the wall-clock fields
-- @scope p6-lat-m71-a (2019-07-06 02:45-03:45, real speed, 5 stations)
-- One row per alert flag: predictions, the largest estimate, and the medians of the scoring and end-to-end latency (ms).
SELECT run_id, alerted, count(*) AS n, round(max(prediction), 2) AS max_estimate,
       percentile(emitted_wall_ms - ready_wall_ms, 0.5) AS median_ms_ready_to_emit,
       percentile(emitted_wall_ms - third_chunk_arrival_wall_ms, 0.5) AS median_ms_third_chunk_to_emit
FROM default.predictions_avro
WHERE run_id = 'p6-lat-m71-a' AND model_name = 'eew_magnitude' AND model_version = 'v1' AND dt = '2019-07-06'
GROUP BY run_id, alerted
ORDER BY alerted DESC;
