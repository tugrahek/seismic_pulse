-- @screenshot uc3-n30d: n_30d of the three cells at 2019-07-04 00:00 from an independent Hive query
-- @scope p5b-live-b (first live slot 2019-07-04 00:00), recomputed from the course CSV
-- Independent of the pipeline: the course CSV, latest version per event known at the slot, M >= 1.5, counted by origin time (the query of
-- Phase 5b, log out/logs/p5b_b_hive_n30d_first_live_slot.tsv). The three cells are listed first, so cell 33.5_-118.5, which has no event, shows 0.
SELECT 'p5b-live-b' AS run_id, c.cell, coalesce(n.n_30d, 0) AS n_30d, coalesce(n.n_7d, 0) AS n_7d, coalesce(n.n_1d, 0) AS n_1d,
       coalesce(n.n_m3_30d, 0) AS n_m3_30d
FROM (SELECT '35.5_-118.0' AS cell UNION ALL SELECT '33.5_-118.5' AS cell UNION ALL SELECT '34.0_-117.5' AS cell) c
LEFT JOIN (SELECT cell, count(*) AS n_30d,
                  sum(CASE WHEN origin_time > '2019-06-27T00:00:00.000Z' THEN 1 ELSE 0 END) AS n_7d,
                  sum(CASE WHEN origin_time > '2019-07-03T00:00:00.000Z' THEN 1 ELSE 0 END) AS n_1d,
                  sum(CASE WHEN magnitude >= 3.0 THEN 1 ELSE 0 END) AS n_m3_30d
           FROM (SELECT concat(cast(cast(32.0 + floor((lat - 32.0) / 0.5) * 0.5 AS DECIMAL(4,1)) AS STRING), '_',
                               cast(cast(-121.0 + floor((lon + 121.0) / 0.5) * 0.5 AS DECIMAL(5,1)) AS STRING)) AS cell,
                        origin_time, magnitude, row_number() OVER (PARTITION BY event_id ORDER BY version DESC) AS rn
                 FROM report.catalog_csv
                 WHERE is_slot_tick = 'false' AND available_at <= '2019-07-04T00:00:00.000Z'
                   AND origin_time > '2019-06-04T00:00:00.000Z' AND origin_time <= '2019-07-04T00:00:00.000Z') x
           WHERE rn = 1 AND magnitude >= 1.5
           GROUP BY cell) n ON n.cell = c.cell
ORDER BY c.cell;
