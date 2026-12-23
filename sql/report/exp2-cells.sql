-- @screenshot exp2-cells: triggers, candidates and too-late chunks per cell in Hive
-- @scope p7i-a-j0l1r1, p7i-a-j0l5r1, p7i-b-j5l1r1, p7i-b-j5l5r1 (repeat 1 of the four cells)
-- The four cells of the first repeat: jitter 0 / 5 s (tags a / b) and L = 1 / 5 s (run id suffix l1 / l5).
SELECT t.run_id, t.triggers_on, coalesce(c.candidates, 0) AS candidates, coalesce(h.chunks_too_late, 0) AS chunks_too_late
FROM (SELECT run_id, sum(CASE WHEN kind = 'TRIGGER_ON' THEN 1 ELSE 0 END) AS triggers_on FROM report.triggers
      WHERE src IN ('p7i-a', 'p7i-b') AND run_id IN ('p7i-a-j0l1r1', 'p7i-a-j0l5r1', 'p7i-b-j5l1r1', 'p7i-b-j5l5r1') GROUP BY run_id) t
LEFT JOIN (SELECT run_id, count(DISTINCT candidate_id) AS candidates FROM report.candidates
           WHERE src IN ('p7i-a', 'p7i-b') GROUP BY run_id) c ON c.run_id = t.run_id
LEFT JOIN (SELECT run_id, sum(chunks_too_late) AS chunks_too_late FROM report.station_health
           WHERE src IN ('p7i-a', 'p7i-b') GROUP BY run_id) h ON h.run_id = t.run_id
ORDER BY t.run_id;
