-- @screenshot uc2-revised: the history rows of candidate 000f7c910e147c86, MATCHED then REVISED
-- @scope p3-live-dev-a (Dev day 2019-07-06, 5 stations)
SELECT run_id, candidate_id, state, from_unixtime(state_event_ms DIV 1000) AS state_event_utc, catalog_event_id, catalog_version
FROM default.candidate_transitions_avro
WHERE run_id = 'p3-live-dev-a' AND rule_version = 'v1' AND candidate_id = '000f7c910e147c86'
ORDER BY state_event_ms, state;
