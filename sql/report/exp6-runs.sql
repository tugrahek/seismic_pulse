-- @screenshot exp6-runs: experiment_runs rows of the 30 evidence run ids in Hive
-- @scope the 30 evidence run ids of Experiments 1 and 6
SELECT run_id, track, run_kind, code_commit, rule_version, model_versions, replay_speed, reorder_lateness_ms
FROM default.experiment_runs
WHERE run_id IN ('p7-exp1b-0704-live', 'p7-exp1b-0704-bounded', 'p7-exp1b-0705-live', 'p7-exp1b-0705-bounded',
                 'p7-exp1b-0706-live', 'p7-exp1b-0706-bounded', 'p7-exp1c-0707-live', 'p7-exp1c-0707-bounded',
                 'p8-0708-live', 'p8-0708-bounded', 'p8-0709-live', 'p8-0709-bounded', 'p8-0710-live', 'p8-0710-bounded',
                 'p8-0711-live', 'p8-0711-bounded', 'p8-0712-live', 'p8-0712-bounded', 'p8-0713-live', 'p8-0713-bounded',
                 'p8-0714-live', 'p8b-0714-bounded', 'p8b-0715-live', 'p8b-0715-bounded', 'p8-0716-live', 'p8-0716-bounded',
                 'p8-0717-live', 'p8-0717-bounded', 'p7-exp1c-uc3-live', 'p7-exp1c-uc3-bounded')
ORDER BY run_id;
