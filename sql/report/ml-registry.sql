-- @screenshot ml-registry: the model registry of the ML platform in Hive, one row per model file with version, training years, status and SHA-256
-- @scope no run_id: generated from the versioned model files conf/models/*.json after the runs (scripts/p9_model_registry.py)
SELECT concat(model_name, ':', model_version) AS model, model_type, feature_version, size(features) AS n_features, train_years, status,
       substr(sha256, 1, 12) AS sha256_12
FROM report.model_registry
ORDER BY model;
