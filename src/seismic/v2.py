"""Phase 7k, Experiment 3 (reprocessing with v2): the one new defaulted prediction field of a v2 model and the calibration that makes the v2 model.

A model JSON may carry the extra key  "prediction_field": {"name": "calibration", "default": "uncalibrated", "value": "stretch"}.  Only then does the UC4 job add that
column to predictions_avro and that field (a string with a default, null allowed) to the Avro schema it writes; a model without the key (v1, the placeholder) writes the
course schema and the course columns exactly as before. The course schema file is never changed: the v2 schema is that text plus the field, built here.

stretch_model() is the one change of eew_magnitude v2: M2 = m + s * (M1 - m), folded into the linear JSON format (coefficients s*c, intercept m*(1-s) + s*c0)."""
import json

FIELD_KEYS = ("name", "default", "value")


def prediction_field(model: dict):
    """The extra field of a model, validated, or None when the model declares none."""
    spec = (model or {}).get("prediction_field")
    if spec is None:
        return None
    if not isinstance(spec, dict) or any(not isinstance(spec.get(k), str) or not spec[k] for k in FIELD_KEYS):
        raise ValueError(f"prediction_field needs the non-empty strings {FIELD_KEYS}")
    return {k: spec[k] for k in FIELD_KEYS}


def extend_schema(schema_text: str, spec: dict) -> str:
    """The Avro schema text with one field appended: [string, null], default the declared default. spec None returns the text unchanged."""
    if spec is None:
        return schema_text
    schema = json.loads(schema_text)
    if any(f["name"] == spec["name"] for f in schema["fields"]):
        raise ValueError(f"the schema has a field {spec['name']!r} already")
    schema["fields"].append({"name": spec["name"], "type": ["string", "null"], "default": spec["default"]})
    return json.dumps(schema, indent=1)


def stretch_model(v1: dict, mean_magnitude: float, s: float, version: str, field: dict, training: dict = None) -> dict:
    """v1 with its estimate stretched by s around the training mean magnitude, as one linear model of the same three features."""
    m = {k: v for k, v in v1.items() if k not in ("training",)}
    m["model_version"] = version
    m["coefficients"] = [s * c for c in v1["coefficients"]]
    m["intercept"] = mean_magnitude * (1.0 - s) + s * float(v1.get("intercept", 0.0))
    m["prediction_field"] = dict(field)
    if training is not None:
        m["training"] = training
    return m
