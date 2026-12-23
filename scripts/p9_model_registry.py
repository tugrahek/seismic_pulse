"""The model registry of the ML platform: one line per model file of conf/models/, for the Hive table report.model_registry.

Generated after the runs from the versioned JSON model files (git); no run wrote it. The external table (sql/report/ddl-registry.sql)
reads the file from /spike/report/model_registry/ (scripts/report-hive.ps1 puts it there once, never over an existing file).

  python -B scripts/p9_model_registry.py            writes docs/results/p9-model-registry.tsv
  python -B scripts/p9_model_registry.py --check    exit 1 if the committed file differs from a fresh build

Columns (tab-separated, one header line; arrays with ',' between items, as the table declares them): model_name, model_version,
model_type, feature_version, features, coefficients, intercept, train_years, source_file, sha256 (of the JSON file's bytes), status.
Status: "default" = the model the runs use (eew_magnitude v1 and forecast_m3_7d v1; ROADMAP 5c and 7k "defaults stay v1");
"tested, not adopted" = eew_magnitude v2 (Experiment 3, ROADMAP 7k) and forecast_m3_7d v1-5a (the 5a parameter set, ROADMAP 5c);
"probe" = hand-set models for plumbing tests, not trained (their own note)."""
import glob
import hashlib
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MODELS = os.path.join(ROOT, "conf", "models")
OUT = os.path.join(ROOT, "docs", "results", "p9-model-registry.tsv")
COLUMNS = ("model_name", "model_version", "model_type", "feature_version", "features", "coefficients", "intercept", "train_years",
           "source_file", "sha256", "status")
STATUS = {("eew_magnitude", "v1"): "default", ("forecast_m3_7d", "v1"): "default",
          ("eew_magnitude", "v2"): "tested, not adopted", ("forecast_m3_7d", "v1-5a"): "tested, not adopted",
          ("eew_magnitude", "p6b-placeholder"): "probe", ("forecast_m3_7d", "p5b-probe"): "probe"}


def train_years(m: dict) -> str:
    t = m.get("training") or {}
    if "train_years" in t:
        return t["train_years"]
    rng = (t.get("data_ranges") or {}).get("train")
    if rng:                                                   # [first day, first day after] -> inclusive years
        return f"{rng[0][:4]}-{int(rng[1][:4]) - (1 if rng[1][5:] == '01-01' else 0)}"
    return "not trained"


def rows() -> list:
    out = []
    for path in sorted(glob.glob(os.path.join(MODELS, "*.json"))):
        with open(path, "rb") as f:
            raw = f.read()
        m = json.loads(raw)
        key = (m["model_name"], m["model_version"])
        if key not in STATUS:
            raise SystemExit(f"{path}: no status for {key}; add it to STATUS with its source")
        out.append({"model_name": m["model_name"], "model_version": m["model_version"], "model_type": m["type"],
                    "feature_version": m["feature_version"], "features": ",".join(m["features"]),
                    "coefficients": ",".join(repr(float(c)) for c in m["coefficients"]), "intercept": repr(float(m["intercept"])),
                    "train_years": train_years(m), "source_file": os.path.relpath(path, ROOT).replace(os.sep, "/"),
                    "sha256": hashlib.sha256(raw).hexdigest(), "status": STATUS[key]})
    return out


def text() -> str:
    lines = ["\t".join(COLUMNS)] + ["\t".join(r[c] for c in COLUMNS) for r in rows()]
    for l in lines:
        if any(ch in v for v in l.split("\t") for ch in "\r\n"):
            raise SystemExit("a value holds a line break")
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    t = text()
    if "--check" in argv:
        with open(OUT, encoding="utf-8", newline="") as f:
            same = f.read() == t
        print(json.dumps({"ok": same, "file": os.path.relpath(OUT, ROOT)}))
        return 0 if same else 1
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        f.write(t)
    print(t, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
