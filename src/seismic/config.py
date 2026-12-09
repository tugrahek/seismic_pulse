"""Rule/config file loading. One JSON file per rule_version (conf/rules.<rule_version>.json); thresholds of later
phases are added to the same file, so a rule change is a new file with a new rule_version."""
import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    raw: dict

    @property
    def rule_version(self) -> str:
        return self.raw["rule_version"]

    @property
    def track(self) -> str:
        return self.raw["track"]

    @property
    def assets_version(self) -> str:
        return self.raw["assets_version"]

    @property
    def output_root(self) -> str:
        return self.raw["output_root"].rstrip("/")

    @property
    def checkpoint_root(self) -> str:
        return self.raw["checkpoint_root"].rstrip("/")

    @property
    def kafka(self) -> dict:
        return self.raw["kafka"]

    @property
    def sink(self) -> dict:
        return self.raw["sink"]


def load(path: str) -> Config:
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    for key in ("rule_version", "track", "assets_version", "output_root", "checkpoint_root", "kafka", "sink"):
        if key not in raw:
            raise ValueError(f"{path}: missing key '{key}'")
    return Config(raw)
