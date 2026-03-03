import yaml
from pathlib import Path

class Config:
    def __init__(self, **entries):
        self.__dict__.update(entries)

    def require(self, *keys):
        missing = [k for k in keys if not hasattr(self, k)]
        if missing:
            raise ValueError(f"Missing required config keys: {missing}")

def deep_merge(defaults: dict, override: dict) -> dict:
    """Merge dictionaries recursively"""
    result = defaults.copy()
    for k, v in override.items():
        if k in result and isinstance(result[k], dict) and isinstance(v, dict):
            result[k] = deep_merge(result[k], v)
        else:
            result[k] = v
    return result

# def load_config(yml_path: str, defaults: dict = None) -> Config:
#     defaults = defaults or {}
#     path = Path(yml_path)

#     if not path.exists():
#         raise FileNotFoundError(f"Config file not found: {yml_path}")

#     with path.open() as f:
#         data = yaml.safe_load(f) or {}

#     merged = deep_merge(defaults, data)

#     # Ensure these exist even if YAML doesn't define them
#     merged.setdefault("default_args", {})
#     merged.setdefault("tags", [])

#     return Config(**merged)

def load_config(yml_path: str, defaults: dict = None) -> Config:
    defaults = defaults or {}
    path = Path(yml_path)

    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {yml_path}")

    with path.open() as f:
        data = yaml.safe_load(f) or {}

    merged = deep_merge(defaults, data)

    # Force correct types
    merged["default_args"] = merged.get("default_args") or {}
    merged["tags"] = merged.get("tags") or []

    if not isinstance(merged["default_args"], dict):
        merged["default_args"] = {}

    if not isinstance(merged["tags"], list):
        merged["tags"] = []

    merged["tags"] = [str(t) for t in merged["tags"]]

    return Config(**merged)