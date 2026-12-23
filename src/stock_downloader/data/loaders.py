import toml
from pathlib import Path


def load_config(file_path: str | None = None) -> dict:
    if not file_path:
        path = Path(__file__).parents[1] / "config" / "config.toml"
    else:
        path = file_path
    return toml.load(open(path, "r"))


def load_mappings(name: str) -> dict:
    path = Path(__file__).parents[1] / "mappings" / f"{name}.toml"
    return toml.load(open(path, "r"))
