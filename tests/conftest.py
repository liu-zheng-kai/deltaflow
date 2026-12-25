import shutil
from pathlib import Path

import pytest
import yaml

from deltaflow.config import load_config

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "insurance"


@pytest.fixture
def example_dir(tmp_path: Path) -> Path:
    d = tmp_path / "proj"
    shutil.copytree(EXAMPLE, d)
    return d


def rewrite_config(project_dir: Path, mutate) -> None:
    path = project_dir / "deltaflow.yaml"
    raw = yaml.safe_load(path.read_text())
    mutate(raw)
    path.write_text(yaml.safe_dump(raw, sort_keys=False))


@pytest.fixture
def cfg():
    """Example config plus extra columns used by negative SQL tests."""
    c = load_config(EXAMPLE)
    c.tables["coverage"].schema["rate"] = "DOUBLE"
    c.tables["policy"].schema["legacy_customer_ref"] = "INTEGER"
    c.tables["policy"].schema["score"] = "DOUBLE"
    return c
