import shutil
from pathlib import Path

import yaml

from migration_ci.scaffold import sync


def test_sync_keeps_validation_unit(tmp_path):
    root = Path(__file__).resolve().parents[1]
    for filename in ('estate.yml', 'databricks.yml'):
        shutil.copyfile(root / filename, tmp_path / filename)
    bundle = tmp_path / 'databricks.yml'
    before = yaml.safe_load(bundle.read_text())

    sync(tmp_path)

    after = yaml.safe_load(bundle.read_text())
    assert after['variables']['validation_unit'] == before['variables']['validation_unit']
