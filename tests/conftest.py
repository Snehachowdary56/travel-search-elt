import json
import os
from pathlib import Path

import pytest

from elt import config


@pytest.fixture(scope="session")
def env(tmp_path_factory):
    """A small dataset (2 days) in a temporary folder, generated once and shared by the tests."""
    d = tmp_path_factory.mktemp("elt")
    mp = pytest.MonkeyPatch()
    mp.setattr(config, "DATA", d)
    mp.setattr(config, "LANDING", d / "landing")
    mp.setattr(config, "APP_DB", d / "app.sqlite")
    mp.setattr(config, "WAREHOUSE", d / "warehouse.duckdb")
    mp.setattr(config, "STATE", d / "state")
    mp.setattr(config, "DAYS", 2)
    from elt.generate import generate_all
    key = generate_all(days=2, per_day=4000, n_users=2000)
    yield {"dir": d, "key": key}
    mp.undo()


@pytest.fixture(scope="session")
def run(env):
    """Run the whole pipeline once (full build, then the next hour arrives and an incremental build)."""
    from elt.pipeline import run_all
    return run_all()
