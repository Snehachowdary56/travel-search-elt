"""Paths and settings shared by every step. Everything runs locally; no cloud account is needed."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(os.environ.get("ELT_DATA_DIR", ROOT / "data"))
LANDING = DATA / "landing"          # files as they arrive from the event logging platform
APP_DB = DATA / "app.sqlite"        # the app's operational database (source for users)
WAREHOUSE = DATA / "warehouse.duckdb"
STATE = DATA / "state"              # sync cursors and reverse ETL snapshots
START_DATE = "2026-11-21"           # first day of generated events
DAYS = int(os.environ.get("ELT_DAYS", "7"))
EVENTS_PER_DAY = int(os.environ.get("ELT_EVENTS_PER_DAY", "150000"))
SEED = 42
