import os
from pathlib import Path

ROOT = Path(os.environ.get("LISCHESS_ROOT", Path(__file__).resolve().parents[2]))
DATA_DIR = ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
SQL_DIR = ROOT / "sql"
DB_PATH = DATA_DIR / "churn.duckdb"
