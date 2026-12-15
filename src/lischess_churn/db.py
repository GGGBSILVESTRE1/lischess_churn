import duckdb
from .config import RAW_DIR, SQL_DIR, DB_PATH


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(DB_PATH.as_posix())
    con.execute(
        f"CREATE OR REPLACE VIEW games AS "
        f"SELECT * FROM read_parquet('{(RAW_DIR / 'games_*.parquet').as_posix()}')"
    )
    return con


def run_sql(con, name: str) -> None:
    con.execute((SQL_DIR / name).read_text(encoding="utf-8"))
