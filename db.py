import os, sqlite3
from contextlib import contextmanager
try:
    import psycopg
    from psycopg.rows import dict_row
except ImportError:
    psycopg = None

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
SQLITE_PATH = os.getenv("BLAZE_DB_PATH") or os.getenv("LEDGER_DB_PATH", "blaze_ledgers.db")  # FIX: was LEDGER_DB_PATH only, while server.py/render.yaml use BLAZE_DB_PATH - the Moov/JIT routes could write to a different SQLite file than the main ledger

def is_postgres() -> bool:
    return bool(DATABASE_URL)

def _normalize_pg_url(url: str) -> str:
    return "postgresql://" + url[len("postgres://"):] if url.startswith("postgres://") else url

def q(sql: str) -> str:
    return sql.replace("?", "%s") if is_postgres() else sql

@contextmanager
def get_db_connection():
    if is_postgres():
        if psycopg is None:
            raise RuntimeError("DATABASE_URL is set, but psycopg[binary] is not installed.")
        conn = psycopg.connect(_normalize_pg_url(DATABASE_URL), row_factory=dict_row)
        try:
            yield conn
        finally:
            conn.close()
    else:
        conn = sqlite3.connect(SQLITE_PATH, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()
