import os
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

DEFAULT_DB_PATH = Path(os.getenv("CENTRAL_DB_PATH", "data/central.db"))
SCHEMA_PATH = Path(__file__).parent / "schema.sql"


db_write_lock = threading.Lock()


def get_connection(db_path: Path | str = DEFAULT_DB_PATH) -> sqlite3.Connection:
    """Opens a SQLite connection configured for WAL mode and foreign key integrity."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(path, timeout=10.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("PRAGMA busy_timeout = 5000;")
    return conn

@contextmanager
def db_connection(db_path: Path | str = DEFAULT_DB_PATH) -> Iterator[sqlite3.Connection]:
    """Context manager that opens and cleanly closes a SQLite connection."""
    conn = get_connection(db_path)
    try:
        yield conn
    finally:
        conn.close()


def init_db(db_path: Path | str = DEFAULT_DB_PATH) -> None:
    """Applies schema.sql idempotently on server startup."""
    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with db_write_lock, db_connection(db_path) as conn:
        conn.executescript(schema_sql)
        conn.commit()