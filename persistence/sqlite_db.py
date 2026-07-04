import sqlite3
from pathlib import Path
from contextlib import contextmanager


class SQLiteDB:
    def __init__(self, db_path: str):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
        )
        self.conn.row_factory = sqlite3.Row

    def execute(self, query: str, params: tuple = ()):
        cursor = self.conn.cursor()
        cursor.execute(query, params)
        self.conn.commit()
        return cursor

    def executemany(self, query: str, params_list: list[tuple]):
        cursor = self.conn.cursor()
        cursor.executemany(query, params_list)
        self.conn.commit()
        return cursor

    def fetchall(self, query: str, params: tuple = ()):
        cursor = self.conn.cursor()
        cursor.execute(query, params)
        return cursor.fetchall()

    def fetchone(self, query: str, params: tuple = ()):
        cursor = self.conn.cursor()
        cursor.execute(query, params)
        return cursor.fetchone()

    @contextmanager
    def transaction(self):
        """
        Safe transaction block:
        with db.transaction():
            ...
        """
        cursor = self.conn.cursor()
        try:
            yield cursor
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    def close(self):
        self.conn.close()