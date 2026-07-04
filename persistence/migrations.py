from persistence.sqlite_db import SQLiteDB


class Migrations:
    def __init__(self, db: SQLiteDB):
        self.db = db

    def run(self):
        self._create_schema_version_table()
        self._run_migrations()

    # -------------------------
    # Schema versioning
    # -------------------------

    def _create_schema_version_table(self):
        self.db.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )

    def _get_current_version(self) -> int:
        row = self.db.fetchone(
            "SELECT MAX(version) as version FROM schema_migrations"
        )
        return row["version"] if row and row["version"] else 0

    def _mark_applied(self, version: int):
        self.db.execute(
            "INSERT INTO schema_migrations (version) VALUES (?)",
            (version,),
        )

    # -------------------------
    # Migrations runner
    # -------------------------

    def _run_migrations(self):
        current_version = self._get_current_version()

        migrations = [
            (1, self._migration_001_events_table),
        ]

        for version, migration_func in migrations:
            if version > current_version:
                migration_func()
                self._mark_applied(version)

    # -------------------------
    # Migration 001
    # -------------------------

    def _migration_001_events_table(self):
        self.db.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY,
                event_type TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                payload TEXT NOT NULL,
                correlation_id TEXT
            )
            """
        )

        self.db.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_type ON events(event_type)"
        )

        self.db.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp)"
        )