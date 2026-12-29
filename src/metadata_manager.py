import json
from pathlib import Path
from datetime import datetime
from sqlalchemy import create_engine, text


class MetadataManager:
    def __init__(self, project_root):
        self.project_root = Path(project_root)
        self.database_path = self.project_root / "database" / "etl_database.db"
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.engine = create_engine(f"sqlite:///{self.database_path}")

    def load_metadata(self):
        path = self.project_root / "config" / "metadata.json"
        if not path.exists():
            raise FileNotFoundError(f"Metadata file not found: {path}")
        with path.open("r", encoding="utf-8") as handle:
            metadata = json.load(handle)
        if "tables" not in metadata or not isinstance(metadata["tables"], list):
            raise ValueError("Invalid metadata: 'tables' must be a list")
        for table in metadata["tables"]:
            required = ("table_name", "source_file", "load_type", "primary_key", "is_active")
            missing = [key for key in required if key not in table]
            if missing:
                raise ValueError(f"Invalid metadata for table: missing {missing}")
        return metadata

    def initialize_database(self):
        with self.engine.begin() as connection:
            connection.execute(text("""
                CREATE TABLE IF NOT EXISTS pipeline_watermarks (
                    TableName TEXT PRIMARY KEY,
                    WatermarkValue TEXT,
                    UpdatedAt TEXT
                )
            """))
            connection.execute(text("""
                CREATE TABLE IF NOT EXISTS audit_log (
                    PipelineRunID TEXT,
                    TableName TEXT,
                    LoadType TEXT,
                    StartTime TEXT,
                    EndTime TEXT,
                    RecordsExtracted INTEGER,
                    RecordsLoaded INTEGER,
                    RecordsRejected INTEGER,
                    ExecutionStatus TEXT,
                    ErrorMessage TEXT
                )
            """))

    def get_watermark(self, table_name):
        with self.engine.connect() as connection:
            row = connection.execute(
                text("SELECT WatermarkValue FROM pipeline_watermarks WHERE TableName = :name"),
                {"name": table_name},
            ).fetchone()
        return datetime.fromisoformat(row[0]) if row and row[0] else None

    def update_watermark(self, table_name, watermark):
        if watermark is None:
            return
        with self.engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO pipeline_watermarks (TableName, WatermarkValue, UpdatedAt)
                VALUES (:name, :value, :updated)
                ON CONFLICT(TableName) DO UPDATE SET
                    WatermarkValue = excluded.WatermarkValue,
                    UpdatedAt = excluded.UpdatedAt
            """), {
                "name": table_name,
                "value": watermark.isoformat() if hasattr(watermark, "isoformat") else str(watermark),
                "updated": datetime.now().isoformat(),
            })
