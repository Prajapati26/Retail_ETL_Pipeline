from pathlib import Path
from datetime import datetime
import pandas as pd


class Extractor:
    def __init__(self, project_root):
        self.project_root = Path(project_root)
        self.source_dir = self.project_root / "data" / "source"
        self.bronze_dir = self.project_root / "data" / "bronze"

    def extract(self, table_config, watermark=None):
        source_path = self.source_dir / table_config["source_file"]
        if not source_path.exists():
            raise FileNotFoundError(f"Source file not found: {source_path}")

        frame = pd.read_csv(source_path)
        extraction_time = datetime.now()

        if table_config["load_type"] == "incremental" and watermark is not None:
            column = table_config["watermark_column"]
            if column not in frame.columns:
                raise ValueError(f"Watermark column '{column}' missing from {source_path.name}")
            modified = pd.to_datetime(frame[column], errors="coerce")
            frame = frame.loc[modified > watermark].copy()

        ingestion_time = datetime.now()
        bronze = frame.copy()
        bronze["_ingestion_timestamp"] = ingestion_time.isoformat()
        bronze["_source_filename"] = source_path.name

        table_name = table_config["table_name"]
        now = datetime.now()
        partition = self.bronze_dir / table_name / f"year={now.year}" / f"month={now.month:02d}" / f"day={now.day:02d}"
        partition.mkdir(parents=True, exist_ok=True)
        bronze.to_csv(partition / f"{table_name}_{now.strftime('%H%M%S')}.csv", index=False)
        return frame, bronze
