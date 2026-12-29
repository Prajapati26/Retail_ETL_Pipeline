from pathlib import Path
from datetime import datetime
from .validation import validate_and_transform


class Transformer:
    def __init__(self, project_root):
        self.project_root = Path(project_root)
        self.silver_dir = self.project_root / "data" / "silver"

    def transform(self, frame, table_config):
        valid, rejected, stats = validate_and_transform(frame, table_config)
        table_name = table_config["table_name"]
        self.write_silver(valid, rejected, table_name)
        return valid, rejected, stats

    def write_silver(self, valid, rejected, table_name):
        now = datetime.now()
        partition = self.silver_dir / table_name / f"year={now.year}" / f"month={now.month:02d}"
        partition.mkdir(parents=True, exist_ok=True)
        valid.to_csv(partition / f"{table_name}_valid.csv", index=False)
        if len(rejected):
            rejected_dir = self.silver_dir / "rejected" / table_name
            rejected_dir.mkdir(parents=True, exist_ok=True)
            rejected.to_csv(rejected_dir / f"{table_name}_rejected.csv", index=False)
