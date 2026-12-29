from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt


class ReportGenerator:
    def __init__(self, project_root):
        self.project_root = Path(project_root)
        self.reports_dir = self.project_root / "reports"
        self.reports_dir.mkdir(parents=True, exist_ok=True)

    def write_reports(self, audit_records, quality_records):
        pd.DataFrame(audit_records).to_csv(self.reports_dir / "pipeline_execution.csv", index=False)
        pd.DataFrame(quality_records).to_csv(self.reports_dir / "data_quality.csv", index=False)
        if quality_records:
            frame = pd.DataFrame(quality_records)
            totals = frame.set_index("table_name")[["valid_records", "invalid_records"]].tail(20)
            totals.plot(kind="bar", stacked=True, figsize=(10, 6))
            plt.title("Data Quality by Table")
            plt.tight_layout()
            plt.savefig(self.reports_dir / "data_quality.png")
            plt.close()
