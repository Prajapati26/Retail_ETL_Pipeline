from datetime import datetime
from pathlib import Path
import uuid
import logging
import pandas as pd
from sqlalchemy import text

from .metadata_manager import MetadataManager
from .audit_logger import AuditLogger
from .extract import Extractor
from .transform import Transformer
from .load import Loader
from .incremental_loader import IncrementalLoader
from .report_generator import ReportGenerator


class RetailETLPipeline:
    def __init__(self, project_root):
        self.project_root = Path(project_root)
        self.log_dir = self.project_root / "logs"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(message)s",
            handlers=[
                logging.FileHandler(self.log_dir / "retail_etl.log", encoding="utf-8"),
                logging.StreamHandler(),
            ],
        )
        self.metadata = MetadataManager(project_root)
        self.metadata.initialize_database()
        self.audit = AuditLogger(self.metadata.engine)
        self.extractor = Extractor(project_root)
        self.transformer = Transformer(project_root)
        self.loader = Loader(self.metadata.engine)
        self.incremental = IncrementalLoader()
        self.reports = ReportGenerator(project_root)
        self.run_id = str(uuid.uuid4())
        self.audit_records = []
        self.quality_records = []

    def run(self):
        start = datetime.now()
        config = self.metadata.load_metadata()
        active_tables = [table for table in config["tables"] if table["is_active"]]

        for table_config in active_tables:
            self.process_table(table_config)

        self.generate_gold()
        self.reports.write_reports(self.audit_records, self.quality_records)
        elapsed = (datetime.now() - start).total_seconds()
        self.print_summary(active_tables, elapsed)

    def process_table(self, table_config):
        table_name = table_config["table_name"]
        table_start = datetime.now()
        record = self.audit.new_record(
            self.run_id, table_name, table_config["load_type"], table_start
        )
        try:
            watermark = None
            if table_config["load_type"] == "incremental" and table_config.get("watermark_column"):
                watermark = self.metadata.get_watermark(table_name)

            extracted, bronze = self.extractor.extract(table_config, watermark)
            record["RecordsExtracted"] = len(extracted)

            valid, rejected, stats = self.transformer.transform(extracted, table_config)

            valid, rejected, stats = self.validate_foreign_keys(valid, rejected, stats, table_name)
            if table_name == "orders":
                self.transformer.write_silver(valid, rejected, table_name)

            loaded = self.loader.load(valid, table_config)
            record["RecordsLoaded"] = loaded
            record["RecordsRejected"] = len(rejected)
            record["ExecutionStatus"] = "PARTIAL_SUCCESS" if len(rejected) else "SUCCESS"
            record["EndTime"] = datetime.now().isoformat()

            if table_config["load_type"] == "incremental":
                if table_config.get("watermark_column"):
                    new_watermark = self.incremental.highest_watermark(
                        valid, table_config["watermark_column"]
                    )
                    if new_watermark:
                        old_watermark = watermark
                        if old_watermark is None or new_watermark > old_watermark:
                            self.metadata.update_watermark(table_name, new_watermark)

            logging.info(
                "Table %s: extracted=%d loaded=%d rejected=%d",
                table_name, len(extracted), loaded, len(rejected),
            )
        except Exception as error:
            record["EndTime"] = datetime.now().isoformat()
            record["ExecutionStatus"] = "FAILED"
            record["ErrorMessage"] = f"{type(error).__name__}: {error}"
            logging.exception("Table %s failed", table_name)
        finally:
            self.audit.insert(record)
            self.audit_records.append(record)
            quality = {
                "pipeline_run_id": self.run_id,
                "table_name": table_name,
                "total_records": 0,
                "valid_records": 0,
                "invalid_records": 0,
                "duplicate_records": 0,
                "null_records": 0,
                "rejection_reasons": "",
            }
            if "stats" in locals():
                quality.update({
                    "total_records": stats["total_records"],
                    "valid_records": stats["valid_records"],
                    "invalid_records": stats["invalid_records"],
                    "duplicate_records": stats["duplicate_records"],
                    "null_records": stats["null_records"],
                    "rejection_reasons": str(stats["rejection_reasons"]),
                })
                del stats
            self.quality_records.append(quality)

    def validate_foreign_keys(self, frame, rejected, stats, table_name):
        if table_name != "orders" or frame.empty:
            return frame, rejected, stats
        invalid_mask = pd.Series(False, index=frame.index)
        for child_column, dimension_table, parent_column in (
            ("CustomerID", "customers", "CustomerID"),
            ("ProductID", "products", "ProductID"),
            ("StoreID", "stores", "StoreID"),
        ):
            if child_column not in frame.columns:
                continue
            try:
                parent = pd.read_sql(
                    f'SELECT "{parent_column}" FROM "{dimension_table}"',
                    self.metadata.engine,
                )
            except Exception:
                source_file = self.project_root / "data" / "source" / f"{dimension_table}.csv"
                if source_file.exists():
                    parent = pd.read_csv(source_file)
                else:
                    continue
            if len(parent):
                valid_ids = set(parent[parent_column].dropna())
                invalid_mask |= ~frame[child_column].isin(valid_ids)
        if invalid_mask.any():
            invalid_rows = frame.loc[invalid_mask].copy()
            invalid_rows["RejectionReasons"] = "missing_foreign_key"
            rejected = pd.concat([rejected, invalid_rows], ignore_index=True)
            frame = frame.loc[~invalid_mask].copy()
            stats["invalid_records"] = len(rejected)
            stats["valid_records"] = len(frame)
            stats["rejection_reasons"]["missing_foreign_key"] = int(invalid_mask.sum())
        return frame, rejected, stats

    def generate_gold(self):
        gold_dir = self.project_root / "data" / "gold"
        gold_dir.mkdir(parents=True, exist_ok=True)
        required = ("orders", "customers", "products", "stores")
        for name in required:
            try:
                pd.read_sql(f'SELECT * FROM "{name}"', self.metadata.engine)
            except Exception:
                logging.warning("Gold generation skipped: table %s is unavailable", name)
                return

        orders = pd.read_sql("SELECT * FROM orders", self.metadata.engine)
        customers = pd.read_sql("SELECT * FROM customers", self.metadata.engine)
        products = pd.read_sql("SELECT * FROM products", self.metadata.engine)
        stores = pd.read_sql("SELECT * FROM stores", self.metadata.engine)
        if orders.empty:
            return

        orders["OrderDate"] = pd.to_datetime(orders["OrderDate"], errors="coerce")
        orders["Sales"] = pd.to_numeric(orders["Quantity"], errors="coerce") * pd.to_numeric(orders["UnitPrice"], errors="coerce")
        orders["Date"] = orders["OrderDate"].dt.date

        daily = orders.groupby("Date", as_index=False).agg(
            total_sales=("Sales", "sum"),
            total_orders=("OrderID", "nunique"),
            quantity_sold=("Quantity", "sum"),
        )
        daily["average_order_value"] = daily["total_sales"] / daily["total_orders"].replace(0, pd.NA)
        daily.to_csv(gold_dir / "daily_sales" / "daily_sales_summary.csv", index=False) if False else None
        daily_dir = gold_dir / "daily_sales"
        daily_dir.mkdir(parents=True, exist_ok=True)
        daily.to_csv(daily_dir / "daily_sales_summary.csv", index=False)

        product = orders.groupby("ProductID", as_index=False).agg(
            total_sales=("Sales", "sum"),
            quantity_sold=("Quantity", "sum"),
            total_orders=("OrderID", "nunique"),
        ).merge(products, on="ProductID", how="left")
        product_dir = gold_dir / "product_performance"
        product_dir.mkdir(parents=True, exist_ok=True)
        product.to_csv(product_dir / "product_performance.csv", index=False)

        customer = orders.groupby("CustomerID", as_index=False).agg(
            total_sales=("Sales", "sum"),
            total_orders=("OrderID", "nunique"),
            quantity_sold=("Quantity", "sum"),
        ).merge(customers, on="CustomerID", how="left")
        customer["average_order_value"] = customer["total_sales"] / customer["total_orders"].replace(0, pd.NA)
        customer_dir = gold_dir / "customer_purchase_summary"
        customer_dir.mkdir(parents=True, exist_ok=True)
        customer.to_csv(customer_dir / "customer_purchase_summary.csv", index=False)

        store = orders.groupby("StoreID", as_index=False).agg(
            total_sales=("Sales", "sum"),
            total_orders=("OrderID", "nunique"),
            quantity_sold=("Quantity", "sum"),
        ).merge(stores, on="StoreID", how="left")
        store_dir = gold_dir / "store_performance"
        store_dir.mkdir(parents=True, exist_ok=True)
        store.to_csv(store_dir / "store_performance.csv", index=False)

    def print_summary(self, active_tables, elapsed):
        successful = sum(r["ExecutionStatus"] != "FAILED" for r in self.audit_records)
        failed = sum(r["ExecutionStatus"] == "FAILED" for r in self.audit_records)
        print("\n" + "=" * 50)
        print("Retail ETL Execution Summary")
        print("=" * 50)
        print(f"Pipeline Run ID: {self.run_id}")
        print(f"Total tables: {len(active_tables)}")
        print(f"Successful tables: {successful}")
        print(f"Failed tables: {failed}")
        print(f"Total extracted records: {sum(r['RecordsExtracted'] for r in self.audit_records)}")
        print(f"Total loaded records: {sum(r['RecordsLoaded'] for r in self.audit_records)}")
        print(f"Total rejected records: {sum(r['RecordsRejected'] for r in self.audit_records)}")
        print(f"Total execution time: {elapsed:.2f} seconds")
