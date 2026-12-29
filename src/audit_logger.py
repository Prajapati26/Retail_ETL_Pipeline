from datetime import datetime


class AuditLogger:
    def __init__(self, engine):
        self.engine = engine

    def insert(self, record):
        from sqlalchemy import text
        with self.engine.begin() as connection:
            connection.execute(text("""
                INSERT INTO audit_log (
                    PipelineRunID, TableName, LoadType, StartTime, EndTime,
                    RecordsExtracted, RecordsLoaded, RecordsRejected,
                    ExecutionStatus, ErrorMessage
                ) VALUES (
                    :PipelineRunID, :TableName, :LoadType, :StartTime, :EndTime,
                    :RecordsExtracted, :RecordsLoaded, :RecordsRejected,
                    :ExecutionStatus, :ErrorMessage
                )
            """), record)

    def new_record(self, run_id, table_name, load_type, start_time):
        return {
            "PipelineRunID": run_id,
            "TableName": table_name,
            "LoadType": load_type,
            "StartTime": start_time.isoformat(),
            "EndTime": datetime.now().isoformat(),
            "RecordsExtracted": 0,
            "RecordsLoaded": 0,
            "RecordsRejected": 0,
            "ExecutionStatus": "FAILED",
            "ErrorMessage": "",
        }
