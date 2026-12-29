import time
from sqlalchemy import text, inspect


class Loader:
    def __init__(self, engine):
        self.engine = engine

    def _retry(self, operation, attempts=3, delay=0.2):
        last_error = None
        for attempt in range(attempts):
            try:
                return operation()
            except Exception as error:
                last_error = error
                if attempt < attempts - 1:
                    time.sleep(delay)
        raise last_error

    def load(self, frame, table_config):
        if frame is None or frame.empty:
            return 0
        table_name = table_config["table_name"]
        primary_key = table_config["primary_key"]

        def operation():
            if table_config["load_type"] == "full":
                frame.to_sql(table_name, self.engine, if_exists="replace", index=False)
            else:
                with self.engine.begin() as connection:
                    table_exists = inspect(self.engine).has_table(table_name)
                    if table_exists and primary_key in frame.columns:
                        keys = frame[primary_key].dropna().tolist()
                        if keys:
                            placeholders = ",".join([f":key{i}" for i in range(len(keys))])
                            parameters = {f"key{i}": key for i, key in enumerate(keys)}
                            connection.execute(
                                text(f'DELETE FROM "{table_name}" WHERE "{primary_key}" IN ({placeholders})'),
                                parameters,
                            )
                frame.to_sql(table_name, self.engine, if_exists="append", index=False)

        self._retry(operation)
        return len(frame)
