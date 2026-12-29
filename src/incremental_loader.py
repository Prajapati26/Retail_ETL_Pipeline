import pandas as pd


class IncrementalLoader:
    def highest_watermark(self, frame, column):
        if frame is None or frame.empty or column not in frame.columns:
            return None
        values = pd.to_datetime(frame[column], errors="coerce").dropna()
        return values.max().to_pydatetime() if len(values) else None
