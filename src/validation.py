import re
import pandas as pd


EMAIL_PATTERN = re.compile(r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")


def duplicate_mask(frame, columns):
    existing = set()
    for column in columns:
        if column in frame.columns:
            existing.add(column)
    if not existing:
        return pd.Series(False, index=frame.index)
    return frame[list(existing)].duplicated(keep="first")


def validate_and_transform(frame, table_config):
    work = frame.copy()
    reasons = pd.DataFrame(index=work.index)
    reasons["reasons"] = ""

    for column in table_config.get("date_columns", []):
        if column in work.columns:
            parsed = pd.to_datetime(work[column], errors="coerce")
            work[column] = parsed

    primary_key = table_config["primary_key"]
    if primary_key in work.columns:
        missing_pk = work[primary_key].isna()
        work.loc[missing_pk, primary_key] = work.loc[missing_pk, primary_key]
        reasons.loc[missing_pk, "reasons"] += "missing_primary_key;"

    duplicates = duplicate_mask(work, table_config.get("unique_columns", [primary_key]))
    reasons.loc[duplicates, "reasons"] += "duplicate_primary_key;"

    for column in work.columns:
        if work[column].isna().any():
            reasons.loc[work[column].isna(), "reasons"] += f"null:{column};"

    if "Email" in work.columns:
        invalid_email = work["Email"].notna() & ~work["Email"].astype(str).str.match(EMAIL_PATTERN)
        reasons.loc[invalid_email, "reasons"] += "invalid_email;"

    if "Quantity" in work.columns:
        quantity = pd.to_numeric(work["Quantity"], errors="coerce")
        work["Quantity"] = quantity
        reasons.loc[(quantity.isna()) | (quantity <= 0), "reasons"] += "invalid_quantity;"

    for column in ("UnitPrice", "Price"):
        if column in work.columns:
            prices = pd.to_numeric(work[column], errors="coerce")
            work[column] = prices
            reasons.loc[(prices.isna()) | (prices < 0), "reasons"] += f"invalid_{column.lower()};"

    for column in table_config.get("date_columns", []):
        if column in work.columns:
            invalid = work[column].isna()
            reasons.loc[invalid, "reasons"] += f"invalid_date:{column};"

    reasons["reasons"] = reasons["reasons"].str.strip(";")
    rejected = work.loc[reasons["reasons"] != ""].copy()
    rejected["RejectionReasons"] = reasons.loc[reasons["reasons"] != "", "reasons"]
    valid = work.loc[reasons["reasons"] == ""].copy()

    stats = {
        "total_records": len(work),
        "valid_records": len(valid),
        "invalid_records": len(rejected),
        "duplicate_records": int(duplicates.sum()),
        "null_records": int(work.isna().any(axis=1).sum()),
        "rejection_reasons": rejected["RejectionReasons"].value_counts().to_dict() if len(rejected) else {},
    }
    return valid, rejected, stats
