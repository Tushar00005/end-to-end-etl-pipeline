"""
transform.py

TRANSFORM stage of the ETL pipeline.

Takes the raw DataFrames produced by extract.py and turns them into
clean, validated, well-typed data that is safe to load into MySQL.

Design decision worth remembering for an interview:
    customers and orders are cleaned SEPARATELY first (each function
    only knows about its own table). They are only combined in
    merge_and_validate(), whose one job is to check referential
    integrity (does every order belong to a real customer?) and to
    add a calculated column. The two tables are still loaded
    separately into MySQL in normalized form - the merge here is used
    for VALIDATION, not to create a denormalized table.
"""

import numpy as np
import pandas as pd

from src.config import get_logger

logger = get_logger(__name__)


def clean_customers(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean the raw customers DataFrame.

    Steps:
        1. Strip whitespace and standardize casing on text columns
        2. Remove duplicate rows
        3. Handle missing values
        4. Convert signup_date into a single consistent date format
        5. Validate email format, drop rows that fail validation
        6. Reset the index for a clean, sequential DataFrame
    """
    logger.info(f"Cleaning customers: {len(df)} rows in.")
    df = df.copy()

    for col in ["first_name", "last_name", "city", "state"]:
        df[col] = df[col].astype(str).str.strip().str.title()
        df[col] = df[col].replace("Nan", np.nan)  # str(np.nan) -> "nan" -> "Nan"

    df["email"] = df["email"].astype(str).str.strip().str.lower()
    df["email"] = df["email"].replace("nan", np.nan)

    df["customer_segment"] = df["customer_segment"].astype(str).str.strip().str.title()
    df["customer_segment"] = df["customer_segment"].replace("Nan", np.nan)

    before = len(df)
    df = df.drop_duplicates()
    # Some "duplicates" only differ because of ID reuse from a bad export -
    # also drop duplicate customer_id, keeping the first occurrence.
    df = df.drop_duplicates(subset="customer_id", keep="first")
    logger.info(f"Removed {before - len(df)} duplicate customer rows.")

    df["customer_segment"] = df["customer_segment"].fillna("Regular")
    df["customer_segment"] = df["customer_segment"].fillna("Regular")

    # A missing city/phone is acceptable for analysis purposes; fill with
    # a clear placeholder instead of dropping the whole customer record.
    df["city"] = df["city"].fillna("Unknown")
    df["phone"] = df["phone"].astype(str).str.replace("-", "", regex=False)
    df["phone"] = df["phone"].replace("nan", np.nan)

    missing_email = df["email"].isna().sum()
    df = df.dropna(subset=["email"])
    logger.info(f"Dropped {missing_email} customers with missing email.")

    df["signup_date"] = pd.to_datetime(df["signup_date"], format="mixed", errors="coerce")
    invalid_dates = df["signup_date"].isna().sum()
    if invalid_dates:
        logger.info(f"Found {invalid_dates} unparseable signup dates; dropping those rows.")
    df = df.dropna(subset=["signup_date"])
    df["signup_date"] = df["signup_date"].dt.strftime("%Y-%m-%d")

    valid_email_mask = df["email"].str.contains(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", regex=True)
    invalid_emails = (~valid_email_mask).sum()
    if invalid_emails:
        logger.info(f"Dropping {invalid_emails} customers with malformed email addresses.")
    df = df[valid_email_mask]

    df["customer_id"] = df["customer_id"].astype(int)
    df = df.reset_index(drop=True)

    logger.info(f"Cleaning customers: {len(df)} rows out.")
    return df


def clean_orders(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean the raw orders DataFrame.

    Steps:
        1. String cleaning on text columns (product_name, category, status)
        2. Remove duplicate rows
        3. Fix unit_price stored as text (e.g. "Rs.499.00") -> float
        4. Handle missing values / invalid numeric data
        5. Filter out invalid records (quantity <= 0, missing price, etc.)
        6. Standardize order_date format
        7. Add a calculated column: total_amount = quantity * unit_price
    """
    logger.info(f"Cleaning orders: {len(df)} rows in.")
    df = df.copy()

    df["product_name"] = df["product_name"].astype(str).str.strip().str.title()
    df["category"] = df["category"].astype(str).str.strip().str.title()
    df["status"] = df["status"].astype(str).str.strip().str.title()
    df["status"] = df["status"].replace("Nan", np.nan)

    before = len(df)
    df = df.drop_duplicates()
    df = df.drop_duplicates(subset="order_id", keep="first")
    logger.info(f"Removed {before - len(df)} duplicate order rows.")

    df["unit_price"] = (
        df["unit_price"]
        .astype(str)
        .str.replace("Rs.", "", regex=False)
        .str.replace(",", "", regex=False)
        .str.strip()
    )
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")

    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")

    missing_price = df["unit_price"].isna().sum()
    missing_qty = df["quantity"].isna().sum()
    logger.info(f"Found {missing_price} missing/invalid unit_price and "
                f"{missing_qty} missing/invalid quantity values.")
    df = df.dropna(subset=["unit_price", "quantity"])

    invalid_qty_mask = df["quantity"] <= 0
    invalid_price_mask = df["unit_price"] <= 0
    invalid_count = (invalid_qty_mask | invalid_price_mask).sum()
    if invalid_count:
        logger.info(f"Filtering out {invalid_count} orders with non-positive "
                     f"quantity or price.")
    df = df[~(invalid_qty_mask | invalid_price_mask)]

    df["status"] = df["status"].fillna("Pending")

    df["order_date"] = pd.to_datetime(df["order_date"], format="mixed", errors="coerce")
    invalid_dates = df["order_date"].isna().sum()
    if invalid_dates:
        logger.info(f"Dropping {invalid_dates} orders with unparseable order_date.")
    df = df.dropna(subset=["order_date"])
    df["order_date"] = df["order_date"].dt.strftime("%Y-%m-%d")

    df["order_id"] = df["order_id"].astype(int)
    df["customer_id"] = df["customer_id"].astype(int)
    df["quantity"] = df["quantity"].astype(int)
    df["unit_price"] = df["unit_price"].round(2)
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    df = df.reset_index(drop=True)

    logger.info(f"Cleaning orders: {len(df)} rows out.")
    return df


def merge_and_validate(customers_df: pd.DataFrame, orders_df: pd.DataFrame) -> pd.DataFrame:
    """
    Join orders to customers to enforce referential integrity.

    Any order whose customer_id does not exist in the cleaned customers
    table is a broken/orphan record (e.g. a bad customer_id from a
    source-system glitch) and is filtered out before loading. This
    demonstrates the "join/merge datasets" requirement while still
    keeping the final MySQL tables normalized (no duplicated customer
    columns copied into every order row).

    Returns the cleaned, validated orders DataFrame (same columns as
    clean_orders() produced) containing only orders with a real customer.
    """
    logger.info("Validating orders against known customers (referential integrity check).")

    merged = orders_df.merge(
        customers_df[["customer_id"]],
        on="customer_id",
        how="inner",
        indicator=True,
    )

    orphan_count = len(orders_df) - len(merged)
    if orphan_count:
        logger.info(f"Dropping {orphan_count} orders that reference a "
                     f"non-existent customer_id.")

    valid_orders = merged.drop(columns="_merge").reset_index(drop=True)
    logger.info(f"{len(valid_orders)} orders passed referential-integrity validation.")
    return valid_orders


def build_customer_order_summary(customers_df: pd.DataFrame, orders_df: pd.DataFrame) -> pd.DataFrame:
    """
    Build a small aggregated reporting table: one row per customer with
    their total number of orders, total amount spent, average order
    value, and most recent order date.

    This is a common data-engineering pattern - pre-computing a summary
    table so dashboards/BI tools don't have to re-aggregate the full
    orders table on every query.
    """
    logger.info("Building customer_order_summary aggregation.")

    summary = (
        orders_df.groupby("customer_id")
        .agg(
            total_orders=("order_id", "count"),
            total_spent=("total_amount", "sum"),
            avg_order_value=("total_amount", "mean"),
            last_order_date=("order_date", "max"),
        )
        .reset_index()
    )

    summary["total_spent"] = summary["total_spent"].round(2)
    summary["avg_order_value"] = summary["avg_order_value"].round(2)

    # Ensure every customer appears, even those with zero valid orders,
    # so the summary table can be safely left-joined for reporting.
    summary = customers_df[["customer_id"]].merge(summary, on="customer_id", how="left")
    summary["total_orders"] = summary["total_orders"].fillna(0).astype(int)
    summary["total_spent"] = summary["total_spent"].fillna(0.0)
    summary["avg_order_value"] = summary["avg_order_value"].fillna(0.0)

    logger.info(f"Built summary for {len(summary)} customers.")
    return summary
