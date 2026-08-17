"""
load.py

LOAD stage of the ETL pipeline.

Responsible for:
    - Connecting to MySQL using credentials from config.py (never hardcoded)
    - Creating the database schema (by running sql/schema.sql)
    - Inserting cleaned DataFrames into their target tables

Loading is done with executemany() batches rather than row-by-row
inserts, since row-by-row inserts would be far too slow for anything
beyond a handful of records.
"""

import mysql.connector
from mysql.connector import Error as MySQLError
import pandas as pd

from src.config import get_logger, DB_CONFIG, SCHEMA_FILE

logger = get_logger(__name__)


class LoadError(Exception):
    """Raised when connecting to or writing into MySQL fails."""
    pass


def get_connection():
    """
    Open and return a new MySQL connection using DB_CONFIG.
    Centralizing this means every other function reuses the same
    connection logic and error handling.
    """
    try:
        connection = mysql.connector.connect(**DB_CONFIG)
        logger.info(f"Connected to MySQL database '{DB_CONFIG['database']}'.")
        return connection
    except MySQLError as exc:
        raise LoadError(f"Could not connect to MySQL: {exc}") from exc


def create_schema(connection) -> None:
    """
    Execute sql/schema.sql to (re)create the required tables.
    Reading the schema from a .sql file (instead of hardcoding CREATE
    TABLE strings in Python) keeps schema definition and application
    logic cleanly separated.
    """
    logger.info(f"Applying schema from {SCHEMA_FILE}")

    if not SCHEMA_FILE.exists():
        raise LoadError(f"Schema file not found: {SCHEMA_FILE}")

    schema_sql = SCHEMA_FILE.read_text()

    cursor = connection.cursor()
    try:
        # allow multiple statements separated by ';' in the .sql file
        for statement in schema_sql.split(";"):
            statement = statement.strip()
            if statement:
                cursor.execute(statement)
        connection.commit()
        logger.info("Schema applied successfully.")
    except MySQLError as exc:
        connection.rollback()
        raise LoadError(f"Failed to apply schema: {exc}") from exc
    finally:
        cursor.close()


def _bulk_insert(connection, table: str, df: pd.DataFrame, insert_sql: str) -> None:
    """
    Shared helper: TRUNCATE the target table, then insert every row of
    the given DataFrame using one batched executemany() call.

    Truncating first makes the pipeline idempotent - running it twice
    in a row won't create duplicate rows or violate primary key
    constraints.
    """
    cursor = connection.cursor()
    try:
        cursor.execute(f"SET FOREIGN_KEY_CHECKS = 0")
        cursor.execute(f"TRUNCATE TABLE {table}")
        cursor.execute(f"SET FOREIGN_KEY_CHECKS = 1")

        records = [tuple(row) for row in df.itertuples(index=False, name=None)]
        cursor.executemany(insert_sql, records)
        connection.commit()

        logger.info(f"Loaded {cursor.rowcount} rows into '{table}'.")
    except MySQLError as exc:
        connection.rollback()
        raise LoadError(f"Failed to load data into '{table}': {exc}") from exc
    finally:
        cursor.close()


def load_customers(connection, customers_df: pd.DataFrame) -> None:
    columns = ["customer_id", "first_name", "last_name", "email", "phone",
               "city", "state", "signup_date", "customer_segment"]
    insert_sql = f"""
        INSERT INTO customers ({', '.join(columns)})
        VALUES ({', '.join(['%s'] * len(columns))})
    """
    _bulk_insert(connection, "customers", customers_df[columns], insert_sql)


def load_orders(connection, orders_df: pd.DataFrame) -> None:
    columns = ["order_id", "customer_id", "product_name", "category",
               "quantity", "unit_price", "total_amount", "order_date", "status"]
    insert_sql = f"""
        INSERT INTO orders ({', '.join(columns)})
        VALUES ({', '.join(['%s'] * len(columns))})
    """
    _bulk_insert(connection, "orders", orders_df[columns], insert_sql)


def load_customer_order_summary(connection, summary_df: pd.DataFrame) -> None:
    columns = ["customer_id", "total_orders", "total_spent",
               "avg_order_value", "last_order_date"]
    insert_sql = f"""
        INSERT INTO customer_order_summary ({', '.join(columns)})
        VALUES ({', '.join(['%s'] * len(columns))})
    """
    _bulk_insert(connection, "customer_order_summary", summary_df[columns], insert_sql)
