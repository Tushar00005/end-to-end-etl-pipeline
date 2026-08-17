"""
pipeline.py

Entry point for the whole ETL pipeline. This module doesn't contain
any extraction, cleaning, or loading logic itself - it just calls the
functions from extract.py, transform.py, and load.py in the right
order, with logging and error handling around each stage.

Run with:
    python -m src.pipeline
    python -m src.pipeline --dry-run
"""

import sys
import argparse

from src.config import get_logger
from src.extract import extract_customers, extract_orders, ExtractionError
from src.transform import (
    clean_customers,
    clean_orders,
    merge_and_validate,
    build_customer_order_summary,
)
from src.load import (
    get_connection,
    create_schema,
    load_customers,
    load_orders,
    load_customer_order_summary,
    LoadError,
)

logger = get_logger(__name__)


def run_pipeline(dry_run: bool = False) -> None:
    logger.info("=" * 60)
    logger.info("ETL PIPELINE STARTED" + (" [DRY RUN - NO DATABASE OPERATIONS]" if dry_run else ""))
    logger.info("=" * 60)

    try:
        raw_customers = extract_customers()
        raw_orders = extract_orders()
    except ExtractionError as exc:
        logger.error(f"Extraction failed: {exc}")
        sys.exit(1)

    try:
        clean_customers_df = clean_customers(raw_customers)
        clean_orders_df = clean_orders(raw_orders)
        valid_orders_df = merge_and_validate(clean_customers_df, clean_orders_df)
        summary_df = build_customer_order_summary(clean_customers_df, valid_orders_df)
    except Exception as exc:
        logger.error(f"Transformation failed: {exc}")
        sys.exit(1)

    if dry_run:
        logger.info("DRY RUN MODE: Skipping database operations")
    else:
        try:
            connection = get_connection()
            create_schema(connection)

            # Order matters: customers first (parent table), then orders and
            # the summary table, both of which have a foreign key back to it.
            load_customers(connection, clean_customers_df)
            load_orders(connection, valid_orders_df)
            load_customer_order_summary(connection, summary_df)

            connection.close()
        except LoadError as exc:
            logger.error(f"Loading failed: {exc}")
            sys.exit(1)

    logger.info("=" * 60)
    logger.info("ETL PIPELINE COMPLETED SUCCESSFULLY")
    logger.info(f"Customers loaded: {len(clean_customers_df)}")
    logger.info(f"Orders loaded:    {len(valid_orders_df)}")
    logger.info(f"Summary rows:     {len(summary_df)}")
    logger.info("=" * 60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the ETL pipeline")
    parser.add_argument("--dry-run", action="store_true", help="Run without database operations")
    args = parser.parse_args()
    run_pipeline(dry_run=args.dry_run)
