"""
extract.py

EXTRACT stage of the ETL pipeline.

Responsible for ONE thing only: reading raw data from source files
(CSV in this project) and handing back a pandas DataFrame. No cleaning
or business logic happens here - that belongs in transform.py. Keeping
extraction "dumb" makes it easy to later swap a CSV source for a
database, API, or S3 bucket without touching the rest of the pipeline.
"""

import pandas as pd
from pathlib import Path

from src.config import get_logger, CUSTOMERS_FILE, ORDERS_FILE

logger = get_logger(__name__)


class ExtractionError(Exception):
    """Raised when a source file is missing, empty, or unreadable."""
    pass


def _validate_file(file_path: Path) -> None:
    """
    Basic input-file validation shared by every extractor.

    Checks that the file exists and is not empty before pandas even
    attempts to read it. Failing fast here with a clear error message
    is much easier to debug than a confusing pandas stack trace.
    """
    if not file_path.exists():
        raise ExtractionError(f"Source file not found: {file_path}")

    if file_path.stat().st_size == 0:
        raise ExtractionError(f"Source file is empty: {file_path}")


def extract_customers(file_path: Path = CUSTOMERS_FILE) -> pd.DataFrame:
    """
    Read the raw customers CSV file into a DataFrame.

    Returns the data completely unmodified (aside from pandas' own
    type inference) so that transform.py has full control over cleaning.
    """
    logger.info(f"Extracting customers from {file_path}")
    _validate_file(file_path)

    try:
        df = pd.read_csv(file_path)
    except Exception as exc:
        raise ExtractionError(f"Failed to read customers file: {exc}") from exc

    if df.empty:
        raise ExtractionError("Customers file was read but contains no rows.")

    logger.info(f"Extracted {len(df)} raw customer rows.")
    return df


def extract_orders(file_path: Path = ORDERS_FILE) -> pd.DataFrame:
    """
    Read the raw orders CSV file into a DataFrame.
    Same philosophy as extract_customers(): no cleaning, just reading.
    """
    logger.info(f"Extracting orders from {file_path}")
    _validate_file(file_path)

    try:
        df = pd.read_csv(file_path)
    except Exception as exc:
        raise ExtractionError(f"Failed to read orders file: {exc}") from exc

    if df.empty:
        raise ExtractionError("Orders file was read but contains no rows.")

    logger.info(f"Extracted {len(df)} raw order rows.")
    return df
