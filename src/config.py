"""
config.py

Central place for:
- Loading database credentials from a .env file (never hardcoded)
- Defining shared file paths used across the pipeline
- Setting up a consistent logging configuration

Every other module (extract, transform, load, pipeline) imports from
here instead of repeating this setup, so there is a single source of
truth for configuration.
"""

import os
import logging
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = BASE_DIR / "data"
LOG_DIR = BASE_DIR / "logs"
SQL_DIR = BASE_DIR / "sql"

CUSTOMERS_FILE = DATA_DIR / "customers.csv"
ORDERS_FILE = DATA_DIR / "orders.csv"
SCHEMA_FILE = SQL_DIR / "schema.sql"

# Make sure the logs directory exists even on a fresh clone
LOG_DIR.mkdir(exist_ok=True)

load_dotenv(BASE_DIR / ".env")

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "3306")),
    "user": os.getenv("DB_USER", "root"),
    "password": os.getenv("DB_PASSWORD", ""),
    "database": os.getenv("DB_NAME", "ecommerce_etl"),
}


def get_logger(name: str) -> logging.Logger:
    """
    Return a logger that writes to both the console and a shared
    logs/pipeline.log file. Using one helper keeps log formatting
    consistent across every module in the project.
    """
    logger = logging.getLogger(name)

    # Avoid attaching duplicate handlers if get_logger() is called
    # more than once for the same module (e.g. during testing/reruns).
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Console handler - lets you watch progress while the pipeline runs
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    # File handler - keeps a permanent record of every run
    file_handler = logging.FileHandler(LOG_DIR / "pipeline.log")
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger
