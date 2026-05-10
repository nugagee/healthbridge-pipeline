# src/db_connector.py
import psycopg2
import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.engine.url import URL
from loguru import logger
from config.settings import DB_CONFIG


def _require_db_params():
    """Fail fast with a clear message instead of URL parse errors like int('')."""
    required = ("host", "dbname", "user")
    empty = [
        k
        for k in required
        if not DB_CONFIG.get(k) or str(DB_CONFIG.get(k)).strip() == ""
    ]
    if empty:
        raise ValueError(
            f"Missing or blank DB env: {', '.join(empty)}. "
            "Set DB_HOST, DB_NAME, and DB_USER in .env"
        )


def get_connection():
    """Return a raw psycopg2 connection."""
    try:
        _require_db_params()
        conn = psycopg2.connect(**DB_CONFIG)
        logger.info("PostgreSQL connection established.")
        return conn
    except Exception as e:
        logger.error(f"Failed to connect to PostgreSQL: {e}")
        raise


def get_engine():
    """Return a SQLAlchemy engine (e.g. for ORM or other SQLAlchemy-based code)."""
    try:
        _require_db_params()
        # URL.create avoids int('') / parse errors when password has @ or : characters.
        url = URL.create(
            "postgresql+psycopg2",
            username=DB_CONFIG["user"],
            password=DB_CONFIG.get("password") or None,
            host=DB_CONFIG["host"],
            port=int(DB_CONFIG["port"]),
            database=DB_CONFIG["dbname"],
        )
        engine = create_engine(url)
        logger.info("SQLAlchemy engine created.")
        return engine
    except Exception as e:
        logger.error(f"Failed to create engine: {e}")
        raise


def get_table_as_dataframe(table_name: str) -> pd.DataFrame:
    """Extract a full table from PostgreSQL and return a DataFrame."""
    # Use psycopg2 for reads: some pandas + SQLAlchemy 2 combos call .cursor() on
    # Engine/Connection and fail; DBAPI2 connections are fully supported.
    conn = None
    try:
        logger.info(f"Extracting table: {table_name}")
        conn = get_connection()
        df = pd.read_sql(f"SELECT * FROM {table_name}", con=conn)
        logger.success(f"Extracted {len(df)} rows from {table_name}")
        return df
    except Exception as e:
        logger.error(f"Failed to extract {table_name}: {e}")
        raise
    finally:
        if conn is not None:
            conn.close()
