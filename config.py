"""
Central configuration for the boiler engineering pipeline.

All connection settings are read from environment variables (loaded from a
local .env file via python-dotenv). No credentials or infrastructure
addresses are stored in source control. Copy .env.example to .env and fill
in your own values.
"""

import os

from dotenv import load_dotenv

load_dotenv()

# --- SQL Server (destination: cleaned fact tables for Power BI) ---------
SQL_SERVER = os.getenv("SQL_SERVER", "your-sql-server")
SQL_DATABASE = os.getenv("SQL_DATABASE", "your-database")
SQL_DRIVER = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server")

# --- MongoDB (source: raw sensor telemetry) -----------------------------
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "SitesHistFull")
