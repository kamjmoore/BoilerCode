"""
Database connectivity for the boiler engineering pipeline.

Provides connections to the MongoDB source (raw boiler sensor telemetry)
and the SQL Server destination (engineering fact tables consumed by
Power BI), plus the extract step that pulls a site's raw data for a given
time window.

Connection settings come from config.py, which reads them from the
environment. Nothing site- or infrastructure-specific is hard-coded here.
"""

import warnings
from datetime import datetime

import pandas as pd
import pytz
from pymongo import MongoClient
from sqlalchemy import create_engine
from timezonefinder import TimezoneFinder

import config

warnings.filterwarnings("ignore")


class DatabaseConnectors:
    """Manages SQL Server and MongoDB connections and the raw-data extract."""

    def __init__(self, ds_servername=None, ds_db=None, debug=False):
        """
        ds_servername: SQL Server host (defaults to config.SQL_SERVER)
        ds_db:         SQL database name (defaults to config.SQL_DATABASE)
        """
        self.ds_servername = ds_servername or config.SQL_SERVER
        self.ds_db = ds_db or config.SQL_DATABASE
        if debug:
            print("Initialized")

    def makedsengine(self, debug=False):
        """Builds the SQLAlchemy engine for the SQL Server destination."""
        conn_string = (
            f"mssql+pyodbc://@{self.ds_servername}/{self.ds_db}"
            f"?trusted_connection=yes&driver={config.SQL_DRIVER.replace(' ', '+')}"
        )
        ds_engine = create_engine(conn_string)
        if debug:
            print("connected")
        return ds_engine

    def makemongoconnector(self, mongostring=None):
        """
        Opens the MongoDB connection for the raw telemetry source.

        mongostring: MongoDB URI (defaults to config.MONGO_URI)
        """
        client = MongoClient(mongostring or config.MONGO_URI)
        db = client[config.MONGO_DATABASE]
        print("Connected")
        return db

    def getMongoData(self, sitename, startdate, enddate, db, ds_engine):
        """
        Extracts raw boiler telemetry for one site over a time window.

        Looks up the site's coordinates, converts the requested local time
        window to UTC, and queries the site's history collection in MongoDB.

        sitename:  site identifier
        startdate: local start datetime of the extract
        enddate:   local end datetime of the extract
        db:        MongoDB handle from makemongoconnector()
        ds_engine: SQL Server engine from makedsengine()
        """
        df = pd.read_sql("select * from mastersiteinfo", ds_engine)
        df = df[df["SiteName"] == sitename]
        lat = df["Lat"].iloc[0]
        long = df["Long"].iloc[0]

        # Resolve the site's timezone and convert the local window to UTC.
        tf = TimezoneFinder()
        timezone_name = tf.timezone_at(lng=long, lat=lat)
        tz = pytz.timezone(timezone_name)
        utc_start = tz.localize(startdate, is_dst=None).astimezone(pytz.utc)
        utc_end = tz.localize(enddate, is_dst=None).astimezone(pytz.utc)

        errors = []
        sitenamehist = (
            sitename.replace(" ", "").replace("-", "").replace("_", "").lower()
            + "Hist"
        )
        collectionname = db[sitenamehist]
        print(f"Collecting data: {utc_start} -> {utc_end}")

        try:
            self.df = pd.DataFrame(
                list(
                    collectionname.find(
                        {"TimeStamp": {"$gt": utc_start, "$lt": utc_end}}
                    )
                )
            )
            if self.df.shape[0] > 0:
                print("Data collected")
                return self.df
            return None
        except Exception as e:
            # Extract failures are written to a SQL error log for monitoring.
            ds_engine = self.makedsengine()
            errors.append(
                {
                    "timestamp": datetime.now(),
                    "message": str(e.args),
                    "function": "getMongoData",
                    "sitename": sitename,
                }
            )
            # con= is the correct keyword for to_sql (the original used
            # engine=, which raises a TypeError and hid the real error).
            pd.DataFrame(errors).to_sql(
                "Error_Log", con=ds_engine, if_exists="append"
            )
            print(f"Error extracting {sitename}; logged to Error_Log")
            return None
