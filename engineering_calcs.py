"""
Boiler engineering calculations.

Takes the raw DataFrame extracted from MongoDB and produces the engineering
fact tables that land in SQL Server for Power BI reporting:

  * water temperatures  -> fact_resampledtemps
  * water flow          -> fact_flow
  * BTU output / gas    -> fact_btus

Sites come in two types with different sensor schemas, so each has its own
calculator class:

  * Engineering_Calcs_ECC     - sites on the ECC sensor package
  * Engineering_Calcs_NonECC  - sites on the non-ECC package; these also run
                                an explicit data-quality pass before any calc

Both share initialization and error logging through a small base class.
Errors inside a step are caught and written to a SQL error log so one bad
site never stops the batch.
"""

import warnings
from datetime import datetime
from functools import reduce

import numpy as np
import pandas as pd
from sqlalchemy import bindparam, text
from timezonefinder import TimezoneFinder

warnings.filterwarnings("ignore")


class _BaseEngineeringCalcs:
    """Shared initialization and error logging for the calculator classes."""

    def __init__(self, df, site, engine):
        """
        df:     raw DataFrame from MongoDB (see DatabaseConnectors.getMongoData)
        site:   site identifier
        engine: SQLAlchemy engine for the SQL Server destination
        """
        self.raw_df = df
        self.engine = engine
        self.site = site

        mastersiteinfo = pd.read_sql("select * from mastersiteinfo", engine)
        mastersiteinfo = mastersiteinfo[mastersiteinfo["SiteName"] == site]
        self.lat = float(mastersiteinfo["Lat"].iloc[0])
        self.long = float(mastersiteinfo["Long"].iloc[0])
        self.ProjectId = int(mastersiteinfo["ProjectId"].iloc[0])

    def _log_error(self, function, error):
        """Writes a step failure to the SQL error log."""
        error_df = pd.DataFrame(
            {
                "Site": [self.site],
                "Date": [datetime.now()],
                "Function": [function],
                "Error": [str(error)],
            }
        )
        error_df.to_sql("log_error", self.engine, if_exists="append", index=False)
        print(f"Error on {self.site} {function}. It has been logged")

    def _load_boiler_config(self):
        """
        Shared logic for btu_sort: reads the site's boiler settings and the
        per-boiler reference data (BTU ratings, efficiency, stages), and
        builds the column / rating / efficiency lookups the BTU calc needs.

        Returns (boiler_tuple, boiler_columns, boiler_dict, eff_dict, boilerinfo).
        Subclasses pass their own modulating/staged column naming because the
        ECC and non-ECC schemas differ slightly.
        """
        df_boilersite = pd.read_sql(
            text(
                "select * from masterboilersitesettings "
                "where SiteName Like :site"
            ),
            self.engine,
            params={"site": self.site},
        )
        df_boilersite.fillna(0, inplace=True)
        boiler_tuple = tuple(
            int(val)
            for val in df_boilersite[df_boilersite.filter(like="B").columns].iloc[0]
            if val > 0
        )

        # Parameterized IN clause (expanding handles a tuple of any length,
        # so the original one-vs-many branch is no longer needed).
        boiler_query = text(
            "select * from masterboilerinfo where BoilerId in :ids"
        ).bindparams(bindparam("ids", expanding=True))
        df_boilerinfo = pd.read_sql(
            boiler_query, self.engine, params={"ids": list(boiler_tuple)}
        )
        return boiler_tuple, df_boilerinfo


class Engineering_Calcs_ECC(_BaseEngineeringCalcs):
    """Engineering calculations for sites on the ECC sensor package."""

    def clean_df(self, debug=False):
        """Pulls the boiler sensor columns relevant to this site and types them."""
        try:
            df_boilersite = pd.read_sql(
                "select * from masterBoilerSiteSettings", self.engine
            )
            df_boilersite = df_boilersite[df_boilersite["SiteName"] == self.site]
            df_boilersite.fillna(value=0, inplace=True)

            bool_cols = [
                "T1", "T2", "T3", "T4", "T5",
                "HWR1", "HWR2", "HWR3", "HWR4", "HWR5", "HWR6",
                "HWR7", "HWR8", "HWR9", "HWR10", "HWR11", "HWR12",
            ]
            keep_columns = [
                "CWT1_Value", "CWP1_Value", "FM1_DeviceId", "FM1_Value",
                "SiteName", "TimeStamp",
            ]
            cols_list = [
                x + "_Value" for x in bool_cols if df_boilersite[x].iloc[0]
            ]
            keep_blist = []
            for x in [b for b in df_boilersite.columns.to_list() if b.startswith("B")]:
                if df_boilersite[x].iloc[0] > 0:
                    keep_blist.append(x.replace("_TYPE", "_") + "ModRate")
                    keep_blist.append(x.replace("_TYPE", "_") + "S")

            keep_columns = keep_columns + cols_list + keep_blist
            self.keep_df = self.raw_df[keep_columns].copy()
            self.temp_cols = cols_list
            self.float_cols = (
                self.temp_cols + keep_blist
                + ["CWT1_Value", "CWP1_Value", "FM1_Value"]
            )

            tf = TimezoneFinder()
            timezone_name = tf.timezone_at(lng=self.long, lat=self.lat)
            self.keep_df["TimeStamp"] = (
                self.keep_df["TimeStamp"]
                .dt.tz_localize("UTC")
                .dt.tz_convert(timezone_name)
                .dt.tz_localize(None)
            )
            for y in self.float_cols:
                self.keep_df[y] = self.keep_df[y].astype("float64")
            if debug:
                print("Data cleaned")
        except Exception as e:
            self._log_error("clean_df", e)

    def watertemps(self):
        """Resamples water temperatures / city water readings to 15-minute intervals."""
        try:
            df = self.keep_df.copy()
            df.sort_values(by=["TimeStamp"], inplace=True)
            time_info = ["TimeStamp", "SiteName", "CWT1_Value", "CWP1_Value"]
            time_info.extend(self.temp_cols)
            df = df[time_info]

            # Drop rows missing temperature/pressure readings. The original
            # passed self.temp_cols.extend(...) here, which returns None — so
            # it silently dropped on all columns. This builds the intended
            # subset explicitly.
            subset_cols = self.temp_cols + ["CWT1_Value", "CWP1_Value"]
            df.dropna(subset=subset_cols, inplace=True)

            df["TimeStamp"] = pd.to_datetime(df["TimeStamp"])
            resample_ts = [c for c in df.columns.to_list() if c != "SiteName"]
            resampleddf_ts = (
                df[resample_ts].set_index("TimeStamp").resample("15min").mean()
            )
            resampleddf_ts.reset_index(inplace=True)
            pivoted_df = resampleddf_ts.melt(
                id_vars=["TimeStamp"], var_name="Sensor", value_name="Value"
            )
            pivoted_df["ProjectId"] = self.ProjectId
            pivoted_df.to_sql(
                "fact_resampledtemps", self.engine, if_exists="append", index=False
            )
            print(f"Temps uploaded for {self.site}")
        except Exception as e:
            self._log_error("watertemps", e)

    def btu_sort(self):
        """Builds the boiler rating / efficiency lookups used by btu_calcs."""
        try:
            boiler_tuple, df_boilerinfo = self._load_boiler_config()
            boiler_columns = []
            boiler_dict = {}
            eff_dict = {}
            for x in range(len(boiler_tuple)):
                boiler_id = boiler_tuple[x]
                boiler_df = df_boilerinfo[df_boilerinfo["BoilerID"] == boiler_id]
                if boiler_df["Modulating"].iloc[0] and boiler_id != 15:
                    boiler_columns.append(f"B{x + 1}_ModRate")
                    boiler_dict[f"B{x + 1}_ModRate"] = float(boiler_df["BTU"].iloc[0])
                    eff_dict[f"B{x + 1}_CCF"] = float(
                        boiler_df["Efficiency"].iloc[0] / 100
                    )
                elif not boiler_df["Modulating"].iloc[0] and boiler_id != 15:
                    boiler_columns.append(f"B{x + 1}_S")
                    stage = boiler_df["Stages"].iloc[0]
                    stage_dict = {
                        y + 1: float(boiler_df[f"BTU_S{y + 1}"].iloc[0])
                        for y in range(int(stage))
                    }
                    boiler_dict[f"B{x + 1}_S"] = stage_dict
                    eff_dict[f"B{x + 1}_CCF"] = float(
                        boiler_df["Efficiency"].iloc[0] / 100
                    )
            self.boiler_tuple = boiler_tuple
            self.boiler_dict = boiler_dict
            self.boiler_columns = boiler_columns
            self.boilerinfo = df_boilerinfo
            self.boiler_eff = eff_dict
        except Exception as e:
            self._log_error("btu_sort", e)

    def flow_calc(self):
        """Calculates instantaneous and cumulative water flow."""
        try:
            df = self.keep_df.copy()
            df = df[["TimeStamp", "FM1_DeviceId", "FM1_Value"]]
            df = df[df["FM1_DeviceId"] == "C1"]
            df.sort_values(by=["TimeStamp"], inplace=True)
            df["Date"] = df["TimeStamp"].dt.date

            # Elapsed seconds between readings; gaps > 10 min are zeroed so
            # they do not inflate the integrated flow.
            df["Period"] = df.groupby("Date")["TimeStamp"].diff().dt.total_seconds()
            date_counts = df.groupby("Date")["TimeStamp"].count()
            problematic_dates = (
                date_counts[date_counts < (2880 * 0.97)].index.tolist()
                + df[df["Period"] > 600]["Date"].unique().tolist()
            )
            df["Period"] = df["Period"].apply(lambda x: 0 if x > 600 else x)
            df["ProjectId"] = self.ProjectId
            df.drop(columns=["FM1_DeviceId"], inplace=True)
            df["Flow"] = (df["FM1_Value"] / 60) * df["Period"]
            df["Cumlative_Flow"] = df.groupby("Date")["Flow"].transform(
                pd.Series.cumsum
            )
            df["Valid Date"] = np.where(df["Date"].isin(problematic_dates), 1, 0)
            self.problematic_dates = problematic_dates
            df.to_sql(
                "fact_flow", self.engine, if_exists="append",
                chunksize=10000, index=False,
            )
            print(f"Flow data uploaded for {self.site}")
        except Exception as e:
            self._log_error("flow_calc", e)

    def btu_calcs(self):
        """Computes per-boiler BTU output and gas consumption (CCF), then loads it."""
        try:
            btu_df = self.keep_df.copy()
            boiler_columns = self.boiler_columns
            boiler_dict = self.boiler_dict
            eff_dict = self.boiler_eff

            btu_cols = []
            gas_cols = []
            for x in boiler_columns:
                btu_cols.append(x.replace(x[x.index("_"):], "_BTU"))
                gas_cols.append(x.replace(x[x.index("_"):], "_CCF"))

            ind_boiler_list = []
            for x in range(len(boiler_columns)):
                boiler_colname = boiler_columns[x]
                btu_name = btu_cols[x]
                gas_name = gas_cols[x]
                b_sub_df = btu_df[["TimeStamp", boiler_colname]]
                b_sub_df.dropna(subset=[boiler_colname], inplace=True)
                b_sub_df.sort_values(by=["TimeStamp"], inplace=True)
                b_sub_df = b_sub_df.groupby(by=["TimeStamp"]).mean()
                b_sub_df.reset_index(inplace=True)
                b_sub_df["Date"] = b_sub_df["TimeStamp"].dt.date
                b_sub_df["Period"] = (
                    b_sub_df.groupby("Date")["TimeStamp"].diff().dt.total_seconds()
                )
                date_counts = b_sub_df.groupby("Date")["TimeStamp"].count()
                problematic_dates = (
                    date_counts[date_counts < (2880 * 0.97)].index.tolist()
                    + b_sub_df[b_sub_df["Period"] > 600]["Date"].unique().tolist()
                )
                b_sub_df["Period"] = b_sub_df["Period"].apply(
                    lambda v: 0 if v > 600 else v
                )
                b_sub_df.fillna(30, inplace=True)
                if "ModRate" in boiler_colname:
                    b_sub_df[btu_name] = (
                        (b_sub_df[boiler_colname] / 100)
                        * boiler_dict[boiler_colname] / 3600
                        * b_sub_df["Period"]
                    )
                else:
                    b_sub_df[btu_name] = (
                        b_sub_df[boiler_colname]
                        .map(boiler_dict[boiler_colname]).fillna(0)
                        / 3600 * b_sub_df["Period"]
                    )
                b_sub_df[gas_name] = b_sub_df[btu_name] / (
                    eff_dict[gas_name] * 105000
                )
                b_sub_df.drop(columns=["Date", "Period"], inplace=True)
                ind_boiler_list.append(b_sub_df)

            merged_df = reduce(
                lambda left, right: pd.merge(
                    left, right, on="TimeStamp", how="outer"
                ),
                ind_boiler_list,
            )
            merged_df.fillna(0, inplace=True)
            merged_df = merged_df[gas_cols + btu_cols + ["TimeStamp"]]
            melt_df = merged_df.melt(
                id_vars="TimeStamp", var_name="Boiler", value_name="Value"
            )
            melt_df.dropna(axis=0, inplace=True)
            melt_df["Valid Date"] = np.where(
                melt_df["TimeStamp"].dt.date.isin(problematic_dates), 1, 0
            )
            melt_df = melt_df[melt_df["Value"] > 0]
            melt_df["ProjectId"] = self.ProjectId
            melt_df.to_sql(
                "fact_btus", self.engine, if_exists="append",
                chunksize=100000, index=False,
            )
            print("BTUs committed")
        except Exception as e:
            self._log_error("btu_calcs", e)


class Engineering_Calcs_NonECC(_BaseEngineeringCalcs):
    """Engineering calculations for sites on the non-ECC sensor package."""

    def clean_df(self, debug=False):
        """Pulls the boiler sensor columns relevant to this site and types them."""
        try:
            df_boilersite = pd.read_sql(
                "select * from masterBoilerSiteSettings", self.engine
            )
            df_boilersite = df_boilersite[df_boilersite["SiteName"] == self.site]
            df_boilersite.fillna(value=0, inplace=True)

            bool_cols = [
                "T1", "T2", "T3", "T4", "T5",
                "HWR1", "HWR2", "HWR3", "HWR4", "HWR5", "HWR6",
                "HWR7", "HWR8", "HWR9", "HWR10", "HWR11", "HWR12",
            ]
            keep_columns = ["CWT", "CWP", "FT1_GPM", "SiteName", "TimeStamp"]
            cols_list = [x for x in bool_cols if df_boilersite[x].iloc[0]]
            keep_blist = []
            for x in [b for b in df_boilersite.columns.to_list() if b.startswith("B")]:
                if df_boilersite[x].iloc[0] > 0:
                    keep_blist.append(x.replace("_TYPE", "_") + "ModRate")
                    keep_blist.append(x.replace("_TYPE", "") + "S")
            keep_blist = [x for x in keep_blist if x in self.raw_df.columns.to_list()]

            keep_columns = keep_columns + cols_list + keep_blist
            self.keep_df = self.raw_df[keep_columns].copy()
            self.temp_cols = cols_list
            self.float_cols = self.temp_cols + keep_blist + ["CWT", "CWP", "FT1_GPM"]

            tf = TimezoneFinder()
            timezone_name = tf.timezone_at(lng=self.long, lat=self.lat)
            self.keep_df["TimeStamp"] = (
                self.keep_df["TimeStamp"]
                .dt.tz_localize("UTC")
                .dt.tz_convert(timezone_name)
                .dt.tz_localize(None)
            )
            for y in self.float_cols:
                self.keep_df[y] = self.keep_df[y].astype("float64")
            if debug:
                print("Data cleaned")
        except Exception as e:
            self._log_error("clean_df", e)

    def data_quality(self):
        """
        Flags low-quality days before any calculation runs.

        Marks days with fewer than 97% of expected readings, or any gap
        longer than ten minutes, so downstream reporting can exclude them.
        """
        try:
            df = self.keep_df.copy()
            df.sort_values(by=["TimeStamp"], inplace=True)
            df["Date"] = df["TimeStamp"].dt.date
            df["Period"] = df["TimeStamp"].diff().dt.total_seconds()
            drop_criteria = 2880 * 0.97
            date_counts = df.groupby("Date")["TimeStamp"].count()
            self.problematic_dates = (
                date_counts[date_counts < drop_criteria].index.tolist()
                + df[df["Period"] > 600]["Date"].unique().tolist()
            )
            df["Period"] = np.where(df["Period"] > 600, 0, df["Period"])
            df["Valid Date"] = np.where(
                (df["Date"].isin(self.problematic_dates)) | (df["Period"] > 600),
                1, 0,
            )
            self.filtered_df = df
        except Exception as e:
            self._log_error("data_quality", e)

    def watertemps(self):
        """Resamples water temperatures / city water readings to 15-minute intervals."""
        try:
            df = self.filtered_df.copy()
            df.sort_values(by=["TimeStamp"], inplace=True)
            time_info = ["TimeStamp", "SiteName", "CWT", "CWP"]
            temps_returns_list = [
                v for v in df.columns.to_list()
                if (v.startswith("HWR") or v.startswith("T"))
                and not v.endswith("Stamp")
            ]
            temps_returns_list.extend(time_info)
            df = df[temps_returns_list].copy()
            df["TimeStamp"] = pd.to_datetime(df["TimeStamp"])
            resample_ts = [c for c in df.columns.to_list() if c != "SiteName"]
            resampleddf_ts = (
                df[resample_ts].set_index("TimeStamp").resample("15min").mean()
            )
            resampleddf_ts.reset_index(inplace=True)
            pivoted_df = resampleddf_ts.melt(
                id_vars=["TimeStamp"], var_name="Sensor", value_name="Value"
            )
            pivoted_df["ProjectId"] = self.ProjectId
            pivoted_df.to_sql(
                "fact_resampledtemps", self.engine, if_exists="append",
                chunksize=100000, index=False,
            )
            print(f"Temps uploaded for {self.site}")
        except Exception as e:
            self._log_error("watertemps", e)

    def flow_calc(self):
        """Calculates instantaneous and cumulative water flow."""
        try:
            df = self.filtered_df.copy()
            df.sort_values(by=["TimeStamp"], inplace=True)
            df["Date"] = df["TimeStamp"].dt.date
            df["Period"] = df["TimeStamp"].diff().dt.total_seconds()
            df["Period"] = df["Period"].apply(lambda x: 0 if x > 600 else x)
            df["ProjectId"] = self.ProjectId
            df = df[["FT1_GPM", "TimeStamp", "ProjectId", "Date", "Period"]]
            df["Flow"] = (df["FT1_GPM"] / 60) * df["Period"]
            df["Cumlative_Flow"] = df.groupby("Date")["Flow"].transform(
                pd.Series.cumsum
            )
            df.dropna(subset=["FT1_GPM"], inplace=True)
            df.rename(columns={"FT1_GPM": "FM1_Value"}, inplace=True)
            df["Valid Date"] = np.where(
                df["Date"].isin(self.problematic_dates), 1, 0
            )
            df = df[df["FM1_Value"] > 0]
            df.to_sql(
                "fact_flow", self.engine, if_exists="append",
                chunksize=10000, index=False,
            )
            print(f"Flow data uploaded for {self.site}")
        except Exception as e:
            self._log_error("flow_calc", e)

    def btu_sort(self):
        """Builds the boiler rating / efficiency lookups used by btu_calcs."""
        try:
            boiler_tuple, df_boilerinfo = self._load_boiler_config()
            boiler_columns = []
            boiler_dict = {}
            eff_dict = {}
            for x in range(len(boiler_tuple)):
                boiler_id = boiler_tuple[x]
                boiler_df = df_boilerinfo[df_boilerinfo["BoilerID"] == boiler_id]
                if boiler_df["Modulating"].iloc[0] and boiler_id != 15:
                    boiler_columns.append(f"B{x + 1}_ModRate")
                    boiler_dict[f"B{x + 1}_ModRate"] = boiler_df["BTU"].iloc[0]
                    eff_dict[f"B{x + 1}_CCF"] = float(
                        boiler_df["Efficiency"].iloc[0] / 100
                    )
                elif not boiler_df["Modulating"].iloc[0] and boiler_id != 15:
                    boiler_columns.append(f"B{x + 1}S")
                    stage = boiler_df["Stages"].iloc[0]
                    stage_dict = {
                        y + 1: boiler_df[f"BTU_S{y + 1}"].iloc[0]
                        for y in range(int(stage))
                    }
                    boiler_dict[f"B{x + 1}S"] = stage_dict
                    eff_dict[f"B{x + 1}_CCF"] = float(
                        boiler_df["Efficiency"].iloc[0] / 100
                    )
            self.boiler_tuple = boiler_tuple
            self.boiler_dict = boiler_dict
            self.boiler_columns = boiler_columns
            self.boilerinfo = df_boilerinfo
            self.boiler_eff = eff_dict
        except Exception as e:
            self._log_error("btu_sort", e)

    def btu_calcs(self):
        """Computes per-boiler BTU output and gas consumption (CCF), then loads it."""
        try:
            btu_df = self.filtered_df.copy()
            boiler_columns = self.boiler_columns
            boiler_dict = self.boiler_dict
            eff_dict = self.boiler_eff

            btu_df = btu_df[boiler_columns + ["TimeStamp"]]
            btu_df.sort_values(by=["TimeStamp"], inplace=True)
            btu_df["Period"] = btu_df["TimeStamp"].diff().dt.total_seconds()
            btu_df["Period"] = btu_df["Period"].apply(lambda x: 0 if x > 600 else x)

            self.btu_cols = []
            self.gas_cols = []
            for x in boiler_columns:
                self.btu_cols.append(x[:2] + "_BTU")
                self.gas_cols.append(x[:2] + "_CCF")

            for x in range(len(self.btu_cols)):
                if "ModRate" in boiler_columns[x]:
                    btu_df[self.btu_cols[x]] = (
                        btu_df[boiler_columns[x]] / 100
                        * boiler_dict[boiler_columns[x]] / 3600
                        * btu_df["Period"]
                    )
                else:
                    btu_df[self.btu_cols[x]] = (
                        btu_df[boiler_columns[x]]
                        .map(boiler_dict[boiler_columns[x]]).fillna(0)
                        / 3600 * btu_df["Period"]
                    )
                btu_df[self.gas_cols[x]] = btu_df[self.btu_cols[x]] / (
                    eff_dict[self.gas_cols[x]] * 105000
                )

            btu_df["Total_BTU"] = btu_df[self.btu_cols].sum(axis=1)
            btu_df["Total_CCF"] = btu_df[self.gas_cols].sum(axis=1)
            df_cols = self.btu_cols + self.gas_cols + ["TimeStamp"]
            melt_df = btu_df[df_cols].melt(
                id_vars="TimeStamp", var_name="Boiler", value_name="Value"
            )
            melt_df.dropna(axis=0, inplace=True)
            melt_df = melt_df[melt_df["Value"] > 0]
            melt_df["Valid Date"] = np.where(
                melt_df["TimeStamp"].dt.date.isin(self.problematic_dates), 1, 0
            )
            melt_df["ProjectId"] = self.ProjectId
            self.btu_df = btu_df
            melt_df.to_sql(
                "fact_btus", self.engine, if_exists="append",
                chunksize=100000, index=False,
            )
            print("BTUs committed")
        except Exception as e:
            self._log_error("btu_calcs", e)
