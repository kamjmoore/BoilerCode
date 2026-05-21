"""
Pipeline runner for the boiler engineering calculations.

Replaces three near-identical per-calculation scripts (each of which had a
duplicated ECC and non-ECC loop) with one parameterized runner. For each
site it extracts raw telemetry from MongoDB, runs the requested engineering
calculation, and loads the result into SQL Server.

ECC and non-ECC sites use different calculator classes; the runner picks the
right one per site from the `ECC` flag in the watermark table, and non-ECC
sites get an extra data-quality pass before any calculation.

Two modes:

  incremental  (default) - picks up where the last run left off, using the
                           per-calculation watermark tables
  backfill                - reprocesses an explicit date range

Examples
--------
  python run_pipeline.py --calc all                 # daily incremental load
  python run_pipeline.py --calc btu                  # one calculation only
  python run_pipeline.py --calc flow --mode backfill \\
      --start 2024-09-10 --end 2024-09-11
"""

import argparse
import datetime as dt
import logging
from datetime import datetime, timedelta

import pandas as pd

from database import DatabaseConnectors
from engineering_calcs import Engineering_Calcs_ECC, Engineering_Calcs_NonECC

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("boiler_pipeline")

# calc key -> (watermark table, ordered calculation steps after clean_df)
CALCS = {
    "btu": ("btu_calc_ts", ["btu_sort", "btu_calcs"]),
    "flow": ("flow_calc_ts", ["flow_calc"]),
    "watertemps": ("water_temp_ts", ["watertemps"]),
}


def day_bounds(date):
    """Returns (00:00:00, 23:59:59) datetimes for the given date."""
    start = dt.datetime(date.year, date.month, date.day, 0, 0, 0)
    end = dt.datetime(date.year, date.month, date.day, 23, 59, 59)
    return start, end


def incremental_window(site_row):
    """
    Computes the extract window for an incremental run.

    Starts the day after the site's last processed timestamp (or two days
    ago if the site has never been processed) and ends two days ago, which
    leaves a buffer for late-arriving telemetry.
    """
    two_days_ago = datetime.today() - timedelta(days=2)
    if pd.isna(site_row["LastTimeStamp"]):
        start, _ = day_bounds(two_days_ago)
    else:
        last = pd.to_datetime(site_row["LastTimeStamp"])
        start, _ = day_bounds(last + timedelta(days=1))
    _, end = day_bounds(two_days_ago)
    return start, end


def process_site(site_row, calc_steps, mode, ds, ds_engine, mongo,
                  start=None, end=None):
    """Runs the requested calculation for a single site."""
    sitename = site_row["SiteName"]
    is_ecc = site_row["ECC"] == 1

    if mode == "incremental":
        win_start, win_end = incremental_window(site_row)
    else:
        win_start, win_end = start, end

    df = ds.getMongoData(sitename, win_start, win_end, mongo, ds_engine)
    if df is None:
        log.warning("%s: no data returned, skipping", sitename)
        return False

    # ECC and non-ECC sites have different sensor schemas.
    calc_class = Engineering_Calcs_ECC if is_ecc else Engineering_Calcs_NonECC
    calcs = calc_class(df, sitename, ds_engine)
    calcs.clean_df()

    # Non-ECC sites run an explicit data-quality pass before any calculation.
    if not is_ecc:
        calcs.data_quality()

    for step in calc_steps:
        getattr(calcs, step)()
    return True


def run_calc(calc, mode, ds, ds_engine, mongo, start=None, end=None):
    """Runs one calculation across every site for the given mode."""
    watermark_table, calc_steps = CALCS[calc]
    site_list = pd.read_sql(f"select * from {watermark_table}", ds_engine)

    log.info(
        "=== calc '%s' (%s mode): %d sites ===", calc, mode, len(site_list)
    )
    processed, failed = 0, 0

    for _, site_row in site_list.iterrows():
        try:
            ok = process_site(
                site_row, calc_steps, mode, ds, ds_engine, mongo, start, end
            )
            processed += int(ok)
            failed += int(not ok)
        except Exception:
            # Logged with a stack trace instead of being collected and dropped.
            log.exception(
                "%s: failed on calc '%s'", site_row.get("SiteName"), calc
            )
            failed += 1

    log.info(
        "calc '%s' done: %d processed, %d failed", calc, processed, failed
    )


def main():
    parser = argparse.ArgumentParser(description="Boiler engineering pipeline")
    parser.add_argument(
        "--calc",
        choices=list(CALCS) + ["all"],
        default="all",
        help="which calculation to run (default: all)",
    )
    parser.add_argument(
        "--mode",
        choices=["incremental", "backfill"],
        default="incremental",
        help="incremental (watermark-based) or backfill (explicit range)",
    )
    parser.add_argument("--start", help="backfill start date, YYYY-MM-DD")
    parser.add_argument("--end", help="backfill end date, YYYY-MM-DD")
    args = parser.parse_args()

    start = end = None
    if args.mode == "backfill":
        if not (args.start and args.end):
            parser.error("--mode backfill requires --start and --end")
        s = datetime.strptime(args.start, "%Y-%m-%d")
        e = datetime.strptime(args.end, "%Y-%m-%d")
        start, _ = day_bounds(s)
        _, end = day_bounds(e)

    ds = DatabaseConnectors(debug=True)
    ds_engine = ds.makedsengine(debug=True)
    mongo = ds.makemongoconnector()

    calcs = list(CALCS) if args.calc == "all" else [args.calc]
    for calc in calcs:
        run_calc(calc, args.mode, ds, ds_engine, mongo, start, end)


if __name__ == "__main__":
    main()
