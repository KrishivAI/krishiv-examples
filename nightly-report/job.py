# SPDX-License-Identifier: Apache-2.0
"""Write one day's report. Exit status 0: written. 1: no sales for that day."""

import argparse
import datetime as dt
import resource
import sys

from krishiv.sql import SparkSession

from report import nightly_report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", type=dt.date.fromisoformat, default=dt.date.today() - dt.timedelta(days=1))
    parser.add_argument("--data", default="data/sales")
    parser.add_argument("--out", default="out")
    options = parser.parse_args()

    spark = (
        SparkSession.builder.appName("nightly-report")
        .config("spark.sql.session.timeZone", "UTC")
        .config("krishiv.memory.limit", "256MB")
        .config("krishiv.spill.dir", "/tmp/spill")
        .getOrCreate()
    )
    report = nightly_report(spark, options.day, options.data).toArrow()
    if report.num_rows == 0:
        print(f"no sales on {options.day}", file=sys.stderr)
        return 1
    target = f"{options.out}/day={options.day.isoformat()}"
    spark.createDataFrame(report).write.mode("overwrite").parquet(target)
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024  # Linux reports KiB
    print(f"{options.day}: {report.num_rows} stores -> {target}, peak memory {peak_mb} MiB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
