"""Spark batch job that recounts the zone-windows which lost late events."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any, Sequence

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PAIR_SCHEMA = "pickup_location_id long, window_start_ms long"


def recount(pairs: Sequence[tuple[int, int]], prepared_path: Path) -> dict[str, Any]:
    """Count the pickups of every given zone-window and time the two halves.

    Starting Spark and recounting are timed separately, because starting up
    dominates the cost of a job this small.
    """
    started = time.perf_counter()
    spark = (
        SparkSession.builder.appName("taxi-zone-reconciliation")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.log.level", "WARN")
        .getOrCreate()
    )
    session_ready = time.perf_counter()
    try:
        prepared = spark.read.parquet(str(prepared_path)).select(
            F.col("pickup_location_id").cast("long").alias("pickup_location_id"),
            F.unix_millis(F.col("window_start_utc")).alias("window_start_ms"),
        )
        affected = spark.createDataFrame(sorted(set(pairs)), PAIR_SCHEMA)
        recounted = (
            prepared.join(affected, ["pickup_location_id", "window_start_ms"])
            .groupBy("pickup_location_id", "window_start_ms")
            .agg(F.count(F.lit(1)).alias("pickup_count"))
        )
        rows = recounted.orderBy("pickup_location_id", "window_start_ms").collect()
    finally:
        spark.stop()
    finished = time.perf_counter()
    return {
        "pickup_counts": [(int(row[0]), int(row[1]), int(row[2])) for row in rows],
        "session_start_seconds": session_ready - started,
        "recount_seconds": finished - session_ready,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--prepared",
        type=Path,
        required=True,
        help="Parquet file with the prepared pickup events.",
    )
    parser.add_argument(
        "--pairs",
        type=Path,
        required=True,
        help="JSON list of [zone, window_start_ms] pairs to recount.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="JSON file the job writes its counts and timings to.",
    )
    args = parser.parse_args()
    pairs = [tuple(pair) for pair in json.loads(args.pairs.read_text())]
    report = recount(pairs, args.prepared)
    args.output.write_text(json.dumps(report))
    print(f"Recounted {len(report['pickup_counts'])} zone-windows", flush=True)


if __name__ == "__main__":
    main()
