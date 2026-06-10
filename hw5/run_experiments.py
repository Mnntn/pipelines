import csv
import json
import os
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T


ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
RESULTS = ROOT / "results"
TRIPS = str(DATA / "yellow_tripdata_2024-*.parquet")
ZONES = str(DATA / "taxi_zone_lookup.csv")
RUNS = 3


def timed(name, action):
    durations = []
    value = None
    for run in range(1, RUNS + 1):
        started = time.perf_counter()
        value = action()
        duration = time.perf_counter() - started
        durations.append(duration)
        print(f"{name} run={run}: {duration:.3f}s result={value}")
    return {
        "experiment": name,
        "runs": RUNS,
        "mean_seconds": statistics.mean(durations),
        "stdev_seconds": statistics.pstdev(durations),
        "min_seconds": min(durations),
        "result": str(value),
    }


def main():
    RESULTS.mkdir(exist_ok=True)
    spark = (
        SparkSession.builder.master("local[8]")
        .appName("hw5-spark-optimization")
        .config("spark.driver.memory", "8g")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    source = (
        spark.read.parquet(TRIPS)
        .select(
            "PULocationID",
            "DOLocationID",
            "trip_distance",
            "fare_amount",
            "tip_amount",
            "total_amount",
        )
        .filter(
            (F.col("trip_distance") >= 0)
            & (F.col("fare_amount") >= 0)
            & (F.col("total_amount") >= 0)
        )
    )
    trips = source.cache()
    zones = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(ZONES)
        .select(F.col("LocationID").alias("PULocationID"), "Borough", "Zone")
    )

    row_count = trips.count()
    print(f"valid trip rows: {row_count}")
    results = []

    join_baseline = (
        trips.join(zones, "PULocationID")
        .groupBy("Borough")
        .agg(F.count("*").alias("trips"), F.sum("total_amount").alias("revenue"))
    )
    join_broadcast = (
        trips.join(F.broadcast(zones), "PULocationID")
        .groupBy("Borough")
        .agg(F.count("*").alias("trips"), F.sum("total_amount").alias("revenue"))
    )
    (RESULTS / "join_baseline_plan.txt").write_text(
        join_baseline._jdf.queryExecution().executedPlan().toString()
    )
    (RESULTS / "join_broadcast_plan.txt").write_text(
        join_broadcast._jdf.queryExecution().executedPlan().toString()
    )
    results.append(timed("sort_merge_join", lambda: join_baseline.count()))
    results.append(timed("broadcast_join", lambda: join_broadcast.count()))

    @F.udf(T.StringType())
    def distance_bucket(distance):
        if distance is None:
            return "unknown"
        if distance < 2:
            return "short"
        if distance < 10:
            return "medium"
        return "long"

    udf_query = trips.groupBy(distance_bucket("trip_distance").alias("bucket")).agg(
        F.sum("total_amount").alias("revenue")
    )
    native_bucket = (
        F.when(F.col("trip_distance") < 2, "short")
        .when(F.col("trip_distance") < 10, "medium")
        .otherwise("long")
    )
    native_query = trips.groupBy(native_bucket.alias("bucket")).agg(
        F.sum("total_amount").alias("revenue")
    )
    (RESULTS / "python_udf_plan.txt").write_text(
        udf_query._jdf.queryExecution().executedPlan().toString()
    )
    (RESULTS / "native_expression_plan.txt").write_text(
        native_query._jdf.queryExecution().executedPlan().toString()
    )
    results.append(timed("python_udf", lambda: udf_query.count()))
    results.append(timed("native_expression", lambda: native_query.count()))

    def repeated_actions(frame):
        expensive = frame.withColumn(
            "normalized_total",
            F.log1p(F.col("total_amount")) * F.sqrt(F.col("trip_distance") + F.lit(1)),
        )
        return (
            expensive.filter(F.col("normalized_total") > 5).count()
            + expensive.filter(F.col("normalized_total") <= 5).count()
        )

    results.append(timed("recompute_two_actions", lambda: repeated_actions(source)))
    results.append(timed("cached_two_actions", lambda: repeated_actions(trips)))

    metadata = {
        "input_files": sorted(str(path.name) for path in DATA.glob("yellow*.parquet")),
        "input_bytes": sum(path.stat().st_size for path in DATA.glob("yellow*.parquet")),
        "valid_rows": row_count,
        "spark_version": spark.version,
        "java_home": os.environ.get("JAVA_HOME", ""),
        "local_cores": 8,
    }
    (RESULTS / "metadata.json").write_text(json.dumps(metadata, indent=2))
    with (RESULTS / "results.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=results[0].keys())
        writer.writeheader()
        writer.writerows(results)

    spark.stop()


if __name__ == "__main__":
    main()
