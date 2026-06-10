import csv
import json
import os
import re
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F


ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
TRIPS = str(ROOT.parent / "hw5" / "data" / "yellow_tripdata_2024-*.parquet")
RUNS = 3


def timed(name, action):
    durations = []
    result = None
    for run in range(1, RUNS + 1):
        started = time.perf_counter()
        result = action()
        duration = time.perf_counter() - started
        durations.append(duration)
        print(f"{name} run={run}: {duration:.3f}s result={result}")
    return {
        "experiment": name,
        "runs": RUNS,
        "mean_seconds": statistics.mean(durations),
        "stdev_seconds": statistics.pstdev(durations),
        "min_seconds": min(durations),
        "result": str(result),
    }


def save_plan(name, frame):
    plan = frame._jdf.queryExecution().executedPlan().toString()
    (RESULTS / f"{name}_plan.txt").write_text(plan)
    return plan


def normalized_plan(plan):
    plan = re.sub(r"#\d+[L]?", "#ID", plan)
    return re.sub(r"plan_id=\d+", "plan_id=ID", plan)


def main():
    RESULTS.mkdir(exist_ok=True)
    spark = (
        SparkSession.builder.master("local[8]")
        .appName("hw6-dataframe-optimization")
        .config("spark.driver.memory", "8g")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    trips = (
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
            F.col("PULocationID").isNotNull()
            & (F.col("trip_distance") >= 0)
            & (F.col("fare_amount") >= 0)
            & (F.col("total_amount") >= 0)
        )
        .cache()
    )
    row_count = trips.count()
    print(f"valid trip rows: {row_count}")
    results = []

    # Case 1: one declarative aggregate versus Python RDD object aggregation.
    df_aggregates = trips.groupBy("PULocationID").agg(
        F.count("*").alias("trips"),
        F.sum("total_amount").alias("revenue"),
        F.avg("trip_distance").alias("avg_distance"),
        F.min("fare_amount").alias("min_fare"),
        F.max("fare_amount").alias("max_fare"),
    )
    save_plan("df_aggregates", df_aggregates)

    def rdd_aggregates():
        def seq(acc, row):
            count, revenue, distance, min_fare, max_fare = acc
            fare = row.fare_amount
            return (
                count + 1,
                revenue + row.total_amount,
                distance + row.trip_distance,
                min(min_fare, fare),
                max(max_fare, fare),
            )

        def comb(left, right):
            return (
                left[0] + right[0],
                left[1] + right[1],
                left[2] + right[2],
                min(left[3], right[3]),
                max(left[4], right[4]),
            )

        zero = (0, 0.0, 0.0, float("inf"), float("-inf"))
        return trips.rdd.map(lambda row: (row.PULocationID, row)).aggregateByKey(
            zero, seq, comb, numPartitions=32
        ).count()

    results.append(timed("dataframe_multiple_aggregates", lambda: df_aggregates.count()))
    results.append(timed("rdd_multiple_aggregates", rdd_aggregates))

    # Case 2: one CASE WHEN expression versus three RDD filters and a union.
    df_conditional = trips.select(
        F.when(F.col("trip_distance") < 2, "short")
        .when(F.col("trip_distance") < 10, "medium")
        .otherwise("long")
        .alias("bucket")
    ).groupBy("bucket").count()
    save_plan("df_conditional", df_conditional)

    def rdd_conditional():
        distances = trips.rdd.map(lambda row: row.trip_distance)
        buckets = (
            distances.filter(lambda value: value < 2).map(lambda _: ("short", 1))
            .union(
                distances.filter(lambda value: 2 <= value < 10).map(
                    lambda _: ("medium", 1)
                )
            )
            .union(distances.filter(lambda value: value >= 10).map(lambda _: ("long", 1)))
        )
        return buckets.reduceByKey(lambda left, right: left + right).count()

    results.append(timed("dataframe_conditional", lambda: df_conditional.count()))
    results.append(timed("rdd_filter_union", rdd_conditional))

    # Case 3: native nested array operations versus Python list processing.
    nested = trips.select(
        "PULocationID",
        F.array("fare_amount", "tip_amount", "total_amount").alias("amounts"),
    ).cache()
    nested.count()
    df_nested = nested.select(
        "PULocationID",
        F.aggregate(
            F.filter("amounts", lambda value: value > 0),
            F.lit(0.0),
            lambda acc, value: acc + value,
        ).alias("positive_sum"),
    ).groupBy("PULocationID").agg(F.sum("positive_sum"))
    save_plan("df_nested", df_nested)

    def rdd_nested():
        return (
            nested.rdd.map(
                lambda row: (
                    row.PULocationID,
                    sum(value for value in row.amounts if value is not None and value > 0),
                )
            )
            .reduceByKey(lambda left, right: left + right, numPartitions=32)
            .count()
        )

    results.append(timed("dataframe_nested_array", lambda: df_nested.count()))
    results.append(timed("rdd_nested_array", rdd_nested))

    # Optional task: equivalent SQL and DataFrame API queries.
    trips.createOrReplaceTempView("trips")
    df_sql_aggregate = trips.groupBy("PULocationID").agg(
        F.count("*").alias("trips"), F.sum("total_amount").alias("revenue")
    )
    sql_aggregate = spark.sql(
        """
        SELECT PULocationID, count(*) AS trips, sum(total_amount) AS revenue
        FROM trips
        GROUP BY PULocationID
        """
    )
    df_sql_window = (
        trips.withColumn(
            "rank",
            F.row_number().over(
                Window.partitionBy("PULocationID").orderBy(F.desc("total_amount"))
            ),
        )
        .filter(F.col("rank") <= 3)
        .select("PULocationID", "total_amount", "rank")
    )
    sql_window = spark.sql(
        """
        SELECT PULocationID, total_amount, rank
        FROM (
          SELECT PULocationID, total_amount,
                 row_number() OVER (
                   PARTITION BY PULocationID ORDER BY total_amount DESC
                 ) AS rank
          FROM trips
        )
        WHERE rank <= 3
        """
    )
    plans = {
        "aggregate_dataframe": save_plan("aggregate_dataframe", df_sql_aggregate),
        "aggregate_sql": save_plan("aggregate_sql", sql_aggregate),
        "window_dataframe": save_plan("window_dataframe", df_sql_window),
        "window_sql": save_plan("window_sql", sql_window),
    }
    results.append(timed("aggregate_dataframe_api", lambda: df_sql_aggregate.count()))
    results.append(timed("aggregate_sql", lambda: sql_aggregate.count()))
    results.append(timed("window_dataframe_api", lambda: df_sql_window.count()))
    results.append(timed("window_sql", lambda: sql_window.count()))

    with (RESULTS / "results.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=results[0].keys())
        writer.writeheader()
        writer.writerows(results)
    metadata = {
        "valid_rows": row_count,
        "spark_version": spark.version,
        "java_home": os.environ.get("JAVA_HOME", ""),
        "local_cores": 8,
        "sql_dataframe_plans_equal": {
            "aggregate": normalized_plan(plans["aggregate_dataframe"])
            == normalized_plan(plans["aggregate_sql"]),
            "window": normalized_plan(plans["window_dataframe"])
            == normalized_plan(plans["window_sql"]),
        },
    }
    (RESULTS / "metadata.json").write_text(json.dumps(metadata, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
