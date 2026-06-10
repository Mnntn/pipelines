import csv
import json
import os
import shutil
import statistics
import threading
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
WAREHOUSE = ROOT / "warehouse"
SOURCE = str(ROOT.parent / "hw5" / "data" / "yellow_tripdata_2024-*.parquet")
RUNS = 3
FRACTIONS = (0.1, 0.2, 0.5, 1.0)


def directory_size(path):
    return sum(file.stat().st_size for file in path.rglob("*") if file.is_file())


def timed(name, action, runs=RUNS):
    durations = []
    value = None
    for run in range(1, runs + 1):
        started = time.perf_counter()
        value = action()
        elapsed = time.perf_counter() - started
        durations.append(elapsed)
        print(f"{name} run={run}: {elapsed:.3f}s result={value}")
    return {
        "experiment": name,
        "runs": runs,
        "mean_seconds": statistics.mean(durations),
        "stdev_seconds": statistics.pstdev(durations),
        "min_seconds": min(durations),
        "result": str(value),
    }


def table_options(format_name):
    if format_name == "hudi":
        return {
            "hoodie.table.name": "trips_hudi",
            "hoodie.datasource.write.recordkey.field": "trip_id",
            "hoodie.datasource.write.precombine.field": "event_ts",
            "hoodie.datasource.write.partitionpath.field": "pickup_bucket",
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
            "hoodie.datasource.write.operation": "bulk_insert",
        }
    return {}


def iceberg_table(path):
    return f"local.hw7.{path.name}"


def storage_path(format_name, path):
    if format_name == "iceberg":
        return WAREHOUSE / "iceberg_catalog" / "hw7" / path.name
    return path


def write_table(frame, format_name, path, mode="overwrite"):
    if format_name == "iceberg":
        writer = frame.writeTo(iceberg_table(path)).using("iceberg")
        if mode == "append":
            writer.append()
        else:
            writer.createOrReplace()
        return
    writer = frame.write.format(format_name).mode(mode)
    for key, value in table_options(format_name).items():
        writer = writer.option(key, value)
    writer.save(str(path))


def read_table(spark, format_name, path):
    if format_name == "iceberg":
        return spark.table(iceberg_table(path))
    return spark.read.format(format_name).load(str(path))


def concurrent_append(spark, format_name, base_path, left, right):
    errors = []
    barrier = threading.Barrier(2)

    def append(frame, writer_id):
        try:
            barrier.wait()
            frame = frame.withColumn("writer_id", F.lit(writer_id))
            if format_name == "iceberg":
                frame.writeTo(iceberg_table(base_path)).append()
                return
            writer = frame.write.format(format_name)
            writer = writer.mode("append")
            options = table_options(format_name)
            if format_name == "hudi":
                options = {
                    **options,
                    "hoodie.datasource.write.operation": "upsert",
                }
            for key, value in options.items():
                writer = writer.option(key, value)
            writer.save(str(base_path))
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")

    threads = [
        threading.Thread(target=append, args=(left, "left")),
        threading.Thread(target=append, args=(right, "right")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return errors


def main():
    RESULTS.mkdir(exist_ok=True)
    if WAREHOUSE.exists():
        shutil.rmtree(WAREHOUSE)
    WAREHOUSE.mkdir()
    packages = ",".join(
        [
            "io.delta:delta-spark_2.12:3.3.2",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2",
            "org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2",
        ]
    )
    spark = (
        SparkSession.builder.master("local[8]")
        .appName("hw7-lakehouse-formats")
        .config("spark.driver.memory", "8g")
        .config("spark.jars.packages", packages)
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension,"
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", str(WAREHOUSE / "iceberg_catalog"))
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.hw7")

    source = (
        spark.read.parquet(SOURCE)
        .select(
            F.monotonically_increasing_id().cast("string").alias("trip_id"),
            F.unix_timestamp("tpep_pickup_datetime").alias("event_ts"),
            F.pmod(F.col("PULocationID"), F.lit(32)).alias("pickup_bucket"),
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
        .limit(2_000_000)
        .cache()
    )
    row_count = source.count()
    print(f"benchmark rows: {row_count}")

    results = []
    formats = ("delta", "iceberg", "hudi")
    for format_name in formats:
        format_root = WAREHOUSE / format_name
        if format_root.exists():
            shutil.rmtree(format_root)
        format_root.mkdir(parents=True)

        for fraction in FRACTIONS:
            path = format_root / f"write_{int(fraction * 100)}"
            frame = source.sample(False, fraction, seed=42).repartition(32)
            result = timed(
                f"{format_name}_write_{int(fraction * 100)}",
                lambda f=frame, p=path, fmt=format_name: (
                    write_table(f, fmt, p),
                    directory_size(storage_path(fmt, p)),
                )[1],
                runs=1,
            )
            results.append(result)

        full_path = format_root / "write_100"
        full = read_table(spark, format_name, full_path)
        results.append(
            timed(
                f"{format_name}_full_scan",
                lambda f=full: f.agg(F.sum("total_amount")).first()[0],
            )
        )
        results.append(
            timed(
                f"{format_name}_filtered_read",
                lambda f=full: f.filter(F.col("pickup_bucket") == 10).agg(
                    F.sum("total_amount")
                ).first()[0],
            )
        )

        concurrent_path = format_root / "concurrent"
        base = source.filter(F.col("pickup_bucket") < 2).limit(100_000).withColumn(
            "writer_id", F.lit("base")
        )
        write_table(base, format_name, concurrent_path)
        left = source.filter(F.col("pickup_bucket").between(2, 3)).limit(100_000)
        right = source.filter(F.col("pickup_bucket").between(4, 5)).limit(100_000)
        started = time.perf_counter()
        errors = concurrent_append(spark, format_name, concurrent_path, left, right)
        elapsed = time.perf_counter() - started
        final_count = read_table(spark, format_name, concurrent_path).count()
        concurrency = {
            "format": format_name,
            "duration_seconds": elapsed,
            "errors": errors,
            "final_count": final_count,
        }
        (RESULTS / f"{format_name}_concurrency.json").write_text(
            json.dumps(concurrency, indent=2)
        )

    with (RESULTS / "results.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=results[0].keys())
        writer.writeheader()
        writer.writerows(results)
    metadata = {
        "rows": row_count,
        "spark_version": spark.version,
        "java_home": os.environ.get("JAVA_HOME", ""),
        "formats": list(formats),
    }
    (RESULTS / "metadata.json").write_text(json.dumps(metadata, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
