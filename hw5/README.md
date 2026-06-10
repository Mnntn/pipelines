# Homework 5: Spark optimization experiments

The experiments use official NYC TLC Yellow Taxi trip records for January to
March 2024 and the taxi zone lookup table.

## Setup

```sh
uv sync
mkdir -p data results
```

Download the three monthly Parquet files and `taxi_zone_lookup.csv` from:

- https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv

## Run

Spark 4 requires a supported Java version. The experiments were run with
Temurin Java 21:

```sh
JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home \
  uv run python run_experiments.py
```

Generated data and results are excluded from Git.

