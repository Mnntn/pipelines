# Homework 7: Lakehouse format comparison

The benchmark compares Delta Lake, Apache Iceberg, and Apache Hudi using two
million official NYC TLC Yellow Taxi rows reused from `hw5`.

```sh
uv sync
JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home \
  uv run python run_experiments.py
```

The first run downloads the Iceberg and Hudi Spark runtime bundles from Maven.
Generated tables, results, the local environment, and the report are excluded
from Git.

