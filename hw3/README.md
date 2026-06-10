# Homework 3: data format benchmark

The program generates identical deterministic event records and compares CSV,
Avro, and Parquet by:

- output file size;
- write time;
- full scan time;
- filtered selection time;
- aggregation time.

Generated datasets, benchmark results, and the Typst report are intentionally
excluded from Git.

## Quick check

Run a small benchmark before the full experiment:

```sh
go run ./cmd/hw3bench -records 100000 -runs 1
```

## Full experiment

The default record count is intended to produce roughly 10 GB of uncompressed
CSV data. Check the resulting CSV size and adjust `-records` if necessary:

```sh
go run ./cmd/hw3bench -records 50000000 -runs 5
```

Results are written to `results/results.csv`. Datasets are written to `data/`.
The program streams generated records and does not keep the full dataset in
memory.

## Report

The local report source is `report/main.typ`. Build it with:

```sh
typst compile report/main.typ report/report.pdf
```

