package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"pipelines/hw3/internal/benchmark"
	"pipelines/hw3/internal/formats"
)

func main() {
	var (
		records = flag.Int64("records", 50_000_000, "number of deterministic records to generate")
		runs    = flag.Int("runs", 3, "number of read benchmark runs")
		dataDir = flag.String("data-dir", "data", "directory for generated datasets")
		results = flag.String("results", "results/results.csv", "result CSV path")
	)
	flag.Parse()

	if *records <= 0 || *runs <= 0 {
		log.Fatal("records and runs must be positive")
	}
	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatal(err)
	}

	allFormats := []formats.Format{formats.CSV{}, formats.Avro{}, formats.Parquet{}}
	var measurements []benchmark.Result
	for _, format := range allFormats {
		path := filepath.Join(*dataDir, "events"+format.Extension())
		fmt.Printf("writing %s (%d records)\n", format.Name(), *records)
		result, err := benchmark.Write(path, format, *records)
		if err != nil {
			log.Fatalf("%s write: %v", format.Name(), err)
		}
		measurements = append(measurements, result)
		fmt.Printf("  size=%d bytes duration=%s\n", result.FileSize, result.Duration)

		for run := 1; run <= *runs; run++ {
			for _, operation := range []string{"full_scan", "selection", "aggregation"} {
				fmt.Printf("reading %s operation=%s run=%d\n", format.Name(), operation, run)
				result, err := benchmark.Read(path, format, operation, run)
				if err != nil {
					log.Fatalf("%s %s: %v", format.Name(), operation, err)
				}
				measurements = append(measurements, result)
			}
		}
	}
	if err := benchmark.Save(*results, measurements); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("results written to %s\n", *results)
}
