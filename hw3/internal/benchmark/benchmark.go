package benchmark

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"pipelines/hw3/internal/dataset"
	"pipelines/hw3/internal/formats"
)

type Result struct {
	Format       string
	Operation    string
	Run          int
	Duration     time.Duration
	FileSize     int64
	Records      int64
	ThroughputMB float64
	Checksum     float64
}

func Write(path string, format formats.Format, records int64) (Result, error) {
	start := time.Now()
	file, err := os.Create(path)
	if err != nil {
		return Result{}, err
	}
	writer, err := format.NewWriter(file)
	if err != nil {
		file.Close()
		return Result{}, err
	}

	for i := int64(0); i < records; i++ {
		if err := writer.Write(dataset.EventAt(i)); err != nil {
			file.Close()
			return Result{}, fmt.Errorf("write record %d: %w", i, err)
		}
	}
	if err := writer.Close(); err != nil {
		file.Close()
		return Result{}, err
	}
	if err := file.Close(); err != nil {
		return Result{}, err
	}
	duration := time.Since(start)
	info, err := os.Stat(path)
	if err != nil {
		return Result{}, err
	}
	return result(format.Name(), "write", duration, info.Size(), records, 0), nil
}

func Read(path string, format formats.Format, operation string, run int) (Result, error) {
	file, err := os.Open(path)
	if err != nil {
		return Result{}, err
	}
	reader, err := format.NewReader(file)
	if err != nil {
		file.Close()
		return Result{}, err
	}

	start := time.Now()
	var matched int64
	var checksum float64
	for {
		event, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			file.Close()
			return Result{}, err
		}
		switch operation {
		case "full_scan":
			matched++
			checksum += float64(event.ID)
		case "selection":
			if event.Country == "RU" && event.EventType == "purchase" {
				matched++
				checksum += event.Value
			}
		case "aggregation":
			matched++
			checksum += event.Value
		default:
			return Result{}, fmt.Errorf("unknown operation %q", operation)
		}
	}
	duration := time.Since(start)
	if err := reader.Close(); err != nil {
		file.Close()
		return Result{}, err
	}
	if err := file.Close(); err != nil {
		return Result{}, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return Result{}, err
	}
	res := result(format.Name(), operation, duration, info.Size(), matched, checksum)
	res.Run = run
	return res, nil
}

func Save(path string, results []Result) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()

	w := csv.NewWriter(file)
	if err := w.Write([]string{"format", "operation", "run", "duration_ms", "file_size_bytes", "records", "throughput_mb_s", "checksum"}); err != nil {
		return err
	}
	for _, r := range results {
		row := []string{
			r.Format,
			r.Operation,
			strconv.Itoa(r.Run),
			strconv.FormatFloat(float64(r.Duration.Microseconds())/1000, 'f', 3, 64),
			strconv.FormatInt(r.FileSize, 10),
			strconv.FormatInt(r.Records, 10),
			strconv.FormatFloat(r.ThroughputMB, 'f', 3, 64),
			strconv.FormatFloat(r.Checksum, 'f', 3, 64),
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func result(format, operation string, duration time.Duration, size, records int64, checksum float64) Result {
	throughput := float64(size) / 1024 / 1024 / duration.Seconds()
	return Result{
		Format:       format,
		Operation:    operation,
		Duration:     duration,
		FileSize:     size,
		Records:      records,
		ThroughputMB: throughput,
		Checksum:     checksum,
	}
}
