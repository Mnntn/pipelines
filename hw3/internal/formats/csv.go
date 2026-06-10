package formats

import (
	"encoding/csv"
	"fmt"
	"io"
	"strconv"

	"pipelines/hw3/internal/dataset"
)

type CSV struct{}

func (CSV) Name() string      { return "csv" }
func (CSV) Extension() string { return ".csv" }

func (CSV) NewWriter(dst io.Writer) (Writer, error) {
	w := csv.NewWriter(dst)
	if err := w.Write([]string{"id", "user_id", "timestamp", "event_type", "country", "value", "payload"}); err != nil {
		return nil, err
	}
	return &csvWriter{writer: w}, nil
}

func (CSV) NewReader(src ReadAtReader) (Reader, error) {
	r := csv.NewReader(src)
	if _, err := r.Read(); err != nil {
		return nil, fmt.Errorf("read CSV header: %w", err)
	}
	return &csvReader{reader: r}, nil
}

type csvWriter struct{ writer *csv.Writer }

func (w *csvWriter) Write(event dataset.Event) error {
	return w.writer.Write([]string{
		strconv.FormatInt(event.ID, 10),
		strconv.FormatInt(event.UserID, 10),
		strconv.FormatInt(event.Timestamp, 10),
		event.EventType,
		event.Country,
		strconv.FormatFloat(event.Value, 'f', 2, 64),
		event.Payload,
	})
}

func (w *csvWriter) Close() error {
	w.writer.Flush()
	return w.writer.Error()
}

type csvReader struct{ reader *csv.Reader }

func (r *csvReader) Read() (dataset.Event, error) {
	row, err := r.reader.Read()
	if err != nil {
		return dataset.Event{}, err
	}
	if len(row) != 7 {
		return dataset.Event{}, fmt.Errorf("unexpected CSV column count: %d", len(row))
	}

	event := dataset.Event{EventType: row[3], Country: row[4], Payload: row[6]}
	if event.ID, err = strconv.ParseInt(row[0], 10, 64); err != nil {
		return dataset.Event{}, err
	}
	if event.UserID, err = strconv.ParseInt(row[1], 10, 64); err != nil {
		return dataset.Event{}, err
	}
	if event.Timestamp, err = strconv.ParseInt(row[2], 10, 64); err != nil {
		return dataset.Event{}, err
	}
	if event.Value, err = strconv.ParseFloat(row[5], 64); err != nil {
		return dataset.Event{}, err
	}
	return event, nil
}

func (r *csvReader) Close() error { return nil }
