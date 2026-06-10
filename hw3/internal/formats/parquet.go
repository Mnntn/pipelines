package formats

import (
	"io"

	parquet "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"

	"pipelines/hw3/internal/dataset"
)

const parquetBatchSize = 1024

type Parquet struct{}

func (Parquet) Name() string      { return "parquet" }
func (Parquet) Extension() string { return ".parquet" }

func (Parquet) NewWriter(dst io.Writer) (Writer, error) {
	return &parquetWriter{
		writer: parquet.NewGenericWriter[dataset.Event](
			dst,
			parquet.Compression(&zstd.Codec{Level: zstd.SpeedDefault}),
		),
		buffer: make([]dataset.Event, 0, parquetBatchSize),
	}, nil
}

func (Parquet) NewReader(src ReadAtReader) (Reader, error) {
	return &parquetReader{
		reader: parquet.NewGenericReader[dataset.Event](src),
		buffer: make([]dataset.Event, parquetBatchSize),
	}, nil
}

type parquetWriter struct {
	writer *parquet.GenericWriter[dataset.Event]
	buffer []dataset.Event
}

func (w *parquetWriter) Write(event dataset.Event) error {
	w.buffer = append(w.buffer, event)
	if len(w.buffer) < cap(w.buffer) {
		return nil
	}
	return w.flush()
}

func (w *parquetWriter) Close() error {
	if err := w.flush(); err != nil {
		return err
	}
	return w.writer.Close()
}

func (w *parquetWriter) flush() error {
	if len(w.buffer) == 0 {
		return nil
	}
	_, err := w.writer.Write(w.buffer)
	w.buffer = w.buffer[:0]
	return err
}

type parquetReader struct {
	reader *parquet.GenericReader[dataset.Event]
	buffer []dataset.Event
	index  int
	count  int
	err    error
}

func (r *parquetReader) Read() (dataset.Event, error) {
	if r.index < r.count {
		event := r.buffer[r.index]
		r.index++
		return event, nil
	}
	if r.err != nil {
		return dataset.Event{}, r.err
	}

	r.count, r.err = r.reader.Read(r.buffer)
	r.index = 0
	if r.count == 0 {
		return dataset.Event{}, r.err
	}
	event := r.buffer[r.index]
	r.index++
	return event, nil
}

func (r *parquetReader) Close() error { return r.reader.Close() }
