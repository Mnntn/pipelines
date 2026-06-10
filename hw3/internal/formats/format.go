package formats

import (
	"io"

	"pipelines/hw3/internal/dataset"
)

type Writer interface {
	Write(dataset.Event) error
	Close() error
}

type Reader interface {
	Read() (dataset.Event, error)
	Close() error
}

type ReadAtReader interface {
	io.Reader
	io.ReaderAt
}

type Format interface {
	Name() string
	Extension() string
	NewWriter(io.Writer) (Writer, error)
	NewReader(ReadAtReader) (Reader, error)
}
