package formats

import (
	"bytes"
	"io"
	"testing"

	"pipelines/hw3/internal/dataset"
)

func TestBinaryFormatsRoundTrip(t *testing.T) {
	for _, format := range []Format{Avro{}, Parquet{}} {
		t.Run(format.Name(), func(t *testing.T) {
			var buffer bytes.Buffer
			writer, err := format.NewWriter(&buffer)
			if err != nil {
				t.Fatal(err)
			}
			want := []dataset.Event{dataset.EventAt(12), dataset.EventAt(13)}
			for _, event := range want {
				if err := writer.Write(event); err != nil {
					t.Fatal(err)
				}
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}

			reader, err := format.NewReader(bytes.NewReader(buffer.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			for i, expected := range want {
				got, err := reader.Read()
				if err != nil {
					t.Fatal(err)
				}
				if got != expected {
					t.Fatalf("record %d mismatch:\n got: %#v\nwant: %#v", i, got, expected)
				}
			}
			if _, err := reader.Read(); err != io.EOF {
				t.Fatalf("expected EOF, got %v", err)
			}
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
