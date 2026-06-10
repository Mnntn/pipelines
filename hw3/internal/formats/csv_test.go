package formats

import (
	"bytes"
	"io"
	"testing"

	"pipelines/hw3/internal/dataset"
)

func TestCSVRoundTrip(t *testing.T) {
	var buffer bytes.Buffer
	format := CSV{}
	writer, err := format.NewWriter(&buffer)
	if err != nil {
		t.Fatal(err)
	}
	want := dataset.EventAt(12)
	if err := writer.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := format.NewReader(bytes.NewReader(buffer.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	got, err := reader.Read()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("round trip mismatch:\n got: %#v\nwant: %#v", got, want)
	}
	if _, err := reader.Read(); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
}
