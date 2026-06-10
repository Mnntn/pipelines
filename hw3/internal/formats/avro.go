package formats

import (
	"io"

	"github.com/hamba/avro/v2/ocf"

	"pipelines/hw3/internal/dataset"
)

const eventSchema = `{
  "type": "record",
  "name": "Event",
  "namespace": "pipelines.hw3",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "user_id", "type": "long"},
    {"name": "timestamp", "type": "long"},
    {"name": "event_type", "type": "string"},
    {"name": "country", "type": "string"},
    {"name": "value", "type": "double"},
    {"name": "payload", "type": "string"}
  ]
}`

type Avro struct{}

func (Avro) Name() string      { return "avro" }
func (Avro) Extension() string { return ".avro" }

func (Avro) NewWriter(dst io.Writer) (Writer, error) {
	encoder, err := ocf.NewEncoder(
		eventSchema,
		dst,
		ocf.WithCodec(ocf.ZStandard),
		ocf.WithBlockSize(8*1024*1024),
	)
	if err != nil {
		return nil, err
	}
	return &avroWriter{encoder: encoder}, nil
}

func (Avro) NewReader(src ReadAtReader) (Reader, error) {
	decoder, err := ocf.NewDecoder(src)
	if err != nil {
		return nil, err
	}
	return &avroReader{decoder: decoder}, nil
}

type avroWriter struct{ encoder *ocf.Encoder }

func (w *avroWriter) Write(event dataset.Event) error { return w.encoder.Encode(event) }
func (w *avroWriter) Close() error                    { return w.encoder.Close() }

type avroReader struct{ decoder *ocf.Decoder }

func (r *avroReader) Read() (dataset.Event, error) {
	if !r.decoder.HasNext() {
		if err := r.decoder.Error(); err != nil {
			return dataset.Event{}, err
		}
		return dataset.Event{}, io.EOF
	}
	var event dataset.Event
	if err := r.decoder.Decode(&event); err != nil {
		return dataset.Event{}, err
	}
	return event, nil
}

func (r *avroReader) Close() error { return r.decoder.Error() }
