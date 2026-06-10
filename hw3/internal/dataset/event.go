package dataset

import (
	"fmt"
	"strings"
	"time"
)

type Event struct {
	ID        int64   `avro:"id" parquet:"id"`
	UserID    int64   `avro:"user_id" parquet:"user_id"`
	Timestamp int64   `avro:"timestamp" parquet:"timestamp"`
	EventType string  `avro:"event_type" parquet:"event_type,dict"`
	Country   string  `avro:"country" parquet:"country,dict"`
	Value     float64 `avro:"value" parquet:"value"`
	Payload   string  `avro:"payload" parquet:"payload"`
}

var (
	eventTypes = [...]string{"view", "click", "purchase", "logout"}
	countries  = [...]string{"RU", "US", "DE", "CN", "BR"}
	payload    = strings.Repeat("benchmark-payload-", 8)
)

// EventAt returns deterministic data so every format receives identical records.
func EventAt(index int64) Event {
	return Event{
		ID:        index + 1,
		UserID:    (index*48271)%1_000_000 + 1,
		Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix() + index%31_536_000,
		EventType: eventTypes[index%int64(len(eventTypes))],
		Country:   countries[(index*7)%int64(len(countries))],
		Value:     float64((index*7919)%100_000) / 100,
		Payload:   fmt.Sprintf("%s%016x", payload, index),
	}
}
