package event

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Event is the canonical envelope for all messages on the bus.
// Producers marshal their domain struct into Payload.
// Consumers switch on Type, then json.Unmarshal Payload into their own type.
type Event struct {
	ID        string          `json:"id"`
	Source    string          `json:"source"`  // e.g. "telemetry-ingestor"
	Type      string          `json:"type"`    // e.g. "telemetry.reading"
	Timestamp time.Time       `json:"ts"`
	Payload   json.RawMessage `json:"payload"`
}

// New creates a new Event with a random ID and UTC timestamp.
func New(source, typ string, payload any) (Event, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return Event{}, err
	}
	return Event{
		ID:        newID(),
		Source:    source,
		Type:      typ,
		Timestamp: time.Now().UTC(),
		Payload:   json.RawMessage(b),
	}, nil
}

// Decode unmarshals the Payload into dst.
func (e Event) Decode(dst any) error {
	return json.Unmarshal(e.Payload, dst)
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
