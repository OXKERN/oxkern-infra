package event_test

import (
	"testing"

	"github.com/OXKERN/oxkern-infra/internal/event"
)

func TestNew_populatesAllFields(t *testing.T) {
	type payload struct {
		Value int `json:"value"`
	}
	ev, err := event.New("test-source", "test.type", payload{Value: 42})
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID == "" {
		t.Error("ID must not be empty")
	}
	if ev.Source != "test-source" {
		t.Errorf("Source: got %q, want %q", ev.Source, "test-source")
	}
	if ev.Type != "test.type" {
		t.Errorf("Type: got %q, want %q", ev.Type, "test.type")
	}
	if ev.Timestamp.IsZero() {
		t.Error("Timestamp must not be zero")
	}
	if len(ev.Payload) == 0 {
		t.Error("Payload must not be empty")
	}
}

func TestNew_decodeRoundtrip(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}
	ev, err := event.New("src", "type", payload{Name: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	var got payload
	if err := ev.Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "hello" {
		t.Fatalf("Decode: got %q, want %q", got.Name, "hello")
	}
}

func TestNew_idsAreUnique(t *testing.T) {
	ev1, _ := event.New("s", "t", nil)
	ev2, _ := event.New("s", "t", nil)
	if ev1.ID == ev2.ID {
		t.Errorf("expected unique IDs, both got %q", ev1.ID)
	}
}
