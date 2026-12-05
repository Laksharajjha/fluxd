package broker

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

)

func tempBrokerPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "broker.log")
}

// TestBrokerPublishConsumeAck verifies the basic publish-consume-ack flow.
func TestBrokerPublishConsumeAck(t *testing.T) {
	path := tempBrokerPath(t)
	b, err := NewBroker(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer b.Close()

	msgID, err := b.Publish("orders", []byte("order-42"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if msgID == "" {
		t.Fatal("Publish returned empty msgID")
	}

	// Consume with a 10s lease.
	msg, ok := b.Consume("orders", 10*time.Second)
	if !ok || msg == nil {
		t.Fatal("Consume returned no message")
	}
	if msg.ID != msgID {
		t.Fatalf("Consume msgID = %s; want %s", msg.ID, msgID)
	}
	if !bytes.Equal(msg.Payload, []byte("order-42")) {
		t.Fatalf("Consume payload = %q; want %q", msg.Payload, "order-42")
	}
	if msg.Attempts != 1 {
		t.Fatalf("Consume attempts = %d; want 1", msg.Attempts)
	}

	// The message is now inflight; Consume again returns nothing.
	if _, ok := b.Consume("orders", 10*time.Second); ok {
		t.Fatal("Consume should return false while message is inflight")
	}

	// Ack removes it from inflight.
	if err := b.Ack("orders", msgID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if b.InflightCount("orders") != 0 {
		t.Fatal("Inflight count should be 0 after Ack")
	}
}
