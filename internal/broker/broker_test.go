package broker

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Laksharajjha/fluxd/internal/codec"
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

// TestBrokerLeaseTimeoutRedelivery verifies that an unacked message is
// re-queued after its visibility lease expires.
func TestBrokerLeaseTimeoutRedelivery(t *testing.T) {
	path := tempBrokerPath(t)
	b, err := NewBroker(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer b.Close()

	// Start the reaper with a very short interval so it fires quickly.
	b.StartReaper(5 * time.Millisecond)

	msgID, err := b.Publish("orders", []byte("lease-test"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Consume with a very short lease (10ms).
	msg, ok := b.Consume("orders", 10*time.Millisecond)
	if !ok || msg == nil {
		t.Fatal("Consume returned no message")
	}
	if msg.ID != msgID {
		t.Fatalf("Consume msgID = %s; want %s", msg.ID, msgID)
	}

	// Wait for the lease to expire and the reaper to re-queue.
	time.Sleep(100 * time.Millisecond)

	// The message should be back in ready. Consume increments attempts to 2.
	msg2, ok := b.Consume("orders", 10*time.Second)
	if !ok || msg2 == nil {
		t.Fatal("Consume after lease expiry should return the re-queued message")
	}
	if msg2.ID != msgID {
		t.Fatalf("Redelivered msgID = %s; want %s", msg2.ID, msgID)
	}
	if msg2.Attempts != 2 {
		t.Fatalf("Redelivered attempts = %d; want 2", msg2.Attempts)
	}

	if err := b.Ack("orders", msgID); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestBrokerNackDLQ verifies that Nack re-queues at front when attempts < 3
// and moves to DLQ after 3 attempts.
func TestBrokerNackDLQ(t *testing.T) {
	path := tempBrokerPath(t)
	b, err := NewBroker(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer b.Close()

	msgID, err := b.Publish("orders", []byte("nack-test"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Consume to move the message into inflight (attempts becomes 1).
	msg, ok := b.Consume("orders", 10*time.Second)
	if !ok || msg == nil || msg.ID != msgID {
		t.Fatalf("Consume before Nack: got %+v, ok=%v", msg, ok)
	}
	if msg.Attempts != 1 {
		t.Fatalf("Consume attempts = %d; want 1", msg.Attempts)
	}

	// Nack #1: re-queued at front, attempts stays 1 (Consume already counted).
	if err := b.Nack("orders", msgID); err != nil {
		t.Fatalf("Nack #1: %v", err)
	}
	msg, ok = b.Consume("orders", 10*time.Second)
	if !ok || msg.ID != msgID || msg.Attempts != 2 {
		t.Fatalf("After Nack #1: got %+v, ok=%v; want attempts=2", msg, ok)
	}

	// Nack #2: re-queued at front, attempts stays 2.
	if err := b.Nack("orders", msgID); err != nil {
		t.Fatalf("Nack #2: %v", err)
	}
	msg, ok = b.Consume("orders", 10*time.Second)
	if !ok || msg.ID != msgID || msg.Attempts != 3 {
		t.Fatalf("After Nack #2: got %+v, ok=%v; want attempts=3", msg, ok)
	}

	// Nack #3: attempts=3, moves to DLQ.
	if err := b.Nack("orders", msgID); err != nil {
		t.Fatalf("Nack #3: %v", err)
	}
	if _, ok := b.Consume("orders", 10*time.Second); ok {
		t.Fatal("Consume should return false after message moved to DLQ")
	}

	dlq := b.DLQ("orders")
	if len(dlq) != 1 || dlq[0].ID != msgID {
		t.Fatalf("DLQ = %v; want [msgID]", dlq)
	}
	if b.DLQCount("orders") != 1 {
		t.Fatalf("DLQCount = %d; want 1", b.DLQCount("orders"))
	}
}

// TestBrokerWALRecovery persists messages, closes broker, reopens, and
// verifies all messages are recovered.
func TestBrokerWALRecovery(t *testing.T) {
	path := tempBrokerPath(t)

	const n = 100

	b1, err := NewBroker(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	var msgIDs []string
	for i := 0; i < n; i++ {
		id, err := b1.Publish("orders", []byte(fmt.Sprintf("msg-%d", i)))
		if err != nil {
			b1.Close()
			t.Fatalf("Publish %d: %v", i, err)
		}
		msgIDs = append(msgIDs, id)
	}
	if err := b1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen: WAL recovery should restore all ready messages.
	b2, err := NewBroker(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen NewBroker: %v", err)
	}
	defer b2.Close()

	if b2.QueueDepth("orders") != n {
		t.Fatalf("recovered QueueDepth = %d; want %d", b2.QueueDepth("orders"), n)
	}

	// Consume all and verify order.
	for i := 0; i < n; i++ {
		msg, ok := b2.Consume("orders", 10*time.Second)
		if !ok || msg == nil {
			t.Fatalf("Consume %d returned no message", i)
		}
		if string(msg.Payload) != fmt.Sprintf("msg-%d", i) {
			t.Fatalf("Consume %d payload = %q; want %q", i, msg.Payload, fmt.Sprintf("msg-%d", i))
		}
		if err := b2.Ack("orders", msg.ID); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
}

// TestBrokerConcurrentPublishConsume runs concurrent producers and consumers
// with -race, verifying no data loss or corruption.
func TestBrokerConcurrentPublishConsume(t *testing.T) {
	path := tempBrokerPath(t)
	b, err := NewBroker(path, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}

	const (
		producers = 16
		consumers = 16
		perProd   = 500
	)

	var wg sync.WaitGroup
	var published atomic.Int32
	var errCount atomic.Int32

	// Producers.
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perProd; i++ {
				payload := []byte(fmt.Sprintf("p%d-%d", p, i))
				if _, err := b.Publish("orders", payload); err != nil {
					errCount.Add(1)
					return
				}
				published.Add(1)
			}
		}(p)
	}

	// Consumers.
	var consumed atomic.Int32
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				msg, ok := b.Consume("orders", 100*time.Millisecond)
				if !ok || msg == nil {
					return
				}
				if err := b.Ack("orders", msg.ID); err != nil {
					errCount.Add(1)
					return
				}
				consumed.Add(1)
			}
		}()
	}

	wg.Wait()
	// Give consumers a moment to drain remaining messages.
	time.Sleep(100 * time.Millisecond)

	// Drain any remaining.
	for {
		msg, ok := b.Consume("orders", 10*time.Millisecond)
		if !ok || msg == nil {
			break
		}
		b.Ack("orders", msg.ID)
		consumed.Add(1)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if errCount.Load() != 0 {
		t.Fatalf("%d errors during concurrent operations", errCount.Load())
	}
	if published.Load() != int32(producers*perProd) {
		t.Fatalf("published = %d; want %d", published.Load(), producers*perProd)
	}
	if consumed.Load() != int32(producers*perProd) {
		t.Fatalf("consumed = %d; want %d", consumed.Load(), producers*perProd)
	}
}

// TestBrokerCodecIntegration verifies that OpQueuePub/OpQueueAck records
// encode/decode correctly through the codec layer.
func TestBrokerCodecIntegration(t *testing.T) {
	// OpQueuePub round-trip.
	pubRec := codec.Record{
		OpType:  codec.OpQueuePub,
		Payload: encodeQueuePubPayload("orders", []byte("hello")),
	}
	encoded := codec.Encode(pubRec)
	decoded, err := codec.Decode(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if decoded.OpType != codec.OpQueuePub {
		t.Fatalf("OpType = %#x; want %#x", decoded.OpType, codec.OpQueuePub)
	}
	queue, payload, ok := decodeQueuePubPayload(decoded.Payload)
	if !ok || queue != "orders" || !bytes.Equal(payload, []byte("hello")) {
		t.Fatalf("decodeQueuePubPayload = %q, %q, %v; want orders, hello, true", queue, payload, ok)
	}

	// OpQueueAck round-trip.
	ackRec := codec.Record{
		OpType:  codec.OpQueueAck,
		Payload: encodeQueueAckPayload("orders", "msg-abc"),
	}
	encoded = codec.Encode(ackRec)
	decoded, err = codec.Decode(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	q, id, ok := decodeQueueAckPayload(decoded.Payload)
	if !ok || q != "orders" || id != "msg-abc" {
		t.Fatalf("decodeQueueAckPayload = %q, %q, %v; want orders, msg-abc, true", q, id, ok)
	}
}
