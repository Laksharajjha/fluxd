// Package broker implements fluxd's durable message broker with visibility
// leases and a dead-letter queue (DLQ).
//
// Messages flow through three states:
//   * ready — waiting to be consumed (FIFO slice)
//   * inflight — delivered to a consumer but not yet acked (map with lease)
//   * dlq — dead letter queue, exhausted after 3 failed attempts
//
// Visibility leases
//
//   * Consume pops a message from ready, adds it to inflight with
//     LeaseUntil = now + visibilityTimeout, and returns it to the consumer.
//
//   * If the consumer acks before the lease expires, the message is removed
//     from inflight and an OpQueueAck record is appended to the WAL.
//
//   * If the lease expires before an ack (consumer crashed, network
//     partition), the background lease-reaper moves the message back to
//     ready (or to the DLQ after 3 attempts).  This guarantees at-least-once
//     delivery without blocking consumers on per-message acks.
//
//   * Nack immediately re-queues at the front of ready (incrementing
//     Attempts) or moves to DLQ if Attempts >= 3.
//
// Crash recovery
//
//   * Every Publish appends an OpQueuePub record to the WAL before the
//     message is visible in ready.
//
//   * Every Ack appends an OpQueueAck record to the WAL before the message
//     is removed from inflight.
//
//   * On restart, ApplyWALRecord replays all valid frames, rebuilding ready,
//     inflight, and DLQ state.  Messages that were inflight at crash time are
//     recovered with their lease; if the lease has already expired, the
//     reaper will re-queue them on the next tick.
//
// Concurrency
//
//   * Each Queue has its own sync.Mutex, so operations on different queues
//     never contend.
//
//   * The Broker-level mutex only guards the queues map.
//
//   * The WAL is shared across all queues; its internal mutex serializes
//     appends globally.  Lock ordering: broker.mu -> queue.mu -> wal.mu.
package broker

import (
	"sync"
	"sync/atomic"

	"github.com/Laksharajjha/fluxd/internal/wal"
)

// maxAttempts is the number of delivery attempts before a message is moved
// to the dead-letter queue.
const maxAttempts = 3

// Message is a single queue message.
type Message struct {
	ID         string
	Queue      string
	Payload    []byte
	Attempts   int
	LeaseUntil int64 // unix nanos; 0 = not leased (ready)
}

// Queue is one named queue with its own lock, ready FIFO, inflight map, and DLQ.
type Queue struct {
	mu      sync.Mutex
	ready   []*Message
	inflight map[string]*Message // msgID -> message
	dlq     []*Message
}

// Broker manages named queues backed by a shared WAL.
type Broker struct {
	mu      sync.Mutex
	queues  map[string]*Queue
	wal     *wal.WAL
	counter atomic.Uint64 // for unique message IDs

	// reaper controls the background lease-reaper goroutine.
	done   chan struct{}
	once   sync.Once
	closed bool
}
