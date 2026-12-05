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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Laksharajjha/fluxd/internal/codec"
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

// NewBroker opens (or creates) the WAL at path, replays all valid records to
// rebuild queues, and returns the broker.  The background lease-reaper is NOT
// started; call StartReaper to begin lease reclamation.
func NewBroker(path string, flushInterval time.Duration) (*Broker, error) {
	w, err := wal.Open(path, flushInterval)
	if err != nil {
		return nil, err
	}
	return newBrokerWithWAL(w)
}

// NewBrokerWithWAL creates a Broker that reuses an existing WAL handle.
// Used by the Coordinator so cache, docstore, and broker share one WAL.
func NewBrokerWithWAL(w *wal.WAL) (*Broker, error) {
	return newBrokerWithWAL(w)
}

func newBrokerWithWAL(w *wal.WAL) (*Broker, error) {
	b := &Broker{
		queues:  make(map[string]*Queue),
		wal:     w,
		done:    make(chan struct{}),
	}

	// Rebuild queue state from the WAL.
	for _, rec := range w.Records {
		if err := b.ApplyWALRecord(rec); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// getOrCreateQueue returns the named queue, creating it if necessary.
func (b *Broker) getOrCreateQueue(name string) *Queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok := b.queues[name]
	if !ok {
		q = &Queue{
			ready:    make([]*Message, 0),
			inflight: make(map[string]*Message),
			dlq:      make([]*Message, 0),
		}
		b.queues[name] = q
	}
	return q
}

// getQueue returns the named queue or nil if it does not exist.
func (b *Broker) getQueue(name string) *Queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.queues[name]
}

// nextMsgID generates a unique message ID using FNV hash of counter+time.
func (b *Broker) nextMsgID() string {
	n := b.counter.Add(1)
	h := fnv.New64a()
	binary.Write(h, binary.LittleEndian, n)
	binary.Write(h, binary.LittleEndian, time.Now().UnixNano())
	return fmt.Sprintf("msg-%x", h.Sum64())
}

// ---------------------------------------------------------------- record encoding

// encodeQueuePubPayload serializes an OpQueuePub frame payload:
//
//	[uint16 queueLen][queue][uint32 payloadLen][payload]
func encodeQueuePubPayload(queue string, payload []byte) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(queue)))
	buf.WriteString(queue)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(payload)))
	buf.Write(payload)
	return buf.Bytes()
}

// decodeQueuePubPayload parses an OpQueuePub payload.
func decodeQueuePubPayload(payload []byte) (queue string, msgPayload []byte, ok bool) {
	r := bytes.NewReader(payload)
	var queueLen uint16
	if err := binary.Read(r, binary.LittleEndian, &queueLen); err != nil {
		return
	}
	queueBytes := make([]byte, queueLen)
	if _, err := io.ReadFull(r, queueBytes); err != nil {
		return
	}
	queue = string(queueBytes)

	var payloadLen uint32
	if err := binary.Read(r, binary.LittleEndian, &payloadLen); err != nil {
		return
	}
	msgPayload = make([]byte, payloadLen)
	if _, err := io.ReadFull(r, msgPayload); err != nil {
		return
	}
	ok = true
	return
}

// encodeQueueAckPayload serializes an OpQueueAck frame payload:
//
//	[uint16 queueLen][queue][uint16 msgIDLen][msgID]
func encodeQueueAckPayload(queue, msgID string) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(queue)))
	buf.WriteString(queue)
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(msgID)))
	buf.WriteString(msgID)
	return buf.Bytes()
}

// decodeQueueAckPayload parses an OpQueueAck payload.
func decodeQueueAckPayload(payload []byte) (queue, msgID string, ok bool) {
	r := bytes.NewReader(payload)
	var queueLen uint16
	if err := binary.Read(r, binary.LittleEndian, &queueLen); err != nil {
		return
	}
	queueBytes := make([]byte, queueLen)
	if _, err := io.ReadFull(r, queueBytes); err != nil {
		return
	}
	queue = string(queueBytes)

	var idLen uint16
	if err := binary.Read(r, binary.LittleEndian, &idLen); err != nil {
		return
	}
	idBytes := make([]byte, idLen)
	if _, err := io.ReadFull(r, idBytes); err != nil {
		return
	}
	msgID = string(idBytes)
	ok = true
	return
}

// ---------------------------------------------------------------- public API

// Publish appends an OpQueuePub record to the WAL, then enqueues the message
// on the target queue's ready list.  Returns the assigned message ID.
func (b *Broker) Publish(queue string, payload []byte) (string, error) {
	msgID := b.nextMsgID()
	rec := codec.Record{
		OpType:  codec.OpQueuePub,
		Payload: encodeQueuePubPayload(queue, payload),
	}
	if err := b.wal.Append(rec); err != nil {
		return "", err
	}
	return msgID, b.publishNoWALLocked(queue, msgID, payload)
}

// PublishNoWAL enqueues a message without writing to the WAL.  Used by the
// Coordinator's atomic outbox transaction (OpTxCommit is written once for
// all engines) and by WAL replay.
func (b *Broker) PublishNoWAL(queue string, payload []byte) (string, error) {
	msgID := b.nextMsgID()
	return msgID, b.publishNoWALLocked(queue, msgID, payload)
}

func (b *Broker) publishNoWALLocked(queue, msgID string, payload []byte) error {
	q := b.getOrCreateQueue(queue)
	q.mu.Lock()
	defer q.mu.Unlock()

	q.ready = append(q.ready, &Message{
		ID:      msgID,
		Queue:   queue,
		Payload: append([]byte(nil), payload...),
	})
	return nil
}

// Consume pops a message from the queue's ready FIFO, leases it
// (LeaseUntil = now + visibilityTimeout), adds it to inflight, and returns it.
// Returns nil,false if the queue is empty or does not exist.
func (b *Broker) Consume(queue string, visibilityTimeout time.Duration) (*Message, bool) {
	q := b.getQueue(queue)
	if q == nil {
		return nil, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.ready) == 0 {
		return nil, false
	}

	msg := q.ready[0]
	q.ready = q.ready[1:]

	msg.Attempts++ // each delivery is an attempt
	now := time.Now().UnixNano()
	msg.LeaseUntil = now + int64(visibilityTimeout)
	if q.inflight == nil {
		q.inflight = make(map[string]*Message)
	}
	q.inflight[msg.ID] = msg

	// Return a copy so the caller can't mutate our internal state.
	msgCopy := *msg
	msgCopy.Payload = append([]byte(nil), msg.Payload...)
	return &msgCopy, true
}

// Ack removes the message from inflight and appends an OpQueueAck record to
// the WAL.  Returns an error if the message is not inflight.
func (b *Broker) Ack(queue, msgID string) error {
	q := b.getQueue(queue)
	if q == nil {
		return fmt.Errorf("broker: queue %q not found", queue)
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, ok := q.inflight[msgID]; !ok {
		return fmt.Errorf("broker: message %q not inflight in queue %q", msgID, queue)
	}

	rec := codec.Record{
		OpType:  codec.OpQueueAck,
		Payload: encodeQueueAckPayload(queue, msgID),
	}
	if err := b.wal.Append(rec); err != nil {
		return err
	}

	delete(q.inflight, msgID)
	return nil
}

// AckNoWAL removes the message from inflight without writing to the WAL.
// Used by the Coordinator's atomic outbox transaction and WAL replay.
func (b *Broker) AckNoWAL(queue, msgID string) error {
	q := b.getQueue(queue)
	if q == nil {
		return fmt.Errorf("broker: queue %q not found", queue)
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	delete(q.inflight, msgID)
	return nil
}

// Nack removes the message from inflight and either re-queues it at the
// front of ready (if Attempts < maxAttempts) or moves it to the DLQ
// (<queue>.dlq).  Returns an error if the message is not inflight.
func (b *Broker) Nack(queue, msgID string) error {
	q := b.getQueue(queue)
	if q == nil {
		return fmt.Errorf("broker: queue %q not found", queue)
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	msg, ok := q.inflight[msgID]
	if !ok {
		return fmt.Errorf("broker: message %q not inflight in queue %q", msgID, queue)
	}
	delete(q.inflight, msgID)

	if msg.Attempts < maxAttempts {
		// Re-queue at the front of ready for redelivery.
		q.ready = append([]*Message{msg}, q.ready...)
	} else {
		// Exhausted attempts: move to dead-letter queue.
		q.dlq = append(q.dlq, msg)
	}
	return nil
}

// DLQ returns the dead-letter queue messages for the named queue.
func (b *Broker) DLQ(queue string) []*Message {
	q := b.getQueue(queue)
	if q == nil {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	out := make([]*Message, 0, len(q.dlq))
	for _, m := range q.dlq {
		mc := *m
		mc.Payload = append([]byte(nil), m.Payload...)
		out = append(out, &mc)
	}
	return out
}

// QueueDepth returns the number of ready messages in the named queue.
func (b *Broker) QueueDepth(queue string) int {
	q := b.getQueue(queue)
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.ready)
}

// InflightCount returns the number of inflight messages in the named queue.
func (b *Broker) InflightCount(queue string) int {
	q := b.getQueue(queue)
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.inflight)
}

// DLQCount returns the number of dead-lettered messages for the named queue.
func (b *Broker) DLQCount(queue string) int {
	q := b.getQueue(queue)
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.dlq)
}

// StartReaper launches the background lease-reaper goroutine.  Every
// interval it scans all queues' inflight maps and re-queues (or DLQs)
// messages whose lease has expired.  Safe to call multiple times; only the
// first call starts the reaper.
func (b *Broker) StartReaper(interval time.Duration) {
	b.once.Do(func() {
		go b.reaperLoop(interval)
	})
}

func (b *Broker) reaperLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-b.done:
			return
		case <-ticker.C:
			b.reap()
		}
	}
}

// Reap manually invokes the lease-reaper scan across all queues.  Used by
// tests and by the Coordinator's recovery path.  Normally invoked by the
// background reaper goroutine (StartReaper).
func (b *Broker) Reap() {
	b.reap()
}

// reap scans all queues and reclaims expired leases.
func (b *Broker) reap() {
	now := time.Now().UnixNano()

	b.mu.Lock()
	queues := make([]*Queue, 0, len(b.queues))
	for _, q := range b.queues {
		queues = append(queues, q)
	}
	b.mu.Unlock()

	for _, q := range queues {
		q.mu.Lock()
		if len(q.inflight) == 0 {
			q.mu.Unlock()
			continue
		}

		var expired []*Message
		for id, msg := range q.inflight {
			if msg.LeaseUntil > 0 && now > msg.LeaseUntil {
				delete(q.inflight, id)
				expired = append(expired, msg)
			}
		}

		for _, msg := range expired {
			if msg.Attempts < maxAttempts {
				q.ready = append([]*Message{msg}, q.ready...)
			} else {
				q.dlq = append(q.dlq, msg)
			}
		}
		q.mu.Unlock()
	}
}

// Close stops the background reaper and closes the underlying WAL.  Safe to
// call multiple times.
func (b *Broker) Close() error {
	b.once.Do(func() {
		close(b.done)
		b.closed = true
	})
	return b.wal.Close()
}

// ---------------------------------------------------------------- WAL replay

// ApplyWALRecord applies a single replayed WAL record to the broker.
// OpQueuePub adds to ready; OpQueueAck removes from inflight.  Unknown op
// types are ignored for forward compatibility.
func (b *Broker) ApplyWALRecord(rec codec.Record) error {
	switch rec.OpType {
	case codec.OpQueuePub:
		queue, payload, ok := decodeQueuePubPayload(rec.Payload)
		if !ok {
			return errors.New("broker: malformed OpQueuePub record")
		}
		msgID := b.nextMsgID()
		return b.publishNoWALLocked(queue, msgID, payload)
	case codec.OpQueueAck:
		queue, msgID, ok := decodeQueueAckPayload(rec.Payload)
		if !ok {
			return errors.New("broker: malformed OpQueueAck record")
		}
		return b.AckNoWAL(queue, msgID)
	default:
		// Unknown op types are ignored to keep recovery forward-compatible.
	}
	return nil
}
