// Package tx implements fluxd's unified transaction coordinator and atomic
// outbox pattern.
//
// The Coordinator wires together the WAL, ShardedCache, DocStore, and Broker
// so that a single logical transaction (e.g. outbox: write a document,
// invalidate a cache key, and publish an event) is durably logged as ONE
// OpTxCommit WAL record and applied atomically in memory.
//
// Atomic outbox
//
//   * ExecOutboxTx packs three mutations (DocStore.PutNoWAL,
//     Cache.DelNoWAL, Broker.PublishNoWAL) into a single OpTxCommit WAL
//     record.  The WAL append happens first (write-ahead), then all three
//     engines are updated in memory under their respective locks.
//
//   * If the process crashes after the WAL append but before all in-memory
//     updates, the next restart replays the OpTxCommit record via
//     ApplyWALRecord and converges state — no partial updates are visible.
//
//   * If the process crashes before the WAL append, nothing is visible —
//     the transaction is atomic from the outside.
//
// Counters
//
//   * Lock-free atomic.Uint64 counters track TotalOps, CacheOps, DBOps,
//     QueueOps, and TxOps for observability (INFO command, /api/stats).
//
// Concurrency
//
//   * Each engine manages its own locking.  The Coordinator's mutex only
//     guards engine creation and shutdown.
//
//   * Lock ordering: coordinator.mu -> engine.mu -> wal.mu (never reverse).
package tx

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Laksharajjha/fluxd/internal/broker"
	"github.com/Laksharajjha/fluxd/internal/codec"
	"github.com/Laksharajjha/fluxd/internal/docstore"
	"github.com/Laksharajjha/fluxd/internal/engine"
	"github.com/Laksharajjha/fluxd/internal/wal"
)

// Coordinator wires together WAL, cache, docstore, and broker with atomic
// outbox support and lock-free operation counters.
type Coordinator struct {
	mu   sync.Mutex
	wal  *wal.WAL
	cache *engine.ShardedCache
	docs *docstore.DocStore
	broker *broker.Broker

	// Lock-free operation counters.
	totalOps   atomic.Uint64
	cacheOps   atomic.Uint64
	dbOps      atomic.Uint64
	queueOps   atomic.Uint64
	txOps      atomic.Uint64

	done   chan struct{}
	once   sync.Once
	closed bool
}

// OpenCoordinator opens (or creates) the WAL at path, creates cache, docstore,
// and broker engines sharing the same WAL, replays all WAL records into the
// three engines, and starts background flushers/reapers.
func OpenCoordinator(walPath string, flushInterval time.Duration) (*Coordinator, error) {
	w, err := wal.Open(walPath, flushInterval)
	if err != nil {
		return nil, err
	}

	cache, err := engine.NewShardedCacheWithWAL(w)
	if err != nil {
		w.Close()
		return nil, err
	}

	docs, err := docstore.NewDocStoreWithWAL(w)
	if err != nil {
		w.Close()
		return nil, err
	}

	br, err := broker.NewBrokerWithWAL(w)
	if err != nil {
		w.Close()
		return nil, err
	}

	c := &Coordinator{
		wal:     w,
		cache:   cache,
		docs:    docs,
		broker:  br,
		done:    make(chan struct{}),
	}

	// Apply OpTxCommit records directly.  Individual engine constructors
	// already replayed their own op types (OpCacheSet/Del, OpDBPut,
	// OpQueuePub/Ack), but none of them handle the composite OpTxCommit
	// record.  The coordinator decodes it and applies all three sub-ops via
	// the NoWAL methods so outbox transactions survive restart.
	for _, rec := range w.Records {
		if rec.OpType == codec.OpTxCommit {
			if err := c.ApplyWALRecord(rec); err != nil {
				w.Close()
				return nil, err
			}
		}
	}

	// Start the broker's lease-reaper so visibility leases are reclaimed.
	c.broker.StartReaper(50 * time.Millisecond)

	return c, nil
}

// Close stops all background goroutines and closes the shared WAL.  Safe to
// call multiple times.
func (c *Coordinator) Close() error {
	c.once.Do(func() {
		close(c.done)
		c.closed = true
	})
	return c.wal.Close()
}

// ---------------------------------------------------------------- counters

func (c *Coordinator) incTotal()   { c.totalOps.Add(1) }
func (c *Coordinator) incCache()   { c.cacheOps.Add(1) }
func (c *Coordinator) incDB()      { c.dbOps.Add(1) }
func (c *Coordinator) incQueue()   { c.queueOps.Add(1) }
func (c *Coordinator) incTx()      { c.txOps.Add(1) }

// Stats returns a snapshot of all operation counters.
func (c *Coordinator) Stats() map[string]uint64 {
	return map[string]uint64{
		"total":   c.totalOps.Load(),
		"cache":   c.cacheOps.Load(),
		"db":      c.dbOps.Load(),
		"queue":   c.queueOps.Load(),
		"tx":      c.txOps.Load(),
	}
}

// ---------------------------------------------------------------- atomic outbox

// encodeTxCommitPayload serializes an OpTxCommit frame payload:
//
//	[uint16 tableLen][table][uint16 docIDLen][docID][uint32 jsonLen][jsonBytes]
//	[uint16 cacheKeyLen][cacheKey][uint16 queueLen][queue][uint32 eventLen][eventPayload]
func encodeTxCommitPayload(table, docID string, jsonDoc []byte, cacheKey, queue string, eventPayload []byte) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(table)))
	buf.WriteString(table)
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(docID)))
	buf.WriteString(docID)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(jsonDoc)))
	buf.Write(jsonDoc)
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(cacheKey)))
	buf.WriteString(cacheKey)
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(queue)))
	buf.WriteString(queue)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(eventPayload)))
	buf.Write(eventPayload)
	return buf.Bytes()
}

// decodeTxCommitPayload parses an OpTxCommit payload produced by
// encodeTxCommitPayload.
func decodeTxCommitPayload(payload []byte) (table, docID string, jsonDoc []byte, cacheKey, queue string, eventPayload []byte, ok bool) {
	r := bytes.NewReader(payload)

	var tableLen uint16
	if err := binary.Read(r, binary.LittleEndian, &tableLen); err != nil {
		return
	}
	tableBytes := make([]byte, tableLen)
	if _, err := io.ReadFull(r, tableBytes); err != nil {
		return
	}
	table = string(tableBytes)

	var docIDLen uint16
	if err := binary.Read(r, binary.LittleEndian, &docIDLen); err != nil {
		return
	}
	docIDBytes := make([]byte, docIDLen)
	if _, err := io.ReadFull(r, docIDBytes); err != nil {
		return
	}
	docID = string(docIDBytes)

	var jsonLen uint32
	if err := binary.Read(r, binary.LittleEndian, &jsonLen); err != nil {
		return
	}
	jsonDoc = make([]byte, jsonLen)
	if _, err := io.ReadFull(r, jsonDoc); err != nil {
		return
	}

	var cacheKeyLen uint16
	if err := binary.Read(r, binary.LittleEndian, &cacheKeyLen); err != nil {
		return
	}
	cacheKeyBytes := make([]byte, cacheKeyLen)
	if _, err := io.ReadFull(r, cacheKeyBytes); err != nil {
		return
	}
	cacheKey = string(cacheKeyBytes)

	var queueLen uint16
	if err := binary.Read(r, binary.LittleEndian, &queueLen); err != nil {
		return
	}
	queueBytes := make([]byte, queueLen)
	if _, err := io.ReadFull(r, queueBytes); err != nil {
		return
	}
	queue = string(queueBytes)

	var eventLen uint32
	if err := binary.Read(r, binary.LittleEndian, &eventLen); err != nil {
		return
	}
	eventPayload = make([]byte, eventLen)
	if _, err := io.ReadFull(r, eventPayload); err != nil {
		return
	}

	ok = true
	return
}

// ExecOutboxTx atomically applies three mutations as a single
// OpTxCommit WAL record:
//
//   1. DocStore.PutNoWAL(table, docID, docJSON) — write the document
//   2. Cache.DelNoWAL(invalidateCacheKey) — invalidate the cache key
//   3. Broker.PublishNoWAL(publishQueue, eventPayload) — publish an event
//
// All three are packed into one WAL record for atomicity.  The WAL append
// happens first; if it succeeds, the in-memory updates are applied under
// each engine's lock.  A crash between WAL append and in-memory updates is
// healed on restart by WAL replay.
func (c *Coordinator) ExecOutboxTx(table, docID string, docJSON []byte, invalidateCacheKey, publishQueue string, eventPayload []byte) error {
	c.incTx()
	c.incTotal()

	rec := codec.Record{
		OpType:  codec.OpTxCommit,
		Payload: encodeTxCommitPayload(table, docID, docJSON, invalidateCacheKey, publishQueue, eventPayload),
	}
	if err := c.wal.Append(rec); err != nil {
		return err
	}

	// Apply all three mutations in memory.  The WAL record is the source of
	// truth; these updates make the transaction visible immediately.
	if err := c.docs.PutNoWAL(table, docID, docJSON); err != nil {
		return err
	}
	if err := c.cache.DelNoWAL(invalidateCacheKey); err != nil {
		return err
	}
	if _, err := c.broker.PublishNoWAL(publishQueue, eventPayload); err != nil {
		return err
	}

	c.incDB()
	c.incCache()
	c.incQueue()
	return nil
}

// ---------------------------------------------------------------- pass-through ops (for testing and RESP)

// SetCache wraps ShardedCache.Set and increments counters.
func (c *Coordinator) SetCache(key string, val []byte, ttl time.Duration) error {
	c.incCache()
	c.incTotal()
	if err := c.cache.Set(key, val, ttl); err != nil {
		return err
	}
	return nil
}

// GetCache wraps ShardedCache.Get and increments counters.
func (c *Coordinator) GetCache(key string) ([]byte, bool) {
	c.incCache()
	c.incTotal()
	return c.cache.Get(key)
}

// DelCache wraps ShardedCache.Del and increments counters.
func (c *Coordinator) DelCache(key string) error {
	c.incCache()
	c.incTotal()
	return c.cache.Del(key)
}

// IncrCache wraps ShardedCache.Incr and increments counters.
func (c *Coordinator) IncrCache(key string, delta int64) (int64, error) {
	c.incCache()
	c.incTotal()
	return c.cache.Incr(key, delta)
}

// PutDoc wraps DocStore.Put and increments counters.
func (c *Coordinator) PutDoc(table, id string, jsonDoc []byte) error {
	c.incDB()
	c.incTotal()
	return c.docs.Put(table, id, jsonDoc)
}

// GetDoc wraps DocStore.Get and increments counters.
func (c *Coordinator) GetDoc(table, id string) ([]byte, bool) {
	c.incDB()
	c.incTotal()
	return c.docs.Get(table, id)
}

// QueryDoc wraps DocStore.Query and increments counters.
func (c *Coordinator) QueryDoc(table, field, value string) ([][]byte, error) {
	c.incDB()
	c.incTotal()
	return c.docs.Query(table, field, value)
}

// CountDoc wraps DocStore.Count and increments counters.
func (c *Coordinator) CountDoc(table string) int {
	c.incDB()
	c.incTotal()
	return c.docs.Count(table)
}

// PublishQueue wraps Broker.Publish and increments counters.
func (c *Coordinator) PublishQueue(queue string, payload []byte) (string, error) {
	c.incQueue()
	c.incTotal()
	return c.broker.Publish(queue, payload)
}

// ConsumeQueue wraps Broker.Consume and increments counters.
func (c *Coordinator) ConsumeQueue(queue string, visibilityTimeout time.Duration) (*broker.Message, bool) {
	c.incQueue()
	c.incTotal()
	return c.broker.Consume(queue, visibilityTimeout)
}

// AckQueue wraps Broker.Ack and increments counters.
func (c *Coordinator) AckQueue(queue, msgID string) error {
	c.incQueue()
	c.incTotal()
	return c.broker.Ack(queue, msgID)
}

// NackQueue wraps Broker.Nack and increments counters.
func (c *Coordinator) NackQueue(queue, msgID string) error {
	c.incQueue()
	c.incTotal()
	return c.broker.Nack(queue, msgID)
}

// ---------------------------------------------------------------- WAL replay

// ApplyWALRecord applies a single replayed WAL record to all three engines.
// Engine-specific ApplyWALRecord methods ignore op types they don't handle,
// so each engine only applies its own records.
func (c *Coordinator) ApplyWALRecord(rec codec.Record) error {
	switch rec.OpType {
	case codec.OpTxCommit:
		_, _, _, _, _, _, ok := decodeTxCommitPayload(rec.Payload)
		if !ok {
			return errors.New("tx: malformed OpTxCommit record")
		}
		// The full apply is handled by each engine's ApplyWALRecord for its
		// own op types (OpDBPut, OpCacheSet/Del, OpQueuePub/Ack).  The
		// OpTxCommit record itself is a marker; the individual sub-records
		// were NOT separately written to the WAL.  Instead, we must decode
		// and apply the three sub-operations directly.
		table, docID, jsonDoc, cacheKey, queue, eventPayload, ok := decodeTxCommitPayload(rec.Payload)
		if !ok {
			return errors.New("tx: malformed OpTxCommit record")
		}
		if err := c.docs.PutNoWAL(table, docID, jsonDoc); err != nil {
			return err
		}
		if err := c.cache.DelNoWAL(cacheKey); err != nil {
			return err
		}
		if _, err := c.broker.PublishNoWAL(queue, eventPayload); err != nil {
			return err
		}
	case codec.OpCacheSet, codec.OpCacheDel, codec.OpDBPut, codec.OpQueuePub, codec.OpQueueAck:
		// These were already written as individual records by standalone
		// engine operations.  Apply to the appropriate engine.
		if err := c.cache.ApplyWALRecord(rec); err != nil {
			return err
		}
		if err := c.docs.ApplyWALRecord(rec); err != nil {
			return err
		}
		if err := c.broker.ApplyWALRecord(rec); err != nil {
			return err
		}
	}
	return nil
}
