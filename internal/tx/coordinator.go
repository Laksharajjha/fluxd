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
	"sync"
	"sync/atomic"

	"github.com/Laksharajjha/fluxd/internal/broker"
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
