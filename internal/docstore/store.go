// Package docstore implements fluxd's durable document store with inverted
// secondary indexes.
//
// Documents are JSON blobs stored under (table, docID) primary keys.  Every
// mutation is write-ahead logged as an OpDBPut frame to internal/wal and the
// binary layout of an OpDBPut payload is:
//
//	[uint16 tableLen][table][uint16 docIDLen][docID][uint32 payloadLen][jsonBytes]
//
// On restart the WAL is replayed via ApplyWALRecord to rebuild both the
// primary storage and all inverted secondary indexes.
//
// Secondary index
//
//   * indexes maps field -> canonicalStringValue -> set of docIDs, giving
//     O(1) lookups for field == value queries.
//
//   * On every Put, stale index entries for an existing docID are removed
//     first (removeFromIndexes), then the new document's scalar fields are
//     indexed (indexDoc).  This two-phase maintenance prevents "index ghosts"
//     — stale entries that would otherwise keep returning a docID for a value
//     the document no longer has.  Without the removal step, updating
//     status=pending to status=shipped would leave ord_1 in both the pending
//     and shipped index sets forever.
//
// Concurrency
//
//   * Each Table has its own sync.RWMutex, so operations on different tables
//     never contend.  The DocStore-level mutex only guards the tables map
//     itself (get/create table).
//
//   * The WAL is a single append log shared by all tables; its internal
//     mutex serializes appends globally.  Lock ordering is always
//     store.mu -> table.mu -> wal.mu, never the reverse, so there is no
//     deadlock.
package docstore

import (
	"sync"

	"github.com/Laksharajjha/fluxd/internal/wal"
)

// Table is one namespace of documents with its own lock and indexes.
type Table struct {
	mu      sync.RWMutex
	docs    map[string][]byte                    // docID -> raw JSON bytes (safe copy)
	parsed  map[string]map[string]any            // docID -> field -> parsed scalar value
	indexes map[string]map[string]map[string]struct{} // field -> canonicalValue -> set of docIDs
}

// DocStore manages named tables backed by a shared WAL.
type DocStore struct {
	mu    sync.RWMutex // guards tables map
	tables map[string]*Table
	wal   *wal.WAL
}
