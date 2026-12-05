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
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/Laksharajjha/fluxd/internal/codec"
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

// NewDocStore opens (or creates) the WAL at path, replays all valid records
// to rebuild documents and indexes, and returns the store.
func NewDocStore(path string, flushInterval time.Duration) (*DocStore, error) {
	w, err := wal.Open(path, flushInterval)
	if err != nil {
		return nil, err
	}
	return newDocStoreWithWAL(w)
}

// NewDocStoreWithWAL creates a DocStore that reuses an existing WAL handle.
// This is used by the Coordinator so that cache, docstore, and broker share
// a single WAL file and a single background flusher.
// The WAL must already be open; its Records slice (populated during Open) is
// replayed to rebuild in-memory state.
func NewDocStoreWithWAL(w *wal.WAL) (*DocStore, error) {
	return newDocStoreWithWAL(w)
}

func newDocStoreWithWAL(w *wal.WAL) (*DocStore, error) {
	s := &DocStore{
		tables: make(map[string]*Table),
		wal:    w,
	}

	// Rebuild in-memory state from the WAL.  The WAL has already self-healed
	// any torn tail during Open, so Records contains only fully-valid frames.
	for _, rec := range w.Records {
		if err := s.ApplyWALRecord(rec); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Close flushes and closes the underlying WAL.  Safe to call multiple times.
func (s *DocStore) Close() error {
	return s.wal.Close()
}

// ---------------------------------------------------------------- table lookup

func (s *DocStore) getOrCreateTable(name string) *Table {
	s.mu.RLock()
	t, ok := s.tables[name]
	s.mu.RUnlock()
	if ok {
		return t
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.tables[name]; ok {
		return t
	}
	t = &Table{
		docs:    make(map[string][]byte),
		parsed:  make(map[string]map[string]any),
		indexes: make(map[string]map[string]map[string]struct{}),
	}
	s.tables[name] = t
	return t
}

func (s *DocStore) getTable(name string) *Table {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tables[name]
}

// ---------------------------------------------------------------- record encoding

// encodeDBPutPayload serializes an OpDBPut frame payload:
//
//	[uint16 tableLen][table][uint16 docIDLen][docID][uint32 payloadLen][jsonBytes]
func encodeDBPutPayload(table, id string, jsonDoc []byte) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(table)))
	buf.WriteString(table)
	_ = binary.Write(&buf, binary.LittleEndian, uint16(len(id)))
	buf.WriteString(id)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(jsonDoc)))
	buf.Write(jsonDoc)
	return buf.Bytes()
}

// decodeDBPutPayload parses an OpDBPut payload produced by encodeDBPutPayload.
// Returns ok=false if the payload is truncated or malformed.
func decodeDBPutPayload(payload []byte) (table, id string, jsonDoc []byte, ok bool) {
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

	var idLen uint16
	if err := binary.Read(r, binary.LittleEndian, &idLen); err != nil {
		return
	}
	idBytes := make([]byte, idLen)
	if _, err := io.ReadFull(r, idBytes); err != nil {
		return
	}
	id = string(idBytes)

	var payloadLen uint32
	if err := binary.Read(r, binary.LittleEndian, &payloadLen); err != nil {
		return
	}
	jsonDoc = make([]byte, payloadLen)
	if _, err := io.ReadFull(r, jsonDoc); err != nil {
		return
	}

	ok = true
	return
}

// ---------------------------------------------------------------- index maintenance

// canonicalScalar converts a parsed JSON scalar to a deterministic string used
// as the inverted-index key.  Only top-level string, float64, and bool values
// are indexable; arrays, objects, and nil are skipped.
func canonicalScalar(v any) (string, bool) {
	switch v := v.(type) {
	case string:
		return v, true
	case bool:
		if v {
			return "true", true
		}
		return "false", true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	default:
		return "", false
	}
}

// indexDoc adds docID to the inverted index for every top-level scalar field.
// Caller must hold t.mu.
func (s *DocStore) indexDoc(t *Table, docID string, parsed map[string]any) {
	for field, val := range parsed {
		canonical, ok := canonicalScalar(val)
		if !ok {
			continue
		}
		fieldIndex, ok := t.indexes[field]
		if !ok {
			fieldIndex = make(map[string]map[string]struct{})
			t.indexes[field] = fieldIndex
		}
		idSet, ok := fieldIndex[canonical]
		if !ok {
			idSet = make(map[string]struct{})
			fieldIndex[canonical] = idSet
		}
		idSet[docID] = struct{}{}
	}
}

// removeFromIndexes deletes docID from every inverted index entry derived from
// old parsed values.  Caller must hold t.mu.
func (s *DocStore) removeFromIndexes(t *Table, docID string, old map[string]any) {
	for field, val := range old {
		canonical, ok := canonicalScalar(val)
		if !ok {
			continue
		}
		fieldIndex, ok := t.indexes[field]
		if !ok {
			continue
		}
		delete(fieldIndex[canonical], docID)
		if len(fieldIndex[canonical]) == 0 {
			delete(fieldIndex, canonical)
		}
	}
}

// ---------------------------------------------------------------- public API

// Put validates jsonDoc as a JSON object, appends an OpDBPut record to the
// WAL, then updates the target table: stale secondary index entries for an
// existing docID are removed first, then the document is stored and its
// scalar fields are indexed.  Removing stale entries before re-indexing is
// what prevents index ghosts on document updates.
func (s *DocStore) Put(table, id string, jsonDoc []byte) error {
	// Validate that jsonDoc is a JSON object.
	var parsed map[string]any
	if err := json.Unmarshal(jsonDoc, &parsed); err != nil {
		return fmt.Errorf("docstore: invalid JSON document: %w", err)
	}
	if parsed == nil {
		return errors.New("docstore: document is not a JSON object")
	}

	t := s.getOrCreateTable(table)

	t.mu.Lock()
	defer t.mu.Unlock()

	// Write-ahead: durably log the mutation before touching memory.
	rec := codec.Record{
		OpType:  codec.OpDBPut,
		Payload: encodeDBPutPayload(table, id, jsonDoc),
	}
	if err := s.wal.Append(rec); err != nil {
		return err
	}

	return s.putNoWALLocked(t, id, jsonDoc, parsed)
}

// PutNoWAL validates jsonDoc as a JSON object and updates the target table
// without writing to the WAL.  Used by the Coordinator's atomic outbox
// transaction (OpTxCommit is written once for all engines) and by WAL
// replay.  Stale secondary index entries for an existing docID are removed
// before re-indexing to prevent index ghosts.
func (s *DocStore) PutNoWAL(table, id string, jsonDoc []byte) error {
	var parsed map[string]any
	if err := json.Unmarshal(jsonDoc, &parsed); err != nil {
		return fmt.Errorf("docstore: invalid JSON document: %w", err)
	}
	if parsed == nil {
		return errors.New("docstore: document is not a JSON object")
	}

	t := s.getOrCreateTable(table)

	t.mu.Lock()
	defer t.mu.Unlock()

	return s.putNoWALLocked(t, id, jsonDoc, parsed)
}

// putNoWALLocked is the shared inner logic for Put and PutNoWAL.  Caller
// must hold t.mu.
func (s *DocStore) putNoWALLocked(t *Table, id string, jsonDoc []byte, parsed map[string]any) error {
	// Remove stale index entries if this docID already existed, so updating a
	// field value does not leave the old value indexed (index ghosts).
	if old, ok := t.parsed[id]; ok {
		s.removeFromIndexes(t, id, old)
	}

	// Update primary storage (safe copy so callers can't mutate our bytes).
	t.docs[id] = append([]byte(nil), jsonDoc...)
	t.parsed[id] = parsed

	// Index the new document's scalar fields.
	s.indexDoc(t, id, parsed)
	return nil
}

// Get returns a safe copy of the JSON bytes for (table, id), or nil,false if
// absent.  O(1) primary key lookup under RLock.
func (s *DocStore) Get(table, id string) ([]byte, bool) {
	t := s.getTable(table)
	if t == nil {
		return nil, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	doc, ok := t.docs[id]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), doc...), true
}

// Query returns all documents in table where field == value, using the
// inverted secondary index for an O(1) lookup.  Returns an empty (non-nil)
// slice when nothing matches; each doc is a safe copy.
func (s *DocStore) Query(table, field, value string) ([][]byte, error) {
	t := s.getTable(table)
	if t == nil {
		return nil, nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()

	idSet, _ := t.indexes[field][value]

	// Always return a non-nil (possibly empty) slice so callers can range
	// safely without a nil check.
	result := make([][]byte, 0, len(idSet))
	for id := range idSet {
		if doc, ok := t.docs[id]; ok {
			result = append(result, append([]byte(nil), doc...))
		}
	}
	return result, nil
}

// Count returns the total number of documents in table.
func (s *DocStore) Count(table string) int {
	t := s.getTable(table)
	if t == nil {
		return 0
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.docs)
}

// ---------------------------------------------------------------- WAL replay

// ApplyWALRecord applies a single replayed OpDBPut record to the store,
// rebuilding both the document and its secondary indexes.  Unknown op types
// are ignored for forward compatibility.
func (s *DocStore) ApplyWALRecord(rec codec.Record) error {
	if rec.OpType != codec.OpDBPut {
		return nil
	}

	table, id, jsonDoc, ok := decodeDBPutPayload(rec.Payload)
	if !ok {
		return errors.New("docstore: malformed OpDBPut record")
	}

	var parsed map[string]any
	if err := json.Unmarshal(jsonDoc, &parsed); err != nil {
		return fmt.Errorf("docstore: invalid JSON in WAL record: %w", err)
	}

	t := s.getOrCreateTable(table)

	t.mu.Lock()
	defer t.mu.Unlock()

	// Remove any stale index entries for an existing docID (idempotent on
	// replay since the doc may already be present).
	if old, ok := t.parsed[id]; ok {
		s.removeFromIndexes(t, id, old)
	}

	t.docs[id] = append([]byte(nil), jsonDoc...)
	t.parsed[id] = parsed
	s.indexDoc(t, id, parsed)
	return nil
}
