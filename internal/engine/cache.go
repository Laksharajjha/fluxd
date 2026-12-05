// Package engine implements fluxd's 16-shard partitioned TTL cache engine.
//
// The cache is wired on top of the write-ahead log (internal/wal) and the
// binary wire-frame codec (internal/codec).  Every mutating operation is
// first durably appended to the WAL as an OpCacheSet/OpCacheDel frame, then
// applied to the in-memory shard.  On restart the WAL is replayed via
// ApplyWALRecord to rebuild the cache, skipping entries whose expiresAt is
// already in the past.
//
// Sharding
//
//   * numShards = 16 independent shards, each with its own sync.RWMutex and
//     map[string]cacheEntry.  This stripes lock contention so concurrent
//     clients hitting different keys rarely block each other.
//
//   * shardIndex = fnv32a(key) & 15  (FNV-1a 32-bit, low 4 bits).
//
// Write-through ordering (Set / Del):
//
//   1. Encode the record and append it to the WAL (write-ahead).
//   2. Update the target shard in memory.
//
//   If the process crashes after the WAL append but before the in-memory
//   update, the in-memory state is simply stale until the next restart, at
//   which point WAL replay reapplies the record and converges state.
//
// TTL
//
//   * cacheEntry.expiresAt is an absolute unix-nanosecond deadline; 0 means
//     no expiry.  Storing the absolute deadline (not a relative TTL) lets TTL
//     survive restarts across WAL replay without a shared clock.
//
//   * Get lazily evicts expired entries (returns nil,false).
//
//   * A background active reaper (startReaper) samples up to 20 keys per
//     shard every 100 ms (Redis-style probabilistic expiry) and purges
//     expired keys without stalling writers for long.
package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	"github.com/Laksharajjha/fluxd/internal/codec"
	"github.com/Laksharajjha/fluxd/internal/wal"
)

const (
	// numShards is the number of independent lock-striped shards.
	numShards = 16

	// shardMask is numShards - 1, used with fnv32a(key) to pick a shard.
	shardMask = numShards - 1 // 0x0F

	// reaperInterval is how often the background TTL reaper runs.
	reaperInterval = 100 * time.Millisecond

	// reaperSample is the maximum number of keys sampled per shard per run.
	reaperSample = 20
)

// cacheEntry is a single in-memory cache item.
type cacheEntry struct {
	value     []byte
	expiresAt int64 // absolute unix nanos; 0 = no expiry
}

// shard is one lock-striped partition of the cache.
type shard struct {
	mu   sync.RWMutex
	items map[string]cacheEntry
}

// ShardedCache is the 16-shard partitioned cache engine backed by a WAL.
type ShardedCache struct {
	shards [numShards]shard
	wal    *wal.WAL

	// done is closed by Close to stop the background reaper goroutine.
	done chan struct{}
	once sync.Once
}

// NewShardedCache opens (or creates) the WAL at path, replays all valid
// records to rebuild the cache, and starts the background TTL reaper.
func NewShardedCache(path string, flushInterval time.Duration) (*ShardedCache, error) {
	w, err := wal.Open(path, flushInterval)
	if err != nil {
		return nil, err
	}
	return newShardedCacheWithWAL(w)
}

// NewShardedCacheWithWAL creates a ShardedCache that reuses an existing WAL
// handle.  This is used by the Coordinator so that cache, docstore, and
// broker share a single WAL file and a single background flusher.
// The WAL must already be open; its Records slice (populated during Open) is
// replayed to rebuild in-memory state.
func NewShardedCacheWithWAL(w *wal.WAL) (*ShardedCache, error) {
	return newShardedCacheWithWAL(w)
}

func newShardedCacheWithWAL(w *wal.WAL) (*ShardedCache, error) {
	c := &ShardedCache{
		wal:  w,
		done: make(chan struct{}),
	}
	for i := range c.shards {
		c.shards[i].items = make(map[string]cacheEntry)
	}

	// Rebuild in-memory state from the WAL.  The WAL has already self-healed
	// any torn tail (truncated at validOffset) during Open, so Records
	// contains only fully-valid frames.  Expired entries are skipped by
	// ApplyWALRecord, so they are not resurrected on restart.
	for _, rec := range w.Records {
		if err := c.ApplyWALRecord(rec); err != nil {
			return nil, err
		}
	}

	c.startReaper()
	return c, nil
}

// shardIndex returns the shard index for a key using FNV-1a 32-bit & 15.
func (c *ShardedCache) shardIndex(key string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return h.Sum32() & shardMask
}

func (c *ShardedCache) shard(key string) *shard {
	return &c.shards[c.shardIndex(key)]
}

// startReaper launches the background active TTL reaper goroutine.
//
// It samples up to reaperSample keys per shard every reaperInterval and
// deletes expired ones.  Map iteration order is randomized in Go, so each
// sweep is effectively a probabilistic sample — just like Redis's expiry
// algorithm.  It only touches the in-memory map (never the WAL), holds each
// shard lock briefly, and therefore does not stall writers for long.
func (c *ShardedCache) startReaper() {
	go func() {
		ticker := time.NewTicker(reaperInterval)
		defer ticker.Stop()
		for {
			select {
			case <-c.done:
				return
			case <-ticker.C:
				c.reapOnce()
			}
		}
	}()
}

// reapOnce performs a single expiry sweep across all shards.
func (c *ShardedCache) reapOnce() {
	now := time.Now().UnixNano()
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		count := 0
		for key, e := range s.items {
			if count >= reaperSample {
				break
			}
			count++
			if e.expiresAt > 0 && now > e.expiresAt {
				delete(s.items, key)
			}
		}
		s.mu.Unlock()
	}
}

// Close stops the background reaper and closes the underlying WAL (flushing
// and syncing any buffered bytes).  Safe to call multiple times.
func (c *ShardedCache) Close() error {
	c.once.Do(func() {
		close(c.done)
	})
	return c.wal.Close()
}

// ---------------------------------------------------------------- record encoding

// encodeSetPayload serializes an OpCacheSet frame payload:
//
//	[4B keyLen LE][key][4B valLen LE][value][8B expiresAt LE]
func encodeSetPayload(key string, val []byte, expiresAt int64) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(key)))
	buf.WriteString(key)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(val)))
	buf.Write(val)
	_ = binary.Write(&buf, binary.LittleEndian, expiresAt)
	return buf.Bytes()
}

// decodeSetPayload parses an OpCacheSet payload produced by encodeSetPayload.
func decodeSetPayload(payload []byte) (key string, val []byte, expiresAt int64, ok bool) {
	r := bytes.NewReader(payload)
	var keyLen uint32
	if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
		return
	}
	if keyLen > uint32(r.Len()) {
		return
	}
	keyBytes := make([]byte, keyLen)
	if _, err := r.Read(keyBytes); err != nil {
		return
	}
	key = string(keyBytes)

	var valLen uint32
	if err := binary.Read(r, binary.LittleEndian, &valLen); err != nil {
		return
	}
	if valLen > uint32(r.Len()) {
		return
	}
	val = make([]byte, valLen)
	if _, err := r.Read(val); err != nil {
		return
	}

	if err := binary.Read(r, binary.LittleEndian, &expiresAt); err != nil {
		return
	}
	return key, val, expiresAt, true
}

// encodeDelPayload serializes an OpCacheDel frame payload:
//
//	[4B keyLen LE][key]
func encodeDelPayload(key string) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(key)))
	buf.WriteString(key)
	return buf.Bytes()
}

// decodeDelPayload parses an OpCacheDel payload.
func decodeDelPayload(payload []byte) (string, bool) {
	r := bytes.NewReader(payload)
	var keyLen uint32
	if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
		return "", false
	}
	if keyLen > uint32(r.Len()) {
		return "", false
	}
	keyBytes := make([]byte, keyLen)
	if _, err := r.Read(keyBytes); err != nil {
		return "", false
	}
	return string(keyBytes), true
}

// ---------------------------------------------------------------- public API

// Set writes an OpCacheSet record to the WAL, then updates the target shard.
//
// ttl <= 0 means no expiry.  Otherwise expiresAt = now + ttl (absolute unix
// nanos) so the TTL survives restart via WAL replay.
func (c *ShardedCache) Set(key string, val []byte, ttl time.Duration) error {
	expiresAt := int64(0)
	if ttl > 0 {
		expiresAt = time.Now().UnixNano() + int64(ttl)
	}
	rec := codec.Record{
		OpType:  codec.OpCacheSet,
		Payload: encodeSetPayload(key, val, expiresAt),
	}
	if err := c.wal.Append(rec); err != nil {
		return err
	}
	c.setShard(key, val, expiresAt)
	return nil
}

// setShard updates the in-memory shard without touching the WAL.  Used by
// Set (after the WAL append) and by WAL replay (ApplyWALRecord).
func (c *ShardedCache) setShard(key string, val []byte, expiresAt int64) {
	s := c.shard(key)
	s.mu.Lock()
	s.items[key] = cacheEntry{value: append([]byte(nil), val...), expiresAt: expiresAt}
	s.mu.Unlock()
}

// Get reads a key under RLock.  If the entry is expired it is evicted (under
// a write lock to avoid racing concurrent writers) and nil,false is returned.
func (c *ShardedCache) Get(key string) ([]byte, bool) {
	s := c.shard(key)
	s.mu.RLock()
	e, ok := s.items[key]
	s.mu.RUnlock()
	if !ok {
		return nil, false
	}
	if e.expiresAt > 0 && time.Now().UnixNano() > e.expiresAt {
		// Expired: evict under a write lock.  Re-fetch first so we don't
		// clobber a newer value written after this read.
		s.mu.Lock()
		if cur, ok := s.items[key]; ok && cur.expiresAt == e.expiresAt && nowExpired(cur, time.Now().UnixNano()) {
			delete(s.items, key)
		}
		s.mu.Unlock()
		return nil, false
	}
	return e.value, true
}

func nowExpired(e cacheEntry, now int64) bool {
	return e.expiresAt > 0 && now > e.expiresAt
}

// Del writes an OpCacheDel record to the WAL, then deletes the key from the
// target shard.
func (c *ShardedCache) Del(key string) error {
	rec := codec.Record{
		OpType:  codec.OpCacheDel,
		Payload: encodeDelPayload(key),
	}
	if err := c.wal.Append(rec); err != nil {
		return err
	}
	c.delShard(key)
	return nil
}

func (c *ShardedCache) delShard(key string) {
	s := c.shard(key)
	s.mu.Lock()
	delete(s.items, key)
	s.mu.Unlock()
}

// DelNoWAL deletes the key from the target shard without writing to the WAL.
// Used by the Coordinator's atomic outbox transaction where the WAL record
// (OpTxCommit) is written once for all three engines.
func (c *ShardedCache) DelNoWAL(key string) error {
	c.delShard(key)
	return nil
}

// SetNoWAL updates the target shard without writing to the WAL.  Used by the
// Coordinator's atomic outbox transaction and by WAL replay.
func (c *ShardedCache) SetNoWAL(key string, val []byte, expiresAt int64) error {
	c.setShard(key, val, expiresAt)
	return nil
}

// Incr atomically increments the integer stored at key by delta and persists
// the updated value to the WAL as an OpCacheSet record.  A missing or
// non-numeric key is treated as 0.  The existing TTL (expiresAt) is
// preserved when the key already exists.
//
// The read-modify-write of the in-memory value is performed under the shard
// write lock for atomicity; the WAL append follows immediately after.
func (c *ShardedCache) Incr(key string, delta int64) (int64, error) {
	s := c.shard(key)
	s.mu.Lock()
	e, ok := s.items[key]
	cur := int64(0)
	if ok {
		if n, err := strconv.ParseInt(string(e.value), 10, 64); err == nil {
			cur = n
		}
	}
	expiresAt := e.expiresAt
	newVal := cur + delta
	s.items[key] = cacheEntry{value: []byte(strconv.FormatInt(newVal, 10)), expiresAt: expiresAt}
	s.mu.Unlock()

	// Persist the new value to the WAL (write-ahead relative to crash
	// recovery; the in-memory update above is already durable for the live
	// process).
	strVal := []byte(strconv.FormatInt(newVal, 10))
	rec := codec.Record{
		OpType:  codec.OpCacheSet,
		Payload: encodeSetPayload(key, strVal, expiresAt),
	}
	if err := c.wal.Append(rec); err != nil {
		return newVal, err
	}
	return newVal, nil
}

// ---------------------------------------------------------------- WAL replay

// ApplyWALRecord applies a single replayed WAL record to the cache.
//
// Expired entries (expiresAt already in the past) are skipped, so they are
// not resurrected on restart.  This is invoked once per record during
// startup recovery.
func (c *ShardedCache) ApplyWALRecord(rec codec.Record) error {
	switch rec.OpType {
	case codec.OpCacheSet:
		key, val, expiresAt, ok := decodeSetPayload(rec.Payload)
		if !ok {
			return errors.New("engine: malformed OpCacheSet record")
		}
		if nowExpired(cacheEntry{expiresAt: expiresAt}, time.Now().UnixNano()) {
			return nil // skip expired on replay
		}
		c.setShard(key, val, expiresAt)
	case codec.OpCacheDel:
		key, ok := decodeDelPayload(rec.Payload)
		if !ok {
			return errors.New("engine: malformed OpCacheDel record")
		}
		c.delShard(key)
	default:
		// Unknown op types are ignored to keep recovery forward-compatible.
	}
	return nil
}
