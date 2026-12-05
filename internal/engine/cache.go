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
	"sync"
	"time"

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
