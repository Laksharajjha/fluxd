package engine

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func tempCachePath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "cache.log")
}

// TestCacheSetGetDelIncr exercises the four core operations on a single
// shard and across shards (keys hash to different shards).
func TestCacheSetGetDelIncr(t *testing.T) {
	path := tempCachePath(t)
	c, err := NewShardedCache(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewShardedCache: %v", err)
	}
	defer c.Close()

	// Set + Get on a key.
	if err := c.Set("user:1", []byte("alice"), time.Hour); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, ok := c.Get("user:1")
	if !ok || !bytes.Equal(got, []byte("alice")) {
		t.Fatalf("Get(user:1) = %q, %v; want %q, true", got, ok, []byte("alice"))
	}

	// Overwrite.
	if err := c.Set("user:1", []byte("bob"), time.Hour); err != nil {
		t.Fatalf("Set overwrite: %v", err)
	}
	got, ok = c.Get("user:1")
	if !ok || !bytes.Equal(got, []byte("bob")) {
		t.Fatalf("Get(user:1) after overwrite = %q, %v; want %q, true", got, ok, []byte("bob"))
	}

	// Del.
	if err := c.Del("user:1"); err != nil {
		t.Fatalf("Del: %v", err)
	}
	if _, ok := c.Get("user:1"); ok {
		t.Fatal("Get(user:1) after Del should be false")
	}

	// Missing key.
	if _, ok := c.Get("nope"); ok {
		t.Fatal("Get(missing) should be false")
	}

	// Incr on a missing key starts at 0.
	n, err := c.Incr("counter", 5)
	if err != nil {
		t.Fatalf("Incr: %v", err)
	}
	if n != 5 {
		t.Fatalf("Incr(counter,5) = %d; want 5", n)
	}
	n, err = c.Incr("counter", 3)
	if err != nil {
		t.Fatalf("Incr: %v", err)
	}
	if n != 8 {
		t.Fatalf("Incr(counter,3) = %d; want 8", n)
	}
	got, ok = c.Get("counter")
	if !ok || string(got) != "8" {
		t.Fatalf("Get(counter) = %q, %v; want %q, true", got, ok, "8")
	}

	// Incr across shards: use many distinct keys so they land on different
	// shards, then verify each individually.
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("shard-key-%d", i)
		if _, err := c.Incr(key, 1); err != nil {
			t.Fatalf("Incr(%s): %v", key, err)
		}
	}
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("shard-key-%d", i)
		got, ok := c.Get(key)
		if !ok || string(got) != "1" {
			t.Fatalf("Get(%s) = %q, %v; want %q, true", key, got, ok, "1")
		}
	}
}

// TestCacheTTLExpiryAndRecovery verifies lazy live TTL expiration and that
// expired keys are skipped on WAL replay while unexpired keys survive
// restart.
func TestCacheTTLExpiryAndRecovery(t *testing.T) {
	path := tempCachePath(t)

	c1, err := NewShardedCache(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewShardedCache: %v", err)
	}

	// Long-lived key must survive restart.
	if err := c1.Set("live", []byte("survivor"), time.Hour); err != nil {
		c1.Close()
		t.Fatalf("Set(live): %v", err)
	}

	// Short-lived key: expires while c1 is still open.
	if err := c1.Set("soon", []byte("ephemeral"), 50*time.Millisecond); err != nil {
		c1.Close()
		t.Fatalf("Set(soon): %v", err)
	}

	// Wait for live expiry.
	time.Sleep(120 * time.Millisecond)

	// Lazy expiry: Get on an expired key returns nil,false.
	if got, ok := c1.Get("soon"); ok {
		t.Fatalf("Get(soon) after TTL = %q, %v; want nil, false", got, ok)
	}
	if got, ok := c1.Get("live"); !ok || !bytes.Equal(got, []byte("survivor")) {
		t.Fatalf("Get(live) = %q, %v; want %q, true", got, ok, []byte("survivor"))
	}

	if err := c1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen: WAL replay restores unexpired keys and skips expired ones.
	c2, err := NewShardedCache(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen NewShardedCache: %v", err)
	}
	defer c2.Close()

	got, ok := c2.Get("live")
	if !ok || !bytes.Equal(got, []byte("survivor")) {
		t.Fatalf("recovered Get(live) = %q, %v; want %q, true", got, ok, []byte("survivor"))
	}

	// The expired key must be skipped during replay (expiresAt in the past).
	if _, ok := c2.Get("soon"); ok {
		t.Fatal("recovered Get(soon) should be false (expired key skipped on replay)")
	}
}

// TestCacheHighConcurrency runs 64 goroutines performing 100,000 mixed
// Set/Get/Incr/Del operations with -race, then verifies WAL recovery of a
// sentinel key written before the concurrent phase.
func TestCacheHighConcurrency(t *testing.T) {
	path := tempCachePath(t)

	const (
		goroutines = 64
		opsPer     = 1_562 // 64 * 1562 ≈ 100,000
		keyspace   = 10_000
	)

	c, err := NewShardedCache(path, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("NewShardedCache: %v", err)
	}

	// Sentinel written before the concurrent phase must survive recovery.
	if err := c.Set("sentinel", []byte("ok"), time.Hour); err != nil {
		c.Close()
		t.Fatalf("Set(sentinel): %v", err)
	}

	var wg sync.WaitGroup
	var errCount atomic.Int32

	for gi := 0; gi < goroutines; gi++ {
		wg.Add(1)
		go func(gi int) {
			defer wg.Done()
			// Per-goroutine RNG to avoid contention on the global source.
			rng := newLockedRand(int64(gi)*1000000 + time.Now().UnixNano())
			for i := 0; i < opsPer; i++ {
				key := fmt.Sprintf("k-%d", rng.intn(keyspace))
				switch rng.intn(4) {
				case 0: // Set
					val := []byte(fmt.Sprintf("v-%d-%d", gi, i))
					if err := c.Set(key, val, 0); err != nil {
						errCount.Add(1)
						return
					}
				case 1: // Get
					c.Get(key)
				case 2: // Incr
					c.Incr(key, 1)
				case 3: // Del
					c.Del(key)
				}
			}
		}(gi)
	}

	wg.Wait()

	if errCount.Load() != 0 {
		c.Close()
		t.Fatalf("%d errors during concurrent operations", errCount.Load())
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify the sentinel survived WAL recovery despite the
	// concurrent workload.
	c2, err := NewShardedCache(path, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen NewShardedCache: %v", err)
	}
	defer c2.Close()

	got, ok := c2.Get("sentinel")
	if !ok || !bytes.Equal(got, []byte("ok")) {
		t.Fatalf("recovered Get(sentinel) = %q, %v; want %q, true", got, ok, []byte("ok"))
	}

	// Recovery must have replayed a non-empty set of records.
	if c2.Records() == 0 {
		t.Fatal("expected WAL records to be replayed on recovery")
	}
}

// Records returns the count of replayed WAL records (test helper).
// Records is only mutated during Open's single-threaded replay, so reading it
// after Close is race-free.
func (c *ShardedCache) Records() int {
	return len(c.wal.Records)
}

// lockedRand is a tiny per-goroutine RNG wrapper to avoid sync.Mutex
// contention on math/rand's global source during the concurrency test.
type lockedRand struct {
	mu sync.Mutex
	// We avoid importing math/rand here to keep the test surface small; a
	// simple xorshift generator is sufficient and race-free per goroutine.
	state uint64
}

func newLockedRand(seed int64) *lockedRand {
	// xorshift requires non-zero state.
	state := uint64(seed)
	if state == 0 {
		state = 1
	}
	return &lockedRand{state: state}
}

func (r *lockedRand) intn(n int) int {
	r.mu.Lock()
	// xorshift64*.
	r.state ^= r.state << 13
	r.state ^= r.state >> 7
	r.state ^= r.state << 17
	v := r.state
	r.mu.Unlock()
	return int(v % uint64(n))
}
