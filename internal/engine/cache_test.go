package engine

import (
	"bytes"
	"fmt"
	"path/filepath"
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
