package tx

import (
	"path/filepath"
	"testing"
	"time"

	"testing/synctest"

	"github.com/Laksharajjha/fluxd/internal/engine"
)

// TestDeterministicCacheTTLExpiry uses synctest's virtual clock to verify
// TTL expiry deterministically without real sleeps:
//   - A 10s TTL key set at virtual time 0 is still alive at 5s.
//   - The active reaper purges it by 11s virtual time.
func TestDeterministicCacheTTLExpiry(t *testing.T) {
	synctest.Test(t, func(st *testing.T) {
		path := filepath.Join(st.TempDir(), "synctest-cache.wal")
		c, err := engine.NewShardedCache(path, 10*time.Millisecond)
		if err != nil {
			st.Fatalf("NewShardedCache: %v", err)
		}
		defer c.Close()

		// Set a key with a 10s TTL (expiresAt = now + 10s).
		if err := c.Set("key", []byte("val"), 10*time.Second); err != nil {
			st.Fatalf("Set: %v", err)
		}

		// Advance virtual time to 5s — key should still be alive.
		time.Sleep(5 * time.Second)
		val, ok := c.Get("key")
		if !ok {
			st.Fatal("key should exist at 5s virtual time")
		}
		if string(val) != "val" {
			st.Fatalf("Get(key) = %q; want %q", val, "val")
		}

		// Advance virtual time to 11s — key should be expired.
		// The reaper fires every 10ms virtual time, so by 11s it has
		// purged the expired entry.  Get also lazily evicts.
		time.Sleep(6 * time.Second)
		if _, ok := c.Get("key"); ok {
			st.Fatal("key should be purged at 11s virtual time")
		}
	})
}
