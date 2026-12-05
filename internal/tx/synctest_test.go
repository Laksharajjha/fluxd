package tx

import (
	"path/filepath"
	"testing"
	"time"

	"testing/synctest"

	"github.com/Laksharajjha/fluxd/internal/broker"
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

// TestDeterministicBrokerLeaseRedelivery uses synctest's virtual clock to
// verify lease expiry and redelivery deterministically:
//   - A message consumed with a 30s visibility lease is re-queued after
//     31s virtual time when the lease-reaper reclaims it.
//   - The redelivered message has Attempts == 2 (1 from first Consume +
//     1 from second Consume after re-queue).
//
// The lease reaper is invoked directly (b.reap()) instead of via the
// background goroutine to avoid synctest's blocked-goroutine deadlock
// detection on long-running select loops.
func TestDeterministicBrokerLeaseRedelivery(t *testing.T) {
	synctest.Test(t, func(st *testing.T) {
		path := filepath.Join(st.TempDir(), "synctest-broker.wal")
		b, err := broker.NewBroker(path, 10*time.Millisecond)
		if err != nil {
			st.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		msgID, err := b.Publish("orders", []byte("lease-test"))
		if err != nil {
			st.Fatalf("Publish: %v", err)
		}

		// Consume with a 30s visibility lease. Consume increments
		// Attempts to 1 (first delivery attempt).
		msg, ok := b.Consume("orders", 30*time.Second)
		if !ok || msg == nil {
			st.Fatal("Consume returned no message")
		}
		if msg.ID != msgID {
			st.Fatalf("Consume msgID = %s; want %s", msg.ID, msgID)
		}
		if msg.Attempts != 1 {
			st.Fatalf("Consume attempts = %d; want 1", msg.Attempts)
		}

		// The message is inflight; Consume returns false.
		if _, ok := b.Consume("orders", 30*time.Second); ok {
			st.Fatal("Consume should return false while message is inflight")
		}

		// Advance virtual time to 31s — the 30s lease has expired.
		time.Sleep(31 * time.Second)

		// Manually invoke the lease reaper (normally done by the
		// background goroutine every reaper interval).
		b.Reap()

		// Consume again — the message was re-queued by the reaper.
		// Consume increments Attempts to 2.
		msg2, ok := b.Consume("orders", 30*time.Second)
		if !ok || msg2 == nil {
			st.Fatal("Consume after lease expiry should return the re-queued message")
		}
		if msg2.ID != msgID {
			st.Fatalf("Redelivered msgID = %s; want %s", msg2.ID, msgID)
		}
		if msg2.Attempts != 2 {
			st.Fatalf("Redelivered attempts = %d; want 2", msg2.Attempts)
		}

		if err := b.Ack("orders", msgID); err != nil {
			st.Fatalf("Ack: %v", err)
		}
	})
}
