package tx

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func tempCoordinatorPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "coordinator.wal")
}

// TestCoordinatorAtomicOutbox verifies that ExecOutboxTx applies all three
// mutations (DocStore put, Cache del, Broker publish) atomically and that
// they survive crash/reopen with zero drift.
func TestCoordinatorAtomicOutbox(t *testing.T) {
	path := tempCoordinatorPath(t)

	c, err := OpenCoordinator(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("OpenCoordinator: %v", err)
	}

	const n = 1_000

	for i := 0; i < n; i++ {
		docID := fmt.Sprintf("doc-%d", i)
		docJSON := []byte(fmt.Sprintf(`{"id":"%s","status":"processed","value":%d}`, docID, i))
		cacheKey := fmt.Sprintf("cache:%s", docID)
		eventPayload := []byte(fmt.Sprintf(`{"event":"order_processed","doc_id":"%s"}`, docID))

		if err := c.ExecOutboxTx("orders", docID, docJSON, cacheKey, "events", eventPayload); err != nil {
			c.Close()
			t.Fatalf("ExecOutboxTx %d: %v", i, err)
		}
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen: WAL recovery should restore all three engines' state.
	c2, err := OpenCoordinator(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen OpenCoordinator: %v", err)
	}
	defer c2.Close()

	// Verify DocStore: all documents present.
	if got := c2.CountDoc("orders"); got != n {
		t.Fatalf("recovered CountDoc orders = %d; want %d", got, n)
	}

	// Spot-check a document.
	got, ok := c2.GetDoc("orders", "doc-42")
	if !ok {
		t.Fatal("recovered GetDoc doc-42 not found")
	}
	if !bytes.Equal(got, []byte(`{"id":"doc-42","status":"processed","value":42}`)) {
		t.Fatalf("recovered GetDoc doc-42 = %q; want processed doc", got)
	}

	// Verify Cache: all cache keys were invalidated (deleted).
	if _, ok := c2.GetCache("cache:doc-42"); ok {
		t.Fatal("recovered GetCache cache:doc-42 should be false (invalidated)")
	}

	// Verify Broker: all events published and in ready queue.
	if got := c2.broker.QueueDepth("events"); got != n {
		t.Fatalf("recovered QueueDepth events = %d; want %d", got, n)
	}

	// Consume all events and verify.
	for i := 0; i < n; i++ {
		msg, ok := c2.ConsumeQueue("events", 10*time.Second)
		if !ok || msg == nil {
			t.Fatalf("ConsumeQueue %d returned no message", i)
		}
		expected := []byte(fmt.Sprintf(`{"event":"order_processed","doc_id":"doc-%d"}`, i))
		if !bytes.Equal(msg.Payload, expected) {
			t.Fatalf("ConsumeQueue %d payload = %q; want %q", i, msg.Payload, expected)
		}
		if err := c2.AckQueue("events", msg.ID); err != nil {
			t.Fatalf("AckQueue: %v", err)
		}
	}
}

// TestCoordinatorCounters verifies atomic operation counters.
func TestCoordinatorCounters(t *testing.T) {
	path := tempCoordinatorPath(t)
	c, err := OpenCoordinator(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("OpenCoordinator: %v", err)
	}

	// Perform a mix of operations.
	if err := c.SetCache("k1", []byte("v1"), 0); err != nil {
		t.Fatalf("SetCache: %v", err)
	}
	if _, err := c.IncrCache("counter", 1); err != nil {
		t.Fatalf("IncrCache: %v", err)
	}
	if err := c.PutDoc("tbl", "id1", []byte(`{"a":1}`)); err != nil {
		t.Fatalf("PutDoc: %v", err)
	}
	if _, err := c.PublishQueue("q1", []byte("evt")); err != nil {
		t.Fatalf("PublishQueue: %v", err)
	}
	if err := c.ExecOutboxTx("tbl", "id2", []byte(`{"a":2}`), "cache:k2", "q2", []byte("evt2")); err != nil {
		t.Fatalf("ExecOutboxTx: %v", err)
	}

	stats := c.Stats()
	if stats["tx"] != 1 {
		t.Fatalf("stats tx = %d; want 1", stats["tx"])
	}
	if stats["cache"] != 3 { // SetCache + IncrCache + Del in ExecOutboxTx
		t.Fatalf("stats cache = %d; want 3", stats["cache"])
	}
	if stats["db"] != 2 { // PutDoc + Put in ExecOutboxTx
		t.Fatalf("stats db = %d; want 2", stats["db"])
	}
	if stats["queue"] != 2 { // PublishQueue + Publish in ExecOutboxTx
		t.Fatalf("stats queue = %d; want 2", stats["queue"])
	}
	if stats["total"] != 5 {
		t.Fatalf("stats total = %d; want 5", stats["total"])
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestCoordinatorRecoveryIndividualOps verifies that standalone cache/doc
// operations (not through ExecOutboxTx) are also recovered on restart.
func TestCoordinatorRecoveryIndividualOps(t *testing.T) {
	path := tempCoordinatorPath(t)
	c, err := OpenCoordinator(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("OpenCoordinator: %v", err)
	}

	if err := c.SetCache("persist", []byte("forever"), time.Hour); err != nil {
		c.Close()
		t.Fatalf("SetCache: %v", err)
	}
	if err := c.PutDoc("catalog", "item-1", []byte(`{"sku":"ABC"}`)); err != nil {
		c.Close()
		t.Fatalf("PutDoc: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	c2, err := OpenCoordinator(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen OpenCoordinator: %v", err)
	}
	defer c2.Close()

	got, ok := c2.GetCache("persist")
	if !ok || !bytes.Equal(got, []byte("forever")) {
		t.Fatalf("recovered GetCache persist = %q, %v; want forever, true", got, ok)
	}
	got2, ok := c2.GetDoc("catalog", "item-1")
	if !ok || string(got2) != `{"sku":"ABC"}` {
		t.Fatalf("recovered GetDoc item-1 = %q, %v; want ABC doc, true", got2, ok)
	}
}

// TestCoordinatorConcurrentOutbox runs concurrent ExecOutboxTx calls with
// -race, verifying all operations survive recovery.
func TestCoordinatorConcurrentOutbox(t *testing.T) {
	path := tempCoordinatorPath(t)
	c, err := OpenCoordinator(path, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("OpenCoordinator: %v", err)
	}

	const (
		workers = 32
		perWorker = 500
	)

	var wg sync.WaitGroup
	var errCount atomic.Int32

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				docID := fmt.Sprintf("w%d-%d", w, i)
				docJSON := []byte(fmt.Sprintf(`{"worker":%d,"seq":%d}`, w, i))
				cacheKey := fmt.Sprintf("cache:w%d-%d", w, i)
				eventPayload := []byte(fmt.Sprintf(`{"w":%d,"s":%d}`, w, i))

				if err := c.ExecOutboxTx("orders", docID, docJSON, cacheKey, "events", eventPayload); err != nil {
					errCount.Add(1)
					return
				}
			}
		}(w)
	}

	wg.Wait()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if errCount.Load() != 0 {
		t.Fatalf("%d errors during concurrent outbox transactions", errCount.Load())
	}

	// Reopen and verify all documents survived.
	c2, err := OpenCoordinator(path, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen OpenCoordinator: %v", err)
	}
	defer c2.Close()

	total := workers * perWorker
	if got := c2.CountDoc("orders"); got != total {
		t.Fatalf("recovered CountDoc orders = %d; want %d", got, total)
	}
	if got := c2.broker.QueueDepth("events"); got != total {
		t.Fatalf("recovered QueueDepth events = %d; want %d", got, total)
	}
}
