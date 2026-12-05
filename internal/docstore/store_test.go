package docstore

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time")

func tempStorePath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "docstore.log")
}

// TestDocPutGetAndQuery inserts multiple documents across `orders` and
// `users`, verifies Get and Query accuracy.
func TestDocPutGetAndQuery(t *testing.T) {
	path := tempStorePath(t)
	s, err := NewDocStore(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDocStore: %v", err)
	}
	defer s.Close()

	orders := []struct {
		id, status, region string
	}{
		{"ord_1", "pending", "us-east"},
		{"ord_2", "shipped", "us-west"},
		{"ord_3", "pending", "eu-west"},
		{"ord_4", "delivered", "us-east"},
	}
	for _, o := range orders {
		doc := fmt.Sprintf(`{"id":"%s","status":"%s","region":"%s","total":%d}`, o.id, o.status, o.region, 10*(len(o.id)))
		if err := s.Put("orders", o.id, []byte(doc)); err != nil {
			t.Fatalf("Put orders/%s: %v", o.id, err)
		}
	}

	users := []struct {
		id, role, tier string
	}{
		{"user_a", "admin", "gold"},
		{"user_b", "reader", "silver"},
		{"user_c", "admin", "gold"},
	}
	for _, u := range users {
		doc := fmt.Sprintf(`{"id":"%s","role":"%s","tier":"%s"}`, u.id, u.role, u.tier)
		if err := s.Put("users", u.id, []byte(doc)); err != nil {
			t.Fatalf("Put users/%s: %v", u.id, err)
		}
	}

	// Get accuracy.
	got, ok := s.Get("orders", "ord_2")
	if !ok || !bytes.Equal(got, []byte(`{"id":"ord_2","status":"shipped","region":"us-west","total":50}`)) {
		t.Fatalf("Get orders/ord_2 = %q, %v; want shipped doc, true", got, ok)
	}
	if _, ok := s.Get("orders", "missing"); ok {
		t.Fatal("Get missing order should be false")
	}
	if _, ok := s.Get("nonexistent", "anything"); ok {
		t.Fatal("Get from nonexistent table should be false")
	}

	// Query accuracy: orders by status.
	pending, err := s.Query("orders", "status", "pending")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(pending) != 2 {
		t.Fatalf("Query orders status=pending = %d docs; want 2", len(pending))
	}

	shipped, err := s.Query("orders", "status", "shipped")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(shipped) != 1 || string(shipped[0]) != `{"id":"ord_2","status":"shipped","region":"us-west","total":50}` {
		t.Fatalf("Query orders status=shipped = %q; want [ord_2 shipped doc]", shipped)
	}

	// Query accuracy: users by tier.
	gold, err := s.Query("users", "tier", "gold")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(gold) != 2 {
		t.Fatalf("Query users tier=gold = %d docs; want 2", len(gold))
	}

	// Empty result is non-nil empty slice.
	none, err := s.Query("orders", "status", "cancelled")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if none == nil {
		t.Fatal("Query no match should return empty non-nil slice")
	}
	if len(none) != 0 {
		t.Fatalf("Query cancelled = %d docs; want 0", len(none))
	}

	// Count.
	if got := s.Count("orders"); got != 4 {
		t.Fatalf("Count orders = %d; want 4", got)
	}
	if got := s.Count("users"); got != 3 {
		t.Fatalf("Count users = %d; want 3", got)
	}
	if got := s.Count("empty"); got != 0 {
		t.Fatalf("Count empty table = %d; want 0", got)
	}
}

// TestDocUpdateRemovesStaleIndex inserts ord_1 with {"status":"pending"},
// updates ord_1 to {"status":"shipped"}, and proves pending returns 0 results
// while shipped returns ord_1 (no index ghosts).
func TestDocUpdateRemovesStaleIndex(t *testing.T) {
	path := tempStorePath(t)
	s, err := NewDocStore(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDocStore: %v", err)
	}
	defer s.Close()

	if err := s.Put("orders", "ord_1", []byte(`{"status":"pending"}`)); err != nil {
		t.Fatalf("Put pending: %v", err)
	}

	pending, err := s.Query("orders", "status", "pending")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(pending) != 1 || string(pending[0]) != `{"status":"pending"}` {
		t.Fatalf("Query pending before update = %q; want [ord_1 pending doc]", pending)
	}

	// Update the same docID to a different status.
	if err := s.Put("orders", "ord_1", []byte(`{"status":"shipped"}`)); err != nil {
		t.Fatalf("Put shipped: %v", err)
	}

	// The old value must no longer be indexed (no ghost).
	pending, err = s.Query("orders", "status", "pending")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("Query pending after update = %d docs; want 0 (index ghost)", len(pending))
	}

	// The new value must be indexed.
	shipped, err := s.Query("orders", "status", "shipped")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(shipped) != 1 || string(shipped[0]) != `{"status":"shipped"}` {
		t.Fatalf("Query shipped after update = %q; want [ord_1 shipped doc]", shipped)
	}

	// Get must return the latest doc.
	got, ok := s.Get("orders", "ord_1")
	if !ok || !bytes.Equal(got, []byte(`{"status":"shipped"}`)) {
		t.Fatalf("Get ord_1 after update = %q, %v; want shipped doc, true", got, ok)
	}
}

// TestDocWALRecovery persists 5,000 documents, closes WAL, reopens into a
// fresh DocStore, and verifies Count and Query results match 100%.
func TestDocWALRecovery(t *testing.T) {
	path := tempStorePath(t)

	const n = 5_000

	s1, err := NewDocStore(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDocStore: %v", err)
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("doc-%d", i)
		doc := fmt.Sprintf(`{"id":"%s","category":"cat-%d","active":%t}`, id, i%10, i%2 == 0)
		if err := s1.Put("catalog", id, []byte(doc)); err != nil {
			s1.Close()
			t.Fatalf("Put catalog/%s: %v", id, err)
		}
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen into a fresh DocStore; recovery must rebuild everything.
	s2, err := NewDocStore(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen NewDocStore: %v", err)
	}
	defer s2.Close()

	if got := s2.Count("catalog"); got != n {
		t.Fatalf("recovered Count catalog = %d; want %d", got, n)
	}

	// Query by category: cat-3 has exactly n/10 docs.
	cat3, err := s2.Query("catalog", "category", "cat-3")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(cat3) != n/10 {
		t.Fatalf("recovered Query category=cat-3 = %d docs; want %d", len(cat3), n/10)
	}

	// Query by active: active=true has exactly n/2 docs.
	active, err := s2.Query("catalog", "active", "true")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(active) != n/2 {
		t.Fatalf("recovered Query active=true = %d docs; want %d", len(active), n/2)
	}

	// Spot-check a specific doc.
	got, ok := s2.Get("catalog", "doc-42")
	if !ok || string(got) != `{"id":"doc-42","category":"cat-2","active":true}` {
		t.Fatalf("recovered Get doc-42 = %q, %v; want doc-42 cat-2 active=true, true", got, ok)
	}
}

// TestDocConcurrentWritesAndQueries runs 32 goroutines concurrently writing
// and querying across tables with -race.
func TestDocConcurrentWritesAndQueries(t *testing.T) {
	path := tempStorePath(t)

	const (
		goroutines = 32
		opsPer     = 3_000 // ~96k total operations
		keyspace   = 2_000
	)

	s, err := NewDocStore(path, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDocStore: %v", err)
	}

	// Sentinel written before the concurrent phase must survive recovery.
	if err := s.Put("meta", "sentinel", []byte(`{"role":"anchor"}`)); err != nil {
		s.Close()
		t.Fatalf("Put sentinel: %v", err)
	}

	var wg sync.WaitGroup
	var errCount atomic.Int32

	for gi := 0; gi < goroutines; gi++ {
		wg.Add(1)
		go func(gi int) {
			defer wg.Done()
			rng := newLockedRand(int64(gi)*1000000 + time.Now().UnixNano())
			tables := []string{"orders", "users", "products"}
			for i := 0; i < opsPer; i++ {
				table := tables[rng.intn(len(tables))]
				id := fmt.Sprintf("id-%d", rng.intn(keyspace))
				switch rng.intn(4) {
				case 0: // Put
					doc := fmt.Sprintf(`{"table":"%s","id":"%s","g":%d,"seq":%d}`, table, id, gi, i)
					if err := s.Put(table, id, []byte(doc)); err != nil {
						errCount.Add(1)
						return
					}
				case 1: // Get
					s.Get(table, id)
				case 2: // Query
					s.Query(table, "table", table)
				case 3: // Count
					s.Count(table)
				}
			}
		}(gi)
	}

	wg.Wait()
	if errCount.Load() != 0 {
		s.Close()
		t.Fatalf("%d errors during concurrent operations", errCount.Load())
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify sentinel survived recovery.
	s2, err := NewDocStore(path, 1*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen NewDocStore: %v", err)
	}
	defer s2.Close()

	got, ok := s2.Get("meta", "sentinel")
	if !ok || string(got) != `{"role":"anchor"}` {
		t.Fatalf("recovered Get sentinel = %q, %v; want anchor doc, true", got, ok)
	}
	if s2.Count("orders") == 0 && s2.Count("users") == 0 && s2.Count("products") == 0 {
		t.Fatal("expected documents to be recovered after concurrent phase")
	}
}

// TestDocInvalidJSON verifies Put rejects non-object JSON.
func TestDocInvalidJSON(t *testing.T) {
	path := tempStorePath(t)
	s, err := NewDocStore(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDocStore: %v", err)
	}
	defer s.Close()

	if err := s.Put("t", "id1", []byte(`not json`)); err == nil {
		t.Fatal("expected error for invalid JSON")
	}
	if err := s.Put("t", "id2", []byte(`[1,2,3]`)); err == nil {
		t.Fatal("expected error for JSON array")
	}
	if err := s.Put("t", "id3", []byte(`null`)); err == nil {
		t.Fatal("expected error for JSON null")
	}
	if _, ok := s.Get("t", "id1"); ok {
		t.Fatal("failed put should not create a document")
	}
}

// lockedRand is a tiny per-goroutine xorshift RNG to avoid global-source
// contention during the concurrency test.
type lockedRand struct {
	mu    sync.Mutex
	state uint64
}

func newLockedRand(seed int64) *lockedRand {
	state := uint64(seed)
	if state == 0 {
		state = 1
	}
	return &lockedRand{state: state}
}

func (r *lockedRand) intn(n int) int {
	r.mu.Lock()
	r.state ^= r.state << 13
	r.state ^= r.state >> 7
	r.state ^= r.state << 17
	v := r.state
	r.mu.Unlock()
	return int(v % uint64(n))
}
