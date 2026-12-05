package docstore

import (
	"bytes"
	"fmt"
	"path/filepath"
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
