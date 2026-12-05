package resp

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Laksharajjha/fluxd/internal/tx"
)

// mockHandler implements CommandHandler for testing.
type mockHandler struct {
	c   *tx.Coordinator
	mu  sync.Mutex
	calls atomic.Int32
}

func newMockHandler(t *testing.T) *mockHandler {
	path := t.TempDir() + "/resp.wal"
	c, err := tx.OpenCoordinator(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("OpenCoordinator: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return &mockHandler{c: c}
}

func (m *mockHandler) SetCache(key string, val []byte, ttl time.Duration) error {
	m.calls.Add(1)
	return m.c.SetCache(key, val, ttl)
}
func (m *mockHandler) GetCache(key string) ([]byte, bool) {
	m.calls.Add(1)
	return m.c.GetCache(key)
}
func (m *mockHandler) DelCache(key string) error {
	m.calls.Add(1)
	return m.c.DelCache(key)
}
