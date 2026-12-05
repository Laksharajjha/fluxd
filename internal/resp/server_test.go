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
