package resp

import (
	"sync"
	"sync/atomic"

	"github.com/Laksharajjha/fluxd/internal/tx"
)

// mockHandler implements CommandHandler for testing.
type mockHandler struct {
	c   *tx.Coordinator
	mu  sync.Mutex
	calls atomic.Int32
}
