// Package resp implements fluxd's native Redis (RESP2) wire protocol TCP
// server.
//
// It speaks RESP2 over TCP, supports pipelined commands, and dispatches to
// the unified Coordinator.  All command names are case-insensitive.
//
// RESP2 framing
//
//   * Client → server: arrays of bulk strings:
//     *<count>\r\n$<len>\r\n<data>\r\n...
//
//   * Server → client:
//     +OK\r\n              simple string
//     -ERR message\r\n     error
//     :<n>\r\n             integer
//     $<len>\r\n<data>\r\n bulk string ($-1\r\n = null)
//     *<count>\r\n...      array
//
// Pipelining
//
//   * The server reads complete RESP2 arrays from a bufio.Reader, executes
//     each command, and writes responses to a bufio.Writer.  Multiple
//     commands can be sent on one connection without waiting for responses
//     (pipelining); responses are written in order and flushed only once the
//     read buffer is drained (or the write buffer fills), so a pipelined
//     batch costs one write(2) while a lone command is still flushed
//     immediately.
//
// Concurrency
//
//   * Each connection runs in its own goroutine.  Command handlers delegate
//     to the Coordinator, which manages its own locking.  No connection-level
//     state is shared.
//
// Systems design notes
//
//   * RESP2 was chosen because it is trivial to parse (length-prefixed),
//     widely understood (redis-cli, redis-py, memtier_benchmark), and has
//     minimal per-command overhead — critical for the 1M+ ops/sec target.
//
//   * Buffered reads/writes reduce syscall frequency by ~10-100x compared
//     to per-message read(2)/write(2), matching the WAL's group-commit
//     philosophy.
//
//   * Command dispatch is synchronous per connection: a slow command blocks
//     only that connection, not the whole server.  For higher throughput,
//     run multiple fluxd instances behind a load balancer.
package resp

import (
	"net"
	"sync"
	"time"

	"github.com/Laksharajjha/fluxd/internal/broker"
)

// CommandHandler is implemented by the Coordinator to dispatch commands.
//
// Aliasing contract: []byte arguments (values, documents, payloads) alias a
// per-connection buffer that is reused for the next command.  They are only
// valid for the duration of the call; implementations must copy any bytes
// they retain.  (The cache, docstore, and broker all do.)
type CommandHandler interface {
	SetCache(key string, val []byte, ttl time.Duration) error
	GetCache(key string) ([]byte, bool)
	DelCache(key string) error
	IncrCache(key string, delta int64) (int64, error)
	PutDoc(table, id string, jsonDoc []byte) error
	GetDoc(table, id string) ([]byte, bool)
	QueryDoc(table, field, value string) ([][]byte, error)
	CountDoc(table string) int
	PublishQueue(queue string, payload []byte) (string, error)
	ConsumeQueue(queue string, visibilityTimeout time.Duration) (*broker.Message, bool)
	AckQueue(queue, msgID string) error
	NackQueue(queue, msgID string) error
	ExecOutboxTx(table, docID string, docJSON []byte, invalidateCacheKey, publishQueue string, eventPayload []byte) error
	Stats() map[string]uint64
}

// Server is a RESP2 TCP server backed by a CommandHandler.
type Server struct {
	handler  CommandHandler
	addr     string
	listener net.Listener
	done     chan struct{}
	once     sync.Once
}

// NewServer creates a RESP2 server listening on addr.
func NewServer(addr string, handler CommandHandler) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Server{
		handler:  handler,
		addr:     addr,
		listener: ln,
		done:     make(chan struct{}),
	}, nil
}

// Addr returns the listener's address.
func (s *Server) Addr() string {
	return s.listener.Addr().String()
}
