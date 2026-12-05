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
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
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

// Serve accepts connections and serves each in its own goroutine until
// Close is called.
func (s *Server) Serve() error {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.done:
				return nil
			default:
				return err
			}
		}
		go s.handleConn(conn)
	}
}

// Close stops the server and closes the listener.  Safe to call multiple
// times.
func (s *Server) Close() error {
	s.once.Do(func() {
		close(s.done)
	})
	return s.listener.Close()
}

// handleConn reads RESP2 commands from conn, dispatches them, and writes
// responses.  Runs in its own goroutine.
//
// Flush coalescing: replies accumulate in the 64 KB bufio.Writer and are
// flushed only when the read buffer has been drained (reader.Buffered() == 0),
// i.e. right before the next read would block on the socket.  A pipeline of
// N commands that arrives in one TCP read therefore costs one write(2)
// instead of N, while a single non-pipelined command (redis-cli) is still
// flushed immediately because the buffer is empty after parsing it.
func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReaderSize(conn, 65536)
	writer := bufio.NewWriterSize(conn, 65536)
	p := &cmdParser{r: reader}

	// Flush whatever is pending on every exit path (e.g. client half-closed
	// after sending a pipeline: its replies must still be delivered).
	defer writer.Flush()

	for {
		// About to (potentially) block on the network: push out every
		// reply produced so far.  If more pipelined bytes are already
		// buffered, keep going and let replies accumulate.
		if reader.Buffered() == 0 {
			if err := writer.Flush(); err != nil {
				return
			}
		}

		// Read one RESP2 array (command).
		args, err := p.readCommand()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return // clean disconnect
			}
			writeError(writer, "ERR "+err.Error())
			return
		}

		if len(args) == 0 {
			_ = writeRESP(writer, respValue{typ: '-', str: "ERR empty command"})
			continue
		}

		// Dispatch the command.  The command name is upper-cased in place
		// (args live in the per-connection arena) so dispatch can switch on
		// it without allocating.
		cmd := asciiUpperInPlace(args[0])
		response := s.dispatch(cmd, args[1:])

		// Write the response (buffered; flushed by the coalescing logic
		// above or automatically when the 64 KB buffer fills).
		if err := writeRESP(writer, response); err != nil {
			return
		}
	}
}

// RESP value types.
type respValue struct {
	typ   byte // '+', '-', ':', '$', '*'
	str   string
	data  []byte
	num   int
	items []respValue
}

// maxArenaRetain caps the per-connection argument arena kept between
// commands, so one huge value doesn't pin memory for the connection's life.
const maxArenaRetain = 1 << 20 // 1 MB

// cmdParser parses RESP2 command arrays from a bufio.Reader, reusing its
// argument slice and byte arena across commands on the same connection.
//
// The [][]byte returned by readCommand aliases the arena and is only valid
// until the next readCommand call.  This is safe because every
// CommandHandler implementation copies any bytes it retains (see the
// CommandHandler contract).
type cmdParser struct {
	r     *bufio.Reader
	args  [][]byte // reused slice header storage
	ends  []int    // reused arena end offsets, one per arg
	arena []byte   // reused backing storage for all args of one command
}

// readCommand reads one complete RESP2 array of bulk strings.
func (p *cmdParser) readCommand() ([][]byte, error) {
	line, err := p.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	count, err := parseInt(line[1:])
	if err != nil {
		return nil, fmt.Errorf("invalid array count: %w", err)
	}
	if count < 0 {
		return nil, nil // null array
	}

	if cap(p.arena) > maxArenaRetain {
		p.arena = nil
	}
	p.arena = p.arena[:0]
	p.ends = p.ends[:0]

	for i := 0; i < count; i++ {
		if err := p.readBulkInto(); err != nil {
			return nil, err
		}
		p.ends = append(p.ends, len(p.arena))
	}

	// Slice the arena only after all appends are done, since growth may
	// have moved it.
	p.args = p.args[:0]
	prev := 0
	for _, end := range p.ends {
		p.args = append(p.args, p.arena[prev:end:end])
		prev = end
	}
	return p.args, nil
}

// readBulkInto reads a single RESP2 bulk string and appends its payload to
// the arena.  A null bulk string ($-1) is stored as an empty argument.
func (p *cmdParser) readBulkInto() error {
	line, err := p.readLine()
	if err != nil {
		return err
	}
	if len(line) == 0 || line[0] != '$' {
		return fmt.Errorf("expected bulk string, got %q", line)
	}
	n, err := parseInt(line[1:])
	if err != nil {
		return fmt.Errorf("invalid bulk length: %w", err)
	}
	if n < 0 {
		return nil // null bulk string
	}

	// Grow the arena by n+2 (payload + CRLF) and read straight into it.
	start := len(p.arena)
	need := start + n + 2
	if need > cap(p.arena) {
		grown := make([]byte, start, need+need/2)
		copy(grown, p.arena)
		p.arena = grown
	}
	p.arena = p.arena[:need]
	if _, err := io.ReadFull(p.r, p.arena[start:need]); err != nil {
		return err
	}
	if p.arena[need-2] != '\r' || p.arena[need-1] != '\n' {
		return errors.New("expected CRLF after bulk string")
	}
	p.arena = p.arena[:need-2] // drop the CRLF
	return nil
}

// readLine returns the next CRLF-terminated line without the terminator.
// The returned slice aliases the bufio.Reader's buffer and is only valid
// until the next read; callers parse it immediately.
func (p *cmdParser) readLine() ([]byte, error) {
	line, err := p.r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, errors.New("protocol line too long")
		}
		return nil, err
	}
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, nil
}

// parseInt parses a base-10 integer (optionally negative) from b without
// allocating.
func parseInt(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, errors.New("empty integer")
	}
	neg := false
	if b[0] == '-' {
		neg = true
		b = b[1:]
		if len(b) == 0 {
			return 0, errors.New("invalid integer")
		}
	}
	n := 0
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("invalid integer %q", b)
		}
		n = n*10 + int(c-'0')
		if n > 1<<31 {
			return 0, errors.New("integer out of range")
		}
	}
	if neg {
		n = -n
	}
	return n, nil
}

// asciiUpperInPlace upper-cases ASCII letters of b in place and returns b.
func asciiUpperInPlace(b []byte) []byte {
	for i, c := range b {
		if 'a' <= c && c <= 'z' {
			b[i] = c - ('a' - 'A')
		}
	}
	return b
}

// dispatch routes a command to the handler and returns a RESP value.
//
// cmd must already be upper-case.  The switch on string(cmd) is compiled to
// allocation-free comparisons.
func (s *Server) dispatch(cmd []byte, args [][]byte) respValue {
	switch string(cmd) {
	case "PING":
		return respValue{typ: '+', str: "PONG"}

	case "SET":
		if len(args) < 2 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for SET"}
		}
		key := string(args[0])
		val := args[1]
		ttl := time.Duration(0)
		if len(args) >= 4 && strings.ToUpper(string(args[2])) == "EX" {
			sec, err := strconv.Atoi(string(args[3]))
			if err != nil {
				return respValue{typ: '-', str: "ERR invalid expire time"}
			}
			ttl = time.Duration(sec) * time.Second
		}
		if err := s.handler.SetCache(key, val, ttl); err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: '+', str: "OK"}

	case "GET":
		if len(args) < 1 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for GET"}
		}
		val, ok := s.handler.GetCache(string(args[0]))
		if !ok {
			return respValue{typ: '$', num: -1}
		}
		return respValue{typ: '$', data: val}

	case "DEL":
		if len(args) < 1 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for DEL"}
		}
		if err := s.handler.DelCache(string(args[0])); err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: ':', num: 1}

	case "INCR":
		if len(args) < 1 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for INCR"}
		}
		n, err := s.handler.IncrCache(string(args[0]), 1)
		if err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: ':', num: int(n)}

	case "DB.PUT":
		if len(args) < 3 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for DB.PUT"}
		}
		if err := s.handler.PutDoc(string(args[0]), string(args[1]), args[2]); err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: '+', str: "OK"}

	case "DB.GET":
		if len(args) < 2 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for DB.GET"}
		}
		val, ok := s.handler.GetDoc(string(args[0]), string(args[1]))
		if !ok {
			return respValue{typ: '$', num: -1}
		}
		return respValue{typ: '$', data: val}

	case "DB.QUERY":
		if len(args) < 3 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for DB.QUERY"}
		}
		docs, err := s.handler.QueryDoc(string(args[0]), string(args[1]), string(args[2]))
		if err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		items := make([]respValue, 0, len(docs))
		for _, doc := range docs {
			items = append(items, respValue{typ: '$', data: doc})
		}
		return respValue{typ: '*', items: items}

	case "Q.PUB":
		if len(args) < 2 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for Q.PUB"}
		}
		msgID, err := s.handler.PublishQueue(string(args[0]), args[1])
		if err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: '$', data: []byte(msgID)}

	case "Q.CONSUME":
		if len(args) < 2 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for Q.CONSUME"}
		}
		timeoutMs, err := strconv.Atoi(string(args[1]))
		if err != nil {
			return respValue{typ: '-', str: "ERR invalid timeout"}
		}
		msg, ok := s.handler.ConsumeQueue(string(args[0]), time.Duration(timeoutMs)*time.Millisecond)
		if !ok || msg == nil {
			return respValue{typ: '$', num: -1}
		}
		items := []respValue{
			{typ: '$', data: []byte(msg.ID)},
			{typ: '$', data: msg.Payload},
			{typ: ':', num: msg.Attempts},
		}
		return respValue{typ: '*', items: items}

	case "Q.ACK":
		if len(args) < 2 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for Q.ACK"}
		}
		if err := s.handler.AckQueue(string(args[0]), string(args[1])); err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: '+', str: "OK"}

	case "Q.NACK":
		if len(args) < 2 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for Q.NACK"}
		}
		if err := s.handler.NackQueue(string(args[0]), string(args[1])); err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: '+', str: "OK"}

	case "TX.EXEC":
		if len(args) < 6 {
			return respValue{typ: '-', str: "ERR wrong number of arguments for TX.EXEC"}
		}
		if err := s.handler.ExecOutboxTx(
			string(args[0]), string(args[1]), args[2],
			string(args[3]), string(args[4]), args[5],
		); err != nil {
			return respValue{typ: '-', str: "ERR " + err.Error()}
		}
		return respValue{typ: '+', str: "OK"}

	case "INFO":
		stats := s.handler.Stats()
		var sb strings.Builder
		sb.WriteString("fluxd_stats\r\n")
		for k, v := range stats {
			fmt.Fprintf(&sb, "%s:%d\r\n", k, v)
		}
		return respValue{typ: '$', data: []byte(sb.String())}

	case "CONFIG":
		if len(args) >= 1 && strings.ToUpper(string(args[0])) == "GET" {
			// CONFIG GET <param> [<param> ...] returns a flat array of
			// key/value pairs, like Redis.  Unknown params yield an empty
			// array (*0).  redis-benchmark sends "CONFIG GET save" and
			// "CONFIG GET appendonly" on startup and requires a pair (>= 2
			// elements) for each, otherwise it prints
			// "WARNING: Could not fetch server CONFIG".
			//
			// Note: items must be non-nil — a nil slice encodes as the null
			// array (*-1).
			items := []respValue{}
			for _, p := range args[1:] {
				name := strings.ToLower(string(p))
				if val, ok := configDefaults[name]; ok {
					items = append(items,
						respValue{typ: '$', data: []byte(name)},
						respValue{typ: '$', data: []byte(val)},
					)
				}
			}
			return respValue{typ: '*', items: items}
		}
		return respValue{typ: '-', str: "ERR unknown subcommand for CONFIG"}

	default:
		return respValue{typ: '-', str: "ERR unknown command " + string(cmd)}
	}
}

// configDefaults are the read-only values reported by CONFIG GET.  fluxd's
// durability comes from its WAL, not RDB/AOF, so these mirror a Redis with
// snapshots and AOF disabled.  They exist for client compatibility
// (redis-benchmark, redis-cli) only.
var configDefaults = map[string]string{
	"save":       "",
	"appendonly": "no",
}

// writeRESP writes a respValue to the writer in RESP2 format.  It avoids
// fmt and string concatenation so replies don't allocate.
func writeRESP(w *bufio.Writer, v respValue) error {
	switch v.typ {
	case '+', '-':
		_ = w.WriteByte(v.typ)
		_, _ = w.WriteString(v.str)
		_, err := w.WriteString("\r\n")
		return err
	case ':':
		return writeHeader(w, ':', v.num)
	case '$':
		if v.data == nil {
			_, err := w.WriteString("$-1\r\n")
			return err
		}
		if err := writeHeader(w, '$', len(v.data)); err != nil {
			return err
		}
		if _, err := w.Write(v.data); err != nil {
			return err
		}
		_, err := w.WriteString("\r\n")
		return err
	case '*':
		if v.items == nil {
			_, err := w.WriteString("*-1\r\n")
			return err
		}
		if err := writeHeader(w, '*', len(v.items)); err != nil {
			return err
		}
		for _, item := range v.items {
			if err := writeRESP(w, item); err != nil {
				return err
			}
		}
		return nil
	default:
		return errors.New("unknown resp type")
	}
}

// writeHeader writes "<prefix><n>\r\n" using a stack buffer.
func writeHeader(w *bufio.Writer, prefix byte, n int) error {
	var buf [24]byte
	b := append(buf[:0], prefix)
	b = strconv.AppendInt(b, int64(n), 10)
	b = append(b, '\r', '\n')
	_, err := w.Write(b)
	return err
}

// writeError writes an error response and flushes.
func writeError(w *bufio.Writer, msg string) {
	_, _ = w.WriteString("-" + msg + "\r\n")
	_ = w.Flush()
}
