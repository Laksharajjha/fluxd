package resp

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Laksharajjha/fluxd/internal/broker"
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
func (m *mockHandler) IncrCache(key string, delta int64) (int64, error) {
	m.calls.Add(1)
	return m.c.IncrCache(key, delta)
}
func (m *mockHandler) PutDoc(table, id string, jsonDoc []byte) error {
	m.calls.Add(1)
	return m.c.PutDoc(table, id, jsonDoc)
}
func (m *mockHandler) GetDoc(table, id string) ([]byte, bool) {
	m.calls.Add(1)
	return m.c.GetDoc(table, id)
}
func (m *mockHandler) QueryDoc(table, field, value string) ([][]byte, error) {
	m.calls.Add(1)
	return m.c.QueryDoc(table, field, value)
}
func (m *mockHandler) CountDoc(table string) int {
	m.calls.Add(1)
	return m.c.CountDoc(table)
}
func (m *mockHandler) PublishQueue(queue string, payload []byte) (string, error) {
	m.calls.Add(1)
	return m.c.PublishQueue(queue, payload)
}
func (m *mockHandler) ConsumeQueue(queue string, visibilityTimeout time.Duration) (*broker.Message, bool) {
	m.calls.Add(1)
	msg, ok := m.c.ConsumeQueue(queue, visibilityTimeout)
	if !ok || msg == nil {
		return nil, false
	}
	return msg, true
}
func (m *mockHandler) AckQueue(queue, msgID string) error {
	m.calls.Add(1)
	return m.c.AckQueue(queue, msgID)
}
func (m *mockHandler) NackQueue(queue, msgID string) error {
	m.calls.Add(1)
	return m.c.NackQueue(queue, msgID)
}
func (m *mockHandler) ExecOutboxTx(table, docID string, docJSON []byte, invalidateCacheKey, publishQueue string, eventPayload []byte) error {
	m.calls.Add(1)
	return m.c.ExecOutboxTx(table, docID, docJSON, invalidateCacheKey, publishQueue, eventPayload)
}
func (m *mockHandler) Stats() map[string]uint64 {
	return m.c.Stats()
}

// respConn wraps a net.Conn with RESP2 read/write helpers.
type respConn struct {
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer
}

func newRespConn(t *testing.T, addr string) *respConn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return &respConn{
		conn:   conn,
		reader: bufio.NewReaderSize(conn, 64*1024),
		writer: bufio.NewWriterSize(conn, 64*1024),
	}
}

func (rc *respConn) close() {
	rc.conn.Close()
}

func (rc *respConn) sendCommand(args ...string) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, arg := range args {
		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
	}
	_, err := rc.writer.WriteString(sb.String())
	if err != nil {
		return err
	}
	return rc.writer.Flush()
}

func (rc *respConn) readResponse() (string, error) {
	line, err := rc.reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

// readBulk reads a complete bulk string response ($<len>\r\n<data>\r\n)
// starting from the header line.
func (rc *respConn) readBulk() (string, error) {
	header, err := rc.readResponse()
	if err != nil {
		return "", err
	}
	if header == "$-1" {
		return "", nil
	}
	n, err := strconv.Atoi(header[1:])
	if err != nil {
		return "", err
	}
	data := make([]byte, n)
	if _, err := ioReadFull(rc.reader, data); err != nil {
		return "", err
	}
	// consume \r\n
	rc.reader.ReadString('\n')
	return string(data), nil
}

func ioReadFull(r *bufio.Reader, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// sendAndReadSimple sends a command and reads one line response.
func (rc *respConn) sendAndReadSimple(args ...string) (string, error) {
	if err := rc.sendCommand(args...); err != nil {
		return "", err
	}
	return rc.readResponse()
}

// TestRESPPing verifies PING → PONG.
func TestRESPPing(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	resp, err := conn.sendAndReadSimple("PING")
	if err != nil {
		t.Fatalf("PING: %v", err)
	}
	if resp != "+PONG" {
		t.Fatalf("PING = %q; want +PONG", resp)
	}
}

// TestRESPConfigGet verifies CONFIG GET: unknown params return an empty
// array (*0, never the null array *-1), and the params redis-benchmark
// probes (save, appendonly) return a key/value pair so it starts without
// warnings.
func TestRESPConfigGet(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	resp, err := conn.sendAndReadSimple("CONFIG", "GET", "no-such-param")
	if err != nil {
		t.Fatalf("CONFIG GET unknown: %v", err)
	}
	if resp != "*0" {
		t.Fatalf("CONFIG GET unknown = %q; want *0", resp)
	}

	for _, tc := range []struct{ param, want string }{
		{"save", ""},
		{"appendonly", "no"},
	} {
		resp, err := conn.sendAndReadSimple("CONFIG", "GET", tc.param)
		if err != nil {
			t.Fatalf("CONFIG GET %s: %v", tc.param, err)
		}
		if resp != "*2" {
			t.Fatalf("CONFIG GET %s header = %q; want *2", tc.param, resp)
		}
		key, err := conn.readBulk()
		if err != nil || key != tc.param {
			t.Fatalf("CONFIG GET %s key = %q, %v", tc.param, key, err)
		}
		val, err := conn.readBulk()
		if err != nil || val != tc.want {
			t.Fatalf("CONFIG GET %s val = %q, %v; want %q", tc.param, val, err, tc.want)
		}
	}
}

// TestRESPSetGetDelIncr verifies cache commands over RESP2.
func TestRESPSetGetDelIncr(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	// SET
	resp, err := conn.sendAndReadSimple("SET", "mykey", "myval")
	if err != nil {
		t.Fatalf("SET: %v", err)
	}
	if resp != "+OK" {
		t.Fatalf("SET = %q; want +OK", resp)
	}

	// GET
	if err := conn.sendCommand("GET", "mykey"); err != nil {
		t.Fatalf("GET send: %v", err)
	}
	val, err := conn.readBulk()
	if err != nil {
		t.Fatalf("GET bulk: %v", err)
	}
	if val != "myval" {
		t.Fatalf("GET bulk = %q; want myval", val)
	}

	// GET missing
	if err := conn.sendCommand("GET", "missing"); err != nil {
		t.Fatalf("GET missing send: %v", err)
	}
	val, err = conn.readBulk()
	if err != nil {
		t.Fatalf("GET missing bulk: %v", err)
	}
	if val != "" {
		t.Fatalf("GET missing bulk = %q; want empty (null)", val)
	}

	// INCR
	if err := conn.sendCommand("INCR", "counter"); err != nil {
		t.Fatalf("INCR send: %v", err)
	}
	resp, err = conn.readResponse()
	if err != nil {
		t.Fatalf("INCR: %v", err)
	}
	if resp != ":1" {
		t.Fatalf("INCR = %q; want :1", resp)
	}

	// DEL
	if err := conn.sendCommand("DEL", "mykey"); err != nil {
		t.Fatalf("DEL send: %v", err)
	}
	resp, err = conn.readResponse()
	if err != nil {
		t.Fatalf("DEL: %v", err)
	}
	if resp != ":1" {
		t.Fatalf("DEL = %q; want :1", resp)
	}
}

// TestRESPDocStore verifies docstore commands over RESP2.
func TestRESPDocStore(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	// DB.PUT
	doc := `{"id":"item-1","sku":"ABC","price":42}`
	if err := conn.sendCommand("DB.PUT", "catalog", "item-1", doc); err != nil {
		t.Fatalf("DB.PUT send: %v", err)
	}
	resp, err := conn.readResponse()
	if err != nil {
		t.Fatalf("DB.PUT: %v", err)
	}
	if resp != "+OK" {
		t.Fatalf("DB.PUT = %q; want +OK", resp)
	}

	// DB.GET
	if err := conn.sendCommand("DB.GET", "catalog", "item-1"); err != nil {
		t.Fatalf("DB.GET send: %v", err)
	}
	val, err := conn.readBulk()
	if err != nil {
		t.Fatalf("DB.GET bulk: %v", err)
	}
	if val != doc {
		t.Fatalf("DB.GET bulk = %q; want %q", val, doc)
	}

	// DB.QUERY
	if err := conn.sendCommand("DB.QUERY", "catalog", "sku", "ABC"); err != nil {
		t.Fatalf("DB.QUERY send: %v", err)
	}
	header, err := conn.readResponse()
	if err != nil {
		t.Fatalf("DB.QUERY header: %v", err)
	}
	if header != "*1" {
		t.Fatalf("DB.QUERY header = %q; want *1", header)
	}
	val, err = conn.readBulk()
	if err != nil {
		t.Fatalf("DB.QUERY item bulk: %v", err)
	}
	if val != doc {
		t.Fatalf("DB.QUERY item = %q; want %q", val, doc)
	}

	// COUNT is not a RESP command, skip.
}

// TestRESPBroker verifies broker commands over RESP2.
func TestRESPBroker(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	// Q.PUB
	if err := conn.sendCommand("Q.PUB", "orders", "order-payload"); err != nil {
		t.Fatalf("Q.PUB send: %v", err)
	}
	msgID, err := conn.readBulk()
	if err != nil {
		t.Fatalf("Q.PUB bulk: %v", err)
	}
	if msgID == "" {
		t.Fatal("Q.PUB returned empty msgID")
	}

	// Q.CONSUME
	if err := conn.sendCommand("Q.CONSUME", "orders", "5000"); err != nil {
		t.Fatalf("Q.CONSUME send: %v", err)
	}
	header, err := conn.readResponse()
	if err != nil {
		t.Fatalf("Q.CONSUME header: %v", err)
	}
	if header != "*3" {
		t.Fatalf("Q.CONSUME header = %q; want *3", header)
	}
	id, _ := conn.readBulk()
	payload, _ := conn.readBulk()
	attempts, _ := conn.readResponse()
	if id != msgID {
		t.Fatalf("Q.CONSUME id = %q; want %q", id, msgID)
	}
	if payload != "order-payload" {
		t.Fatalf("Q.CONSUME payload = %q; want order-payload", payload)
	}
	if attempts != ":1" {
		t.Fatalf("Q.CONSUME attempts = %q; want :1", attempts)
	}

	// Q.ACK
	if err := conn.sendCommand("Q.ACK", "orders", msgID); err != nil {
		t.Fatalf("Q.ACK send: %v", err)
	}
	resp, err := conn.readResponse()
	if err != nil {
		t.Fatalf("Q.ACK: %v", err)
	}
	if resp != "+OK" {
		t.Fatalf("Q.ACK = %q; want +OK", resp)
	}
}

// TestRESPTxExec verifies the outbox transaction command over RESP2.
func TestRESPTxExec(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	doc := `{"id":"order-1","status":"paid"}`
	event := `{"event":"order_paid","order_id":"order-1"}`
	if err := conn.sendCommand("TX.EXEC", "orders", "order-1", doc, "cache:order-1", "events", event); err != nil {
		t.Fatalf("TX.EXEC send: %v", err)
	}
	resp, err := conn.readResponse()
	if err != nil {
		t.Fatalf("TX.EXEC: %v", err)
	}
	if resp != "+OK" {
		t.Fatalf("TX.EXEC = %q; want +OK", resp)
	}
}

// TestRESPInfo verifies INFO command.
func TestRESPInfo(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	if err := conn.sendCommand("INFO"); err != nil {
		t.Fatalf("INFO send: %v", err)
	}
	val, err := conn.readBulk()
	if err != nil {
		t.Fatalf("INFO bulk: %v", err)
	}
	if !strings.Contains(val, "fluxd_stats") {
		t.Fatalf("INFO = %q; want fluxd_stats", val)
	}
}

// TestRESPSPipeline verifies pipelined commands over a single connection.
func TestRESPSPipeline(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	// Send 5 pipelined commands.
	cmds := [][]string{
		{"PING"},
		{"SET", "pipe-key", "pipe-val"},
		{"GET", "pipe-key"},
		{"INCR", "pipe-counter"},
		{"INFO"},
	}
	for _, cmd := range cmds {
		if err := conn.sendCommand(cmd...); err != nil {
			t.Fatalf("pipeline send %v: %v", cmd, err)
		}
	}

	// Read 5 responses.
	// PING
	resp, err := conn.readResponse()
	if err != nil {
		t.Fatalf("pipeline PING: %v", err)
	}
	if resp != "+PONG" {
		t.Fatalf("pipeline PING = %q; want +PONG", resp)
	}

	// SET
	resp, err = conn.readResponse()
	if err != nil {
		t.Fatalf("pipeline SET: %v", err)
	}
	if resp != "+OK" {
		t.Fatalf("pipeline SET = %q; want +OK", resp)
	}

	// GET
	val, err := conn.readBulk()
	if err != nil {
		t.Fatalf("pipeline GET bulk: %v", err)
	}
	if val != "pipe-val" {
		t.Fatalf("pipeline GET bulk = %q; want pipe-val", val)
	}

	// INCR
	resp, err = conn.readResponse()
	if err != nil {
		t.Fatalf("pipeline INCR: %v", err)
	}
	if resp != ":1" {
		t.Fatalf("pipeline INCR = %q; want :1", resp)
	}

	// INFO
	val, err = conn.readBulk()
	if err != nil {
		t.Fatalf("pipeline INFO bulk: %v", err)
	}
	if !strings.Contains(val, "fluxd_stats") {
		t.Fatalf("pipeline INFO = %q; want fluxd_stats", val)
	}
}

// TestRESPConcurrentConnections runs multiple concurrent connections with -race.
func TestRESPConcurrentConnections(t *testing.T) {
	h := newMockHandler(t)
	srv, err := NewServer("127.0.0.1:0", h)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	defer srv.Close()

	const conns = 16
	const opsPerConn = 100

	var wg sync.WaitGroup
	var errCount atomic.Int32

	for c := 0; c < conns; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			conn := newRespConn(t, srv.Addr())
			defer conn.close()

			for i := 0; i < opsPerConn; i++ {
				key := fmt.Sprintf("c%d-%d", c, i)
				if _, err := conn.sendAndReadSimple("SET", key, fmt.Sprintf("val-%d", i)); err != nil {
					errCount.Add(1)
					return
				}
				if _, err := conn.sendAndReadSimple("GET", key); err != nil {
					errCount.Add(1)
					return
				}
			}
		}(c)
	}

	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("%d errors during concurrent connections", errCount.Load())
	}
}
