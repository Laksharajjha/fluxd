package resp

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// encodeCmd encodes one RESP2 command array.
func encodeCmd(args ...string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(a), a)
	}
	return sb.String()
}

func startTestServer(t *testing.T) *Server {
	t.Helper()
	srv, err := NewServer("127.0.0.1:0", newMockHandler(t))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go srv.Serve()
	t.Cleanup(func() { srv.Close() })
	return srv
}

// TestRESPPipelineArenaReuse sends hundreds of SETs with varying value sizes
// in a single write (so they are parsed back-to-back from one read buffer,
// reusing and regrowing the per-connection arena), then GETs them all back.
// Any aliasing bug between the reused arena and stored values shows up as a
// corrupted value.
func TestRESPPipelineArenaReuse(t *testing.T) {
	srv := startTestServer(t)
	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	const n = 500
	val := func(i int) string {
		// Sizes cycle from 1 byte to ~3 KB so the arena grows and shrinks.
		return strings.Repeat(string(rune('a'+i%26)), 1+(i*37)%3000)
	}

	var sb strings.Builder
	for i := 0; i < n; i++ {
		sb.WriteString(encodeCmd("set", fmt.Sprintf("k%d", i), val(i)))
	}
	for i := 0; i < n; i++ {
		sb.WriteString(encodeCmd("GET", fmt.Sprintf("k%d", i)))
	}
	if _, err := conn.conn.Write([]byte(sb.String())); err != nil {
		t.Fatalf("write: %v", err)
	}

	for i := 0; i < n; i++ {
		resp, err := conn.readResponse()
		if err != nil || resp != "+OK" {
			t.Fatalf("SET %d = %q, %v; want +OK", i, resp, err)
		}
	}
	for i := 0; i < n; i++ {
		got, err := conn.readBulk()
		if err != nil {
			t.Fatalf("GET %d: %v", i, err)
		}
		if got != val(i) {
			t.Fatalf("GET k%d corrupted: len=%d want len=%d", i, len(got), len(val(i)))
		}
	}
}

// TestRESPFragmentedCommand delivers one command byte-by-byte-ish across
// several TCP writes.  The parser must block for the rest of the command and
// the reply must still be flushed promptly (no stall waiting for more input).
func TestRESPFragmentedCommand(t *testing.T) {
	srv := startTestServer(t)
	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	raw := encodeCmd("ping")
	for _, chunk := range []string{raw[:1], raw[1:5], raw[5:9], raw[9:]} {
		if _, err := conn.conn.Write([]byte(chunk)); err != nil {
			t.Fatalf("write: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}

	_ = conn.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := conn.readResponse()
	if err != nil || resp != "+PONG" {
		t.Fatalf("fragmented PING = %q, %v; want +PONG", resp, err)
	}
}

// TestRESPSingleCommandNoStall verifies a lone non-pipelined command (the
// redis-cli pattern) gets its reply without the client sending anything else.
func TestRESPSingleCommandNoStall(t *testing.T) {
	srv := startTestServer(t)
	conn := newRespConn(t, srv.Addr())
	defer conn.close()

	for i := 0; i < 3; i++ {
		_ = conn.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		resp, err := conn.sendAndReadSimple("SET", "solo", "v")
		if err != nil || resp != "+OK" {
			t.Fatalf("SET #%d = %q, %v; want +OK", i, resp, err)
		}
	}
}

// TestRESPHalfCloseFlushesPipeline sends a pipeline and immediately
// half-closes the write side.  The server hits EOF while replies are still
// buffered; they must be flushed before the connection closes.
func TestRESPHalfCloseFlushesPipeline(t *testing.T) {
	srv := startTestServer(t)
	c, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	const n = 50
	var sb strings.Builder
	for i := 0; i < n; i++ {
		sb.WriteString(encodeCmd("PING"))
	}
	if _, err := c.Write([]byte(sb.String())); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := c.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	all, err := io.ReadAll(bufio.NewReader(c))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if got := strings.Count(string(all), "+PONG\r\n"); got != n {
		t.Fatalf("got %d PONGs after half-close; want %d", got, n)
	}
}

// TestParseInt covers the allocation-free integer parser.
func TestParseInt(t *testing.T) {
	for in, want := range map[string]int{"0": 0, "7": 7, "123": 123, "-1": -1} {
		got, err := parseInt([]byte(in))
		if err != nil || got != want {
			t.Fatalf("parseInt(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "-", "1a", "99999999999"} {
		if _, err := parseInt([]byte(bad)); err == nil {
			t.Fatalf("parseInt(%q) succeeded; want error", bad)
		}
	}
}
