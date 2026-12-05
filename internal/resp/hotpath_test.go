package resp

import (
	"fmt"
	"strings"
	"testing"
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
