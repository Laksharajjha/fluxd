// fluxd is the unified embedded database, message broker, and TTL cache daemon.
//
// Usage:
//
//	fluxd --resp-addr :6380 --http-addr :8080 --wal ./data/fluxd.wal --flush-ms 2
//
// Architecture
//
//   * A single WAL file is shared by all engines (cache, docstore, broker),
//     providing write-ahead durability and crash recovery for the entire system.
//
//   * The RESP2 TCP server speaks the Redis wire protocol for cache, docstore,
//     broker, and outbox commands.
//
//   * The HTTP server hosts the embedded web console and a JSON API for
//     stats and ad-hoc command execution.
//
//   * On SIGINT/SIGTERM, all components shut down gracefully: the WAL is
//     flushed and synced, background goroutines stop, and files close.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Laksharajjha/fluxd/internal/resp"
	"github.com/Laksharajjha/fluxd/internal/tx"
	"github.com/Laksharajjha/fluxd/internal/ui"
)

// statsJSON is the shape returned by GET /api/stats.
type statsJSON struct {
	Total   uint64            `json:"total"`
	Cache   uint64            `json:"cache"`
	DB      uint64            `json:"db"`
	Queue   uint64            `json:"queue"`
	Tx      uint64            `json:"tx"`
	WALSize int64             `json:"wal_size"`
	Tables  map[string]int    `json:"tables"`
	Queues  map[string]queueStats `json:"queues"`
}

type queueStats struct {
	Ready   int `json:"ready"`
	Inflight int `json:"inflight"`
	DLQ     int `json:"dlq"`
}

// execRequest is the shape accepted by POST /api/exec.
type execRequest struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
}

// execResponse is the shape returned by POST /api/exec.
type execResponse struct {
	OK    bool   `json:"ok"`
	Data  string `json:"data,omitempty"`
	Error string `json:"error,omitempty"`
}

func main() {
	respAddr := flag.String("resp-addr", ":6380", "RESP2 TCP listen address")
	httpAddr := flag.String("http-addr", ":8080", "HTTP listen address")
	walPath := flag.String("wal", "./data/fluxd.wal", "WAL file path")
	flushMs := flag.Int("flush-ms", 2, "WAL group-commit flush interval in milliseconds")
	flag.Parse()

	if *flushMs <= 0 {
		*flushMs = 2
	}
	flushInterval := time.Duration(*flushMs) * time.Millisecond

	// Open the shared WAL and all engines.
	c, err := tx.OpenCoordinator(*walPath, flushInterval)
	if err != nil {
		log.Fatalf("open coordinator: %v", err)
	}
	defer c.Close()

	// Ensure data directory exists.
	if dir := dirOf(*walPath); dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}

	// Start RESP2 TCP server.
	respSrv, err := resp.NewServer(*respAddr, c)
	if err != nil {
		log.Fatalf("create resp server: %v", err)
	}
	go func() {
		log.Printf("fluxd RESP2 listening on %s", respSrv.Addr())
		if err := respSrv.Serve(); err != nil {
			log.Printf("resp server stopped: %v", err)
		}
	}()

	// Start HTTP server with embedded console + JSON API.
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(ui.IndexHTML))
	})
	mux.HandleFunc("/api/stats", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		stats := c.Stats()
		walSize := walSize(*walPath)
		tables := tableCounts(c)
		queues := queueCounts(c)

		resp := statsJSON{
			Total:   stats["total"],
			Cache:   stats["cache"],
			DB:      stats["db"],
			Queue:   stats["queue"],
			Tx:      stats["tx"],
			WALSize: walSize,
			Tables:  tables,
			Queues:  queues,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/api/exec", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, execResponse{OK: false, Error: "bad request"})
			return
		}

		// Accept either a JSON body or a raw RESP2 body.
		var out execResponse
		if strings.TrimSpace(string(body))[0] == '{' {
			var req execRequest
			if err := json.Unmarshal(body, &req); err != nil {
				writeJSON(w, http.StatusBadRequest, execResponse{OK: false, Error: "invalid JSON"})
				return
			}
			out = execCommand(c, req.Command, req.Args)
		} else {
			// Raw RESP2 array body.
			argsBytes, err := parseRESPBody(body)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, execResponse{OK: false, Error: "invalid RESP2: " + err.Error()})
				return
			}
			if len(argsBytes) == 0 {
				writeJSON(w, http.StatusBadRequest, execResponse{OK: false, Error: "empty command"})
				return
			}
			args := make([]string, 0, len(argsBytes))
			for _, a := range argsBytes {
				args = append(args, string(a))
			}
			out = execCommand(c, strings.ToUpper(args[0]), args[1:])
		}

		status := http.StatusOK
		if !out.OK {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, out)
	})

	httpSrv := &http.Server{
		Addr:         *httpAddr,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("fluxd HTTP listening on %s", *httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("http server stopped: %v", err)
		}
	}()

	// Periodic throughput ticker: logs live ops/sec every 2 seconds, but only
	// when TotalOps has increased since the last tick.  Zero per-request
	// logging overhead.
	var lastTotal uint64
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			stats := c.Stats()
			total := stats["total"]
			if total == lastTotal {
				continue
			}
			delta := total - lastTotal
			lastTotal = total
			log.Printf("[fluxd] ops/sec=%d total=%d cache=%d db=%d queue=%d tx=%d",
				delta/2, total, stats["cache"], stats["db"], stats["queue"], stats["tx"])
		}
	}()

	// Graceful shutdown on SIGINT/SIGTERM.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("fluxd shutting down...")

	_ = httpSrv.Close()
	_ = respSrv.Close()
	_ = c.Close()
	log.Println("fluxd stopped")
}

// dirOf returns the directory portion of a path.
func dirOf(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[:i]
		}
	}
	return ""
}

// walSize returns the current WAL file size in bytes.
func walSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// tableCounts returns document counts per table.
func tableCounts(c *tx.Coordinator) map[string]int {
	// This is best-effort: the coordinator doesn't expose table names directly.
	// In a production system, the DocStore would expose a ListTables method.
	return map[string]int{}
}

// queueCounts returns ready/inflight/DLQ counts per queue.
func queueCounts(c *tx.Coordinator) map[string]queueStats {
	// Best-effort: the coordinator doesn't expose queue names directly.
	return map[string]queueStats{}
}

// execCommand executes a single command against the coordinator.
func execCommand(c *tx.Coordinator, cmd string, args []string) execResponse {
	switch cmd {
	case "PING":
		return execResponse{OK: true, Data: "PONG"}

	case "SET":
		if len(args) < 2 {
			return execResponse{OK: false, Error: "wrong number of arguments for SET"}
		}
		ttl := time.Duration(0)
		if len(args) >= 4 && strings.ToUpper(args[2]) == "EX" {
			sec, err := strconv.Atoi(args[3])
			if err != nil {
				return execResponse{OK: false, Error: "invalid expire time"}
			}
			ttl = time.Duration(sec) * time.Second
		}
		if err := c.SetCache(args[0], []byte(args[1]), ttl); err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: "OK"}

	case "GET":
		if len(args) < 1 {
			return execResponse{OK: false, Error: "wrong number of arguments for GET"}
		}
		val, ok := c.GetCache(args[0])
		if !ok {
			return execResponse{OK: true, Data: ""}
		}
		return execResponse{OK: true, Data: string(val)}

	case "DEL":
		if len(args) < 1 {
			return execResponse{OK: false, Error: "wrong number of arguments for DEL"}
		}
		if err := c.DelCache(args[0]); err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: "1"}

	case "INCR":
		if len(args) < 1 {
			return execResponse{OK: false, Error: "wrong number of arguments for INCR"}
		}
		n, err := c.IncrCache(args[0], 1)
		if err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: strconv.FormatInt(n, 10)}

	case "DB.PUT":
		if len(args) < 3 {
			return execResponse{OK: false, Error: "wrong number of arguments for DB.PUT"}
		}
		if err := c.PutDoc(args[0], args[1], []byte(args[2])); err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: "OK"}

	case "DB.GET":
		if len(args) < 2 {
			return execResponse{OK: false, Error: "wrong number of arguments for DB.GET"}
		}
		val, ok := c.GetDoc(args[0], args[1])
		if !ok {
			return execResponse{OK: true, Data: ""}
		}
		return execResponse{OK: true, Data: string(val)}

	case "DB.QUERY":
		if len(args) < 3 {
			return execResponse{OK: false, Error: "wrong number of arguments for DB.QUERY"}
		}
		docs, err := c.QueryDoc(args[0], args[1], args[2])
		if err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: fmt.Sprintf("%d documents", len(docs))}

	case "Q.PUB":
		if len(args) < 2 {
			return execResponse{OK: false, Error: "wrong number of arguments for Q.PUB"}
		}
		msgID, err := c.PublishQueue(args[0], []byte(args[1]))
		if err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: msgID}

	case "Q.CONSUME":
		if len(args) < 2 {
			return execResponse{OK: false, Error: "wrong number of arguments for Q.CONSUME"}
		}
		timeoutMs, err := strconv.Atoi(args[1])
		if err != nil {
			return execResponse{OK: false, Error: "invalid timeout"}
		}
		msg, ok := c.ConsumeQueue(args[0], time.Duration(timeoutMs)*time.Millisecond)
		if !ok || msg == nil {
			return execResponse{OK: true, Data: "nil"}
		}
		return execResponse{OK: true, Data: fmt.Sprintf("%s:%s:%d", msg.ID, string(msg.Payload), msg.Attempts)}

	case "Q.ACK":
		if len(args) < 2 {
			return execResponse{OK: false, Error: "wrong number of arguments for Q.ACK"}
		}
		if err := c.AckQueue(args[0], args[1]); err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: "OK"}

	case "Q.NACK":
		if len(args) < 2 {
			return execResponse{OK: false, Error: "wrong number of arguments for Q.NACK"}
		}
		if err := c.NackQueue(args[0], args[1]); err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: "OK"}

	case "TX.EXEC":
		if len(args) < 6 {
			return execResponse{OK: false, Error: "wrong number of arguments for TX.EXEC"}
		}
		if err := c.ExecOutboxTx(args[0], args[1], []byte(args[2]), args[3], args[4], []byte(args[5])); err != nil {
			return execResponse{OK: false, Error: err.Error()}
		}
		return execResponse{OK: true, Data: "OK"}

	case "INFO":
		stats := c.Stats()
		var sb strings.Builder
		for k, v := range stats {
			fmt.Fprintf(&sb, "%s:%d\r\n", k, v)
		}
		return execResponse{OK: true, Data: sb.String()}

	default:
		return execResponse{OK: false, Error: "unknown command " + cmd}
	}
}

// parseRESPBody parses a raw RESP2 array body into a slice of arguments.
func parseRESPBody(body []byte) ([][]byte, error) {
	return respParseRESPArray(body)
}

// writeJSON writes a JSON response.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// respParseRESPArray is a minimal RESP2 array parser for HTTP POST bodies.
// It is duplicated here (rather than importing unexported resp functions)
// to keep the HTTP API independent of the TCP server package.
func respParseRESPArray(body []byte) ([][]byte, error) {
	r := strings.NewReader(string(body))
	var args [][]byte

	// Read the array header (*<count>\r\n)
	line, err := readRESPLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, fmt.Errorf("invalid array count: %w", err)
	}
	if count < 0 {
		return nil, nil
	}

	args = make([][]byte, 0, count)
	for i := 0; i < count; i++ {
		bulk, err := respReadRESPBulk(r)
		if err != nil {
			return nil, err
		}
		args = append(args, bulk)
	}
	return args, nil
}

func readRESPLine(r *strings.Reader) (string, error) {
	var sb strings.Builder
	for {
		ch, _, err := r.ReadRune()
		if err != nil {
			return sb.String(), err
		}
		if ch == '\n' {
			break
		}
		if ch != '\r' {
			sb.WriteRune(ch)
		}
	}
	return sb.String(), nil
}

func respReadRESPBulk(r *strings.Reader) ([]byte, error) {
	line, err := readRESPLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '$' {
		return nil, fmt.Errorf("expected bulk string, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, fmt.Errorf("invalid bulk length: %w", err)
	}
	if n < 0 {
		return nil, nil
	}
	data := make([]byte, n)
	for i := 0; i < n; i++ {
		ch, _, err := r.ReadRune()
		if err != nil {
			return nil, err
		}
		data[i] = byte(ch)
	}
	// Read trailing \r\n
	for i := 0; i < 2; i++ {
		_, _, err := r.ReadRune()
		if err != nil {
			return nil, err
		}
	}
	return data, nil
}
