// cmd/bench is a fluxd benchmarking tool that fires concurrent pipelined
// RESP2 TCP requests and prints a Markdown scorecard.
//
// Usage:
//
//	./bench --addr 127.0.0.1:6380 --workers 64 --pipeline 32 --ops 2000000 --workload cache
//
// Workloads:
//   - cache   — SET/GET/INCR/DEL on cache keys
//   - mixed   — cache + docstore + broker operations
//   - outbox  — TX.EXEC atomic outbox transactions
//
// The benchmark measures wall time, throughput (ops/sec), and p50/p95/p99/p99.9
// latency in microseconds.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "fluxd RESP2 address")
	workers := flag.Int("workers", 64, "number of concurrent worker connections")
	pipeline := flag.Int("pipeline", 32, "pipeline depth per connection")
	ops := flag.Int("ops", 2_000_000, "total operations to execute")
	workload := flag.String("workload", "cache", "workload: cache|mixed|outbox")
	flag.Parse()

	if *workers <= 0 {
		*workers = 64
	}
	if *pipeline <= 0 {
		*pipeline = 32
	}
	if *ops <= 0 {
		*ops = 2_000_000
	}

	var bench Benchmark
	switch *workload {
	case "cache":
		bench = newCacheBench(*addr, *workers, *pipeline, *ops)
	case "mixed":
		bench = newMixedBench(*addr, *workers, *pipeline, *ops)
	case "outbox":
		bench = newOutboxBench(*addr, *workers, *pipeline, *ops)
	default:
		log.Fatalf("unknown workload: %s (use cache|mixed|outbox)", *workload)
	}

	scorecard := bench.Run()
	scorecard.Print()
}

// Benchmark is the interface for workload-specific benchmarks.
type Benchmark interface {
	Run() *Scorecard
}

// Scorecard holds benchmark results.
type Scorecard struct {
	Workload string
	Ops      int
	Workers  int
	Pipeline int

	WallNs    int64
	Latencies []int64 // microseconds
	Errors    int64
}

func (s *Scorecard) Throughput() float64 {
	if s.WallNs == 0 {
		return 0
	}
	return float64(s.Ops) / (float64(s.WallNs) / 1e9)
}

func (s *Scorecard) pct(p float64) float64 {
	if len(s.Latencies) == 0 {
		return 0
	}
	sort.Slice(s.Latencies, func(i, j int) bool { return s.Latencies[i] < s.Latencies[j] })
	idx := int(math.Ceil(p/100.0*float64(len(s.Latencies))) - 1)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(s.Latencies) {
		idx = len(s.Latencies) - 1
	}
	return float64(s.Latencies[idx])
}

func (s *Scorecard) Print() {
	wallSec := float64(s.WallNs) / 1e9
	fmt.Println("## fluxd Benchmark Scorecard")
	fmt.Println()
	fmt.Printf("| Metric | Value |\n")
	fmt.Printf("|--------|-------|\n")
	fmt.Printf("| Workload | %s |\n", s.Workload)
	fmt.Printf("| Total Ops | %d |\n", s.Ops)
	fmt.Printf("| Workers | %d |\n", s.Workers)
	fmt.Printf("| Pipeline Depth | %d |\n", s.Pipeline)
	fmt.Printf("| Wall Time | %.3f s |\n", wallSec)
	fmt.Printf("| Throughput | %.0f ops/sec |\n", s.Throughput())
	fmt.Printf("| Errors | %d |\n", s.Errors)
	fmt.Println()
	fmt.Printf("| Latency (us) | Value |\n")
	fmt.Printf("|--------------|-------|\n")
	fmt.Printf("| p50 | %.1f |\n", s.pct(50))
	fmt.Printf("| p95 | %.1f |\n", s.pct(95))
	fmt.Printf("| p99 | %.1f |\n", s.pct(99))
	fmt.Printf("| p99.9 | %.1f |\n", s.pct(99.9))
	fmt.Println()
}

// conn wraps a net.Conn with RESP2 read/write helpers.
type conn struct {
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer
}

func newConn(addr string) (*conn, error) {
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &conn{
		conn:   c,
		reader: bufio.NewReaderSize(c, 256*1024),
		writer: bufio.NewWriterSize(c, 256*1024),
	}, nil
}

func (c *conn) close() { _ = c.conn.Close() }

func (c *conn) sendPipelined(cmds [][]string) error {
	var sb strings.Builder
	for _, cmd := range cmds {
		sb.WriteString(fmt.Sprintf("*%d\r\n", len(cmd)))
		for _, arg := range cmd {
			sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
		}
	}
	_, err := c.writer.WriteString(sb.String())
	if err != nil {
		return err
	}
	return c.writer.Flush()
}

// readPipelined reads n RESP2 replies.  It returns the number of RESP error
// replies ("-ERR ...") seen and the first such message, so server-side
// failures are never silently counted as successes.  A non-nil error means
// the connection itself failed (I/O or protocol framing).
func (c *conn) readPipelined(n int) (int, string, error) {
	errReplies := 0
	firstErr := ""
	for i := 0; i < n; i++ {
		line, err := c.reader.ReadString('\n')
		if err != nil {
			return errReplies, firstErr, err
		}
		if len(line) == 0 {
			return errReplies, firstErr, io.ErrUnexpectedEOF
		}
		switch line[0] {
		case '-':
			// Error reply: record it so the caller can report it.
			errReplies++
			if firstErr == "" {
				firstErr = strings.TrimRight(line[1:], "\r\n")
			}
		case '+', ':':
			// Simple string or integer: single line, done.
		case '$':
			// Bulk string: read payload + CRLF.
			if err := c.skipBulk(line); err != nil {
				return errReplies, firstErr, err
			}
		case '*':
			// Array: read nested bulk strings or integers.
			nCount, err := strconv.Atoi(strings.TrimRight(line, "\r\n")[1:])
			if err != nil {
				return errReplies, firstErr, err
			}
			for j := 0; j < nCount; j++ {
				itemLine, err := c.reader.ReadString('\n')
				if err != nil {
					return errReplies, firstErr, err
				}
				if len(itemLine) == 0 {
					return errReplies, firstErr, io.ErrUnexpectedEOF
				}
				switch itemLine[0] {
				case '$':
					if err := c.skipBulk(itemLine); err != nil {
						return errReplies, firstErr, err
					}
				case ':':
					// Integer response (e.g., Q.CONSUME attempts). No payload to read.
				default:
					return errReplies, firstErr, fmt.Errorf("unexpected array item type: %q", itemLine)
				}
			}
		default:
			return errReplies, firstErr, fmt.Errorf("unexpected response: %q", line)
		}
	}
	return errReplies, firstErr, nil
}

// skipBulk consumes the payload and trailing CRLF of a bulk string whose
// header line ("$<len>\r\n") has already been read.
func (c *conn) skipBulk(header string) error {
	nLen, err := strconv.Atoi(strings.TrimRight(header, "\r\n")[1:])
	if err != nil {
		return err
	}
	if nLen < 0 {
		return nil // null bulk string
	}
	_, err = c.reader.Discard(nLen + 2)
	return err
}

// ---------------------------------------------------------------- cache bench

type cacheBench struct {
	addr     string
	workers  int
	pipeline int
	ops      int
}

func newCacheBench(addr string, workers, pipeline, ops int) *cacheBench {
	return &cacheBench{addr: addr, workers: workers, pipeline: pipeline, ops: ops}
}

func (b *cacheBench) Run() *Scorecard {
	latencies := make([]int64, b.ops)
	var errors atomic.Int64
	var completed atomic.Int32

	var wg sync.WaitGroup
	opsPerWorker := b.ops / b.workers
	remainder := b.ops % b.workers

	start := time.Now()

	for w := 0; w < b.workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			conn, err := newConn(b.addr)
			if err != nil {
				errors.Add(1)
				fmt.Printf("[worker %d] dial error: %v\n", wid, err)
				return
			}
			defer conn.close()
			reported := false

			n := opsPerWorker
			if wid < remainder {
				n++
			}

			// Pipeline: send pipeline depth at a time, read responses.
			for i := 0; i < n; i += b.pipeline {
				batch := n - i
				if batch > b.pipeline {
					batch = b.pipeline
				}

				cmds := make([][]string, 0, batch)
				for j := 0; j < batch; j++ {
					opIdx := wid*opsPerWorker + i + j
					switch opIdx % 4 {
					case 0:
						cmds = append(cmds, []string{"SET", fmt.Sprintf("k-%d", opIdx), fmt.Sprintf("v-%d", opIdx)})
					case 1:
						cmds = append(cmds, []string{"GET", fmt.Sprintf("k-%d", opIdx)})
					case 2:
						cmds = append(cmds, []string{"INCR", fmt.Sprintf("c-%d", wid)})
					case 3:
						cmds = append(cmds, []string{"DEL", fmt.Sprintf("k-%d", opIdx)})
					}
				}

				t0 := time.Now()
				if err := conn.sendPipelined(cmds); err != nil {
					errors.Add(1)
					fmt.Printf("[worker %d] send error at op %d: %v\n", wid, i, err)
					return
				}
				nErr, firstErr, err := conn.readPipelined(batch)
				if err != nil {
					errors.Add(1)
					fmt.Printf("[worker %d] read error at op %d: %v\n", wid, i, err)
					return
				}
				if nErr > 0 {
					errors.Add(int64(nErr))
					if !reported { // print the first server error reply per worker verbatim
						reported = true
						fmt.Printf("[worker %d] server error reply at op %d (%d in batch): %s\n", wid, i, nErr, firstErr)
					}
				}
				elapsed := time.Since(t0).Microseconds()
				for j := 0; j < batch; j++ {
					idx := wid*opsPerWorker + i + j
					if idx < b.ops {
						latencies[idx] = elapsed / int64(batch)
					}
				}
				completed.Add(int32(batch))
			}
		}(w)
	}

	wg.Wait()
	wallNs := time.Since(start).Nanoseconds()

	// Trim latencies to completed ops.
	actual := int(completed.Load())
	if actual < b.ops {
		latencies = latencies[:actual]
	}

	return &Scorecard{
		Workload:  "cache",
		Ops:       actual,
		Workers:   b.workers,
		Pipeline:  b.pipeline,
		WallNs:    wallNs,
		Latencies: latencies,
		Errors:    errors.Load(),
	}
}

// ---------------------------------------------------------------- mixed bench

type mixedBench struct {
	addr     string
	workers  int
	pipeline int
	ops      int
}

func newMixedBench(addr string, workers, pipeline, ops int) *mixedBench {
	return &mixedBench{addr: addr, workers: workers, pipeline: pipeline, ops: ops}
}

func (b *mixedBench) Run() *Scorecard {
	latencies := make([]int64, b.ops)
	var errors atomic.Int64
	var completed atomic.Int32

	var wg sync.WaitGroup
	opsPerWorker := b.ops / b.workers
	remainder := b.ops % b.workers

	start := time.Now()

	for w := 0; w < b.workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			conn, err := newConn(b.addr)
			if err != nil {
				errors.Add(1)
				fmt.Printf("[worker %d] dial error: %v\n", wid, err)
				return
			}
			defer conn.close()
			reported := false

			n := opsPerWorker
			if wid < remainder {
				n++
			}

			for i := 0; i < n; i += b.pipeline {
				batch := n - i
				if batch > b.pipeline {
					batch = b.pipeline
				}

				cmds := make([][]string, 0, batch)
				for j := 0; j < batch; j++ {
					opIdx := wid*opsPerWorker + i + j
					switch opIdx % 8 {
					case 0:
						cmds = append(cmds, []string{"SET", fmt.Sprintf("k-%d", opIdx), fmt.Sprintf("v-%d", opIdx)})
					case 1:
						cmds = append(cmds, []string{"GET", fmt.Sprintf("k-%d", opIdx)})
					case 2:
						cmds = append(cmds, []string{"INCR", fmt.Sprintf("c-%d", wid)})
					case 3:
						cmds = append(cmds, []string{"DB.PUT", "tbl", fmt.Sprintf("doc-%d", opIdx), fmt.Sprintf(`{"id":"doc-%d","w":%d}`, opIdx, wid)})
					case 4:
						cmds = append(cmds, []string{"DB.GET", "tbl", fmt.Sprintf("doc-%d", opIdx)})
					case 5:
						cmds = append(cmds, []string{"Q.PUB", "q", fmt.Sprintf("payload-%d", opIdx)})
					case 6:
						cmds = append(cmds, []string{"Q.CONSUME", "q", "1000"})
					case 7:
						cmds = append(cmds, []string{"PING"})
					}
				}

				t0 := time.Now()
				if err := conn.sendPipelined(cmds); err != nil {
					errors.Add(1)
					fmt.Printf("[worker %d] send error at op %d: %v\n", wid, i, err)
					return
				}
				nErr, firstErr, err := conn.readPipelined(batch)
				if err != nil {
					errors.Add(1)
					fmt.Printf("[worker %d] read error at op %d: %v\n", wid, i, err)
					return
				}
				if nErr > 0 {
					errors.Add(int64(nErr))
					if !reported { // print the first server error reply per worker verbatim
						reported = true
						fmt.Printf("[worker %d] server error reply at op %d (%d in batch): %s\n", wid, i, nErr, firstErr)
					}
				}
				elapsed := time.Since(t0).Microseconds()
				for j := 0; j < batch; j++ {
					idx := wid*opsPerWorker + i + j
					if idx < b.ops {
						latencies[idx] = elapsed / int64(batch)
					}
				}
				completed.Add(int32(batch))
			}
		}(w)
	}

	wg.Wait()
	wallNs := time.Since(start).Nanoseconds()

	actual := int(completed.Load())
	if actual < b.ops {
		latencies = latencies[:actual]
	}

	return &Scorecard{
		Workload:  "mixed",
		Ops:       actual,
		Workers:   b.workers,
		Pipeline:  b.pipeline,
		WallNs:    wallNs,
		Latencies: latencies,
		Errors:    errors.Load(),
	}
}

// ---------------------------------------------------------------- outbox bench

type outboxBench struct {
	addr     string
	workers  int
	pipeline int
	ops      int
}

func newOutboxBench(addr string, workers, pipeline, ops int) *outboxBench {
	return &outboxBench{addr: addr, workers: workers, pipeline: pipeline, ops: ops}
}

func (b *outboxBench) Run() *Scorecard {
	latencies := make([]int64, b.ops)
	var errors atomic.Int64
	var completed atomic.Int32

	var wg sync.WaitGroup
	opsPerWorker := b.ops / b.workers
	remainder := b.ops % b.workers

	start := time.Now()

	// Pre-create doc IDs to avoid hash collisions.
	idCounter := int64(0)

	for w := 0; w < b.workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			conn, err := newConn(b.addr)
			if err != nil {
				errors.Add(1)
				fmt.Printf("[worker %d] dial error: %v\n", wid, err)
				return
			}
			defer conn.close()
			reported := false

			n := opsPerWorker
			if wid < remainder {
				n++
			}

			for i := 0; i < n; i += b.pipeline {
				batch := n - i
				if batch > b.pipeline {
					batch = b.pipeline
				}

				cmds := make([][]string, 0, batch)
				for j := 0; j < batch; j++ {
					id := atomic.AddInt64(&idCounter, 1)
					docID := fmt.Sprintf("w%d-%d", wid, id)
					docJSON := fmt.Sprintf(`{"id":"%s","worker":%d,"seq":%d}`, docID, wid, id)
					eventPayload := fmt.Sprintf(`{"event":"processed","doc_id":"%s"}`, docID)
					cmds = append(cmds, []string{
						"TX.EXEC",
						"orders",
						docID,
						docJSON,
						fmt.Sprintf("cache:%s", docID),
						"events",
						eventPayload,
					})
				}

				t0 := time.Now()
				if err := conn.sendPipelined(cmds); err != nil {
					errors.Add(1)
					fmt.Printf("[worker %d] send error at op %d: %v\n", wid, i, err)
					return
				}
				nErr, firstErr, err := conn.readPipelined(batch)
				if err != nil {
					errors.Add(1)
					fmt.Printf("[worker %d] read error at op %d: %v\n", wid, i, err)
					return
				}
				if nErr > 0 {
					errors.Add(int64(nErr))
					if !reported { // print the first server error reply per worker verbatim
						reported = true
						fmt.Printf("[worker %d] server error reply at op %d (%d in batch): %s\n", wid, i, nErr, firstErr)
					}
				}
				elapsed := time.Since(t0).Microseconds()
				for j := 0; j < batch; j++ {
					idx := wid*opsPerWorker + i + j
					if idx < b.ops {
						latencies[idx] = elapsed / int64(batch)
					}
				}
				completed.Add(int32(batch))
			}
		}(w)
	}

	wg.Wait()
	wallNs := time.Since(start).Nanoseconds()

	actual := int(completed.Load())
	if actual < b.ops {
		latencies = latencies[:actual]
	}

	return &Scorecard{
		Workload:  "outbox",
		Ops:       actual,
		Workers:   b.workers,
		Pipeline:  b.pipeline,
		WallNs:    wallNs,
		Latencies: latencies,
		Errors:    errors.Load(),
	}
}
