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
)
