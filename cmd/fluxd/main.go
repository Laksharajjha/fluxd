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
