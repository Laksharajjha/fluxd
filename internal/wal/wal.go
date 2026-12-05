// Package wal implements an append-only Write-Ahead Log (WAL) for fluxd.
//
// Every durable mutation is first encoded as a codec frame and appended to
// this log before being applied to the embedded database, message broker, or
// TTL cache.  On restart the WAL is replayed from byte 0 to reconstruct
// state, so committed data survives power loss.
//
// Write performance (why sequential buffered writes + group commit):
//
//   * Per-write syscalls are expensive: each write(2) costs a kernel context
//   switch, a copy to the page cache, and disk-scheduler bookkeeping.  Writing
//   one small frame per syscall can easily be 50x–100x slower than batching.
//
//   * Sequential buffered writes: Append writes into a 256 KB bufio.Writer
//   instead of issuing write(2) per record.  Many small frames are coalesced
//   into a few large sequential writes, which the disk and page cache handle
//   efficiently.
//
//   * Group commit: a background flusher ticks every flushInterval (e.g.
//   2 ms) and flushes bufio.Writer to the OS page cache (optionally
//   file.Sync() / fsync when syncOnFlush is enabled).  Concurrent appends
//   share a single flush syscall rather than each paying for its own.  Data is
//   visible to the page cache immediately (fast), and durability is achieved
//   by the periodic fsync rather than per-write fsync.
//
// Crash recovery (why truncating at validOffset is safe):
//
//   * The file is replayed from byte 0 with codec.Decode.  validOffset tracks
//     the byte offset immediately after the last fully-valid frame.
//
//   * If a torn write (power loss mid-append) leaves a partial or corrupt
//     frame at the tail, Decode returns io.ErrUnexpectedEOF or
//     codec.ErrCorruptFrame (a garbage length header also yields
//     codec.ErrFrameTooLarge).  We stop replay, truncate the file back to
//     validOffset, and resume appending there.
//
//   * This is safe because appends always continue at validOffset: the torn
//     garbage was never acknowledged as committed, and new records simply
//     extend the log after the last known-good byte.  No previously-valid
//     frame is ever overwritten, so subsequent appends and replays remain
//     consistent.
package wal

import (

)

const (
	// bufSize is the bufio.Writer capacity: 256 KB.
	bufSize = 256 * 1024

	// flushThreshold triggers an immediate flush once buffered bytes exceed
	// 128 KB, so large bursts do not sit unflushed indefinitely.
	flushThreshold = 128 * 1024
)
