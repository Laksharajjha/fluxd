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
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Laksharajjha/fluxd/internal/codec"
)

const (
	// bufSize is the bufio.Writer capacity: 256 KB.
	bufSize = 256 * 1024

	// flushThreshold triggers an immediate flush once buffered bytes exceed
	// 128 KB, so large bursts do not sit unflushed indefinitely.
	flushThreshold = 128 * 1024
)

// WAL is an append-only, crash-safe log of codec.Record frames.
type WAL struct {
	mu      sync.Mutex
	file    *os.File
	buf     *bufio.Writer
	path    string

	// validOffset is the byte offset just after the last fully-valid frame.
	// It is the resume point for appends and the truncation target during
	// crash recovery.
	validOffset int64

	// syncOnFlush, when true, calls file.Sync() (fsync) on every background
	// flush for full durability.  Defaults to false (page-cache only).
	syncOnFlush bool

	done   chan struct{}   // closed by Close to stop the flusher goroutine
	once   sync.Once       // guarantees Close runs once
	closed bool            // set once Close begins

	// Replay support.  Open replays every valid frame from byte 0.
	Records   []codec.Record                    // replayed records, in order
	ReplayFunc func(codec.Record) error          // optional per-record replay callback
}

// Open opens (or creates) the WAL at path, replays all valid frames from byte
// 0, performs self-healing crash recovery on a torn tail, and starts the
// background group-commit flusher ticking every flushInterval.
func Open(path string, flushInterval time.Duration) (*WAL, error) {
	// Auto-create the parent directory so a fresh checkout can run with the
	// default --wal ./data/fluxd.wal without a manual mkdir.
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}

	w := &WAL{
		file:   f,
		path:   path,
		buf:    bufio.NewWriterSize(f, bufSize),
		done:   make(chan struct{}),
	}

	// Replay every valid frame from byte 0, healing any torn tail.
	if err := w.replay(); err != nil {
		f.Close()
		return nil, err
	}

	// Start the background group-commit flusher (skip when interval <= 0,
	// e.g. tests that only care about replay).
	if flushInterval > 0 {
		go w.flusher(flushInterval)
	}

	return w, nil
}

// replay reads frames from byte 0 until EOF or a torn/corrupt tail, tracking
// validOffset after each valid frame.  On a torn tail it truncates the file
// back to validOffset and seeks there so appends resume safely.
func (w *WAL) replay() error {
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	var validOffset int64
	for {
		rec, err := codec.Decode(w.file)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break // clean end of the valid log
			}
			// Torn tail: partial write, corrupt frame, or garbage length
			// header.  Stop replay and self-heal below.
			if errors.Is(err, io.ErrUnexpectedEOF) ||
				errors.Is(err, codec.ErrCorruptFrame) ||
				errors.Is(err, codec.ErrFrameTooLarge) {
				break
			}
			return err // unexpected real error (e.g. disk failure)
		}

		// Frame fully valid: advance the high-water mark to the current file
		// offset, which is exactly the byte after this frame.
		validOffset, _ = w.file.Seek(0, io.SeekCurrent)

		if w.ReplayFunc != nil {
			if err := w.ReplayFunc(rec); err != nil {
				return err
			}
		}
		w.Records = append(w.Records, rec)
	}

	// Self-healing crash recovery: if we stopped before the end of the file,
	// the trailing bytes are a torn write.  Truncate them away so the next
	// append starts at the last known-good byte and no valid frame is lost.
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	fileSize, _ := w.file.Seek(0, io.SeekCurrent)
	if validOffset < fileSize {
		if err := w.file.Truncate(validOffset); err != nil {
			return err
		}
	}

	// Resume appending at the last known-good byte.
	if _, err := w.file.Seek(validOffset, io.SeekStart); err != nil {
		return err
	}
	w.validOffset = validOffset
	return nil
}

// Append encodes rec as a codec frame and appends it to the buffered writer.
// If buffered bytes exceed flushThreshold the buffer is flushed immediately so
// large bursts do not sit unflushed.
//
// Hot-path notes: the frame is encoded into a sync.Pool scratch buffer
// *outside* the mutex, so concurrent writers compute CRCs in parallel and the
// critical section is only the memcpy into bufio.Writer.  No per-record frame
// allocation is made in steady state.
func (w *WAL) Append(rec codec.Record) error {
	bp := framePool.Get().(*[]byte)
	frame := codec.AppendEncode((*bp)[:0], rec)

	err := w.AppendEncoded(frame)

	// bufio.Writer.Write copies, so the scratch buffer can be recycled now.
	// Oversized buffers are dropped so one huge record doesn't pin memory.
	if cap(frame) <= maxPooledFrame {
		*bp = frame[:0]
		framePool.Put(bp)
	}
	return err
}

// AppendEncoded appends an already-encoded codec frame (as produced by
// codec.Encode / codec.AppendEncode) to the buffered writer under the mutex.
// The frame is copied; the caller may reuse it after AppendEncoded returns.
// The caller is responsible for frame validity — no re-validation is done.
func (w *WAL) AppendEncoded(frame []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("wal: append on closed WAL")
	}

	if _, err := w.buf.Write(frame); err != nil {
		return err
	}

	if w.buf.Buffered() > flushThreshold {
		if err := w.buf.Flush(); err != nil {
			return err
		}
	}
	return nil
}

// maxPooledFrame caps the capacity of scratch buffers returned to framePool.
const maxPooledFrame = 64 * 1024

// framePool recycles frame-encoding scratch buffers across Append calls.
var framePool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

// flusher is the background group-commit goroutine.  Every flushInterval it
// flushes bufio.Writer to the OS page cache and optionally fsyncs.
func (w *WAL) flusher(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-w.done:
			return
		case <-ticker.C:
			w.mu.Lock()
			if w.closed {
				w.mu.Unlock()
				return
			}
			_ = w.buf.Flush()
			if w.syncOnFlush {
				_ = w.file.Sync()
			}
			w.mu.Unlock()
		}
	}
}

// Close stops the background flusher, flushes remaining buffered bytes,
// syncs to disk, and closes the file.  Safe to call multiple times.
func (w *WAL) Close() error {
	w.once.Do(func() {
		close(w.done)

		w.mu.Lock()
		w.closed = true
		_ = w.buf.Flush()
		_ = w.file.Sync()
		_ = w.file.Close()
		w.mu.Unlock()
	})
	return nil
}

// SetSyncOnFlush enables or disables fsync on every background flush.  Must be
// called before appends begin for the setting to take effect.
func (w *WAL) SetSyncOnFlush(enabled bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.syncOnFlush = enabled
}
