package wal

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/Laksharajjha/fluxd/internal/codec"
)

// makeRecord builds a unique record for goroutine gi, sequence seq.
func makeRecord(gi, seq int) codec.Record {
	op := codec.OpType((gi % 6) + 1) // cycle through OpCacheSet..OpTxCommit
	payload := []byte(fmt.Sprintf("g%d-%d", gi, seq))
	return codec.Record{OpType: op, Payload: payload}
}

// recordKey produces a comparable key for a record (used for set membership).
func recordKey(rec codec.Record) string {
	return fmt.Sprintf("%x:%s", byte(rec.OpType), rec.Payload)
}

func tempWALPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "wal.log")
}

// TestWALAppendAndRecover writes 10,000 records, closes the WAL, reopens it,
// and verifies all 10,000 records replay in exact order.
func TestWALAppendAndRecover(t *testing.T) {
	path := tempWALPath(t)

	const n = 10_000

	// Write phase.
	w, err := Open(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := 0; i < n; i++ {
		if err := w.Append(makeRecord(0, i)); err != nil {
			w.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Replay phase: reopen and verify every record in exact order.
	w2, err := Open(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	defer w2.Close()

	if len(w2.Records) != n {
		t.Fatalf("expected %d replayed records, got %d", n, len(w2.Records))
	}
	for i, rec := range w2.Records {
		want := makeRecord(0, i)
		if rec.OpType != want.OpType {
			t.Fatalf("record %d: OpType mismatch: got %#x, want %#x", i, rec.OpType, want.OpType)
		}
		if !bytes.Equal(rec.Payload, want.Payload) {
			t.Fatalf("record %d: Payload mismatch: got %q, want %q", i, rec.Payload, want.Payload)
		}
	}

	// A record appended after reopen must also be recoverable.
	if err := w2.Append(makeRecord(0, n)); err != nil {
		t.Fatalf("Append after reopen: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	w3, err := Open(path, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("third Open: %v", err)
	}
	defer w3.Close()
	if len(w3.Records) != n+1 {
		t.Fatalf("expected %d records after append, got %d", n+1, len(w3.Records))
	}
}
