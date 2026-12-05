package wal

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/Laksharajjha/fluxd/internal/codec"
)

// TestWALAppendEncodedAndPooledAppend mixes pre-encoded frames
// (AppendEncoded) with pooled Append calls — including a reused caller buffer
// and an oversized record that must bypass the pool — and verifies that
// replay returns every record intact and in order.
func TestWALAppendEncodedAndPooledAppend(t *testing.T) {
	path := tempWALPath(t)
	w, err := Open(path, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	var want []codec.Record
	scratch := make([]byte, 0, 64)
	for i := 0; i < 200; i++ {
		rec := makeRecord(i%4, i)
		if i%2 == 0 {
			// Reuse one caller-owned buffer: AppendEncoded must copy.
			scratch = codec.AppendEncode(scratch[:0], rec)
			if err := w.AppendEncoded(scratch); err != nil {
				t.Fatalf("AppendEncoded: %v", err)
			}
		} else if err := w.Append(rec); err != nil {
			t.Fatalf("Append: %v", err)
		}
		want = append(want, rec)
	}
	big := codec.Record{OpType: codec.OpDBPut, Payload: bytes.Repeat([]byte("x"), maxPooledFrame*2)}
	if err := w.Append(big); err != nil {
		t.Fatalf("Append big: %v", err)
	}
	want = append(want, big)
	w.Close()

	w2, err := Open(path, 0)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()
	if len(w2.Records) != len(want) {
		t.Fatalf("replayed %d records; want %d", len(w2.Records), len(want))
	}
	for i := range want {
		if recordKey(w2.Records[i]) != recordKey(want[i]) {
			t.Fatalf("record %d mismatch", i)
		}
	}
}

// TestWALOpenCreatesParentDirs verifies Open auto-creates missing parents.
func TestWALOpenCreatesParentDirs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a", "b", "c", "wal.log")
	w, err := Open(path, 0)
	if err != nil {
		t.Fatalf("Open with missing parents: %v", err)
	}
	w.Close()
}

// TestWALAppendEncodedAfterClose verifies the closed check on the new path.
func TestWALAppendEncodedAfterClose(t *testing.T) {
	w, err := Open(tempWALPath(t), 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	w.Close()
	if err := w.AppendEncoded(codec.Encode(makeRecord(0, 0))); err == nil {
		t.Fatalf("AppendEncoded after Close succeeded; want error")
	}
}
