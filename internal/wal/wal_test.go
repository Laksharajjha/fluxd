package wal

import (
	"fmt"
	"path/filepath"
	"testing"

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
