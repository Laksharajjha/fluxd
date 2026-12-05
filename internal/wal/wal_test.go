package wal

import (
	"fmt"

	"github.com/Laksharajjha/fluxd/internal/codec"
)

// makeRecord builds a unique record for goroutine gi, sequence seq.
func makeRecord(gi, seq int) codec.Record {
	op := codec.OpType((gi % 6) + 1) // cycle through OpCacheSet..OpTxCommit
	payload := []byte(fmt.Sprintf("g%d-%d", gi, seq))
	return codec.Record{OpType: op, Payload: payload}
}
