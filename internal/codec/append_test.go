package codec

import (
	"bytes"
	"testing"
)

// TestAppendEncodeMatchesEncode verifies AppendEncode produces exactly the
// Encode bytes, including when appending after an existing prefix (the CRC
// must cover only this frame's OpType+Payload, not the prefix).
func TestAppendEncodeMatchesEncode(t *testing.T) {
	frames := []Frame{
		{OpType: OpCacheSet, Payload: nil},
		{OpType: OpDBPut, Payload: []byte("hello")},
		{OpType: OpTxCommit, Payload: bytes.Repeat([]byte{0xAB}, 4096)},
	}
	prefix := []byte("existing-bytes")
	for _, f := range frames {
		want := Encode(f)
		if len(want) != EncodedLen(f) {
			t.Fatalf("EncodedLen = %d; want %d", EncodedLen(f), len(want))
		}

		got := AppendEncode(append([]byte(nil), prefix...), f)
		if !bytes.Equal(got[:len(prefix)], prefix) {
			t.Fatalf("prefix clobbered")
		}
		if !bytes.Equal(got[len(prefix):], want) {
			t.Fatalf("AppendEncode != Encode for op %d", f.OpType)
		}

		dec, err := Decode(bytes.NewReader(got[len(prefix):]))
		if err != nil || dec.OpType != f.OpType || !bytes.Equal(dec.Payload, f.Payload) {
			t.Fatalf("round trip failed: %v", err)
		}
	}
}

// TestAppendEncodeNoAlloc verifies AppendEncode does not allocate when the
// destination has spare capacity.
func TestAppendEncodeNoAlloc(t *testing.T) {
	f := Frame{OpType: OpQueuePub, Payload: []byte("payload-bytes")}
	buf := make([]byte, 0, 256)
	allocs := testing.AllocsPerRun(1000, func() {
		buf = AppendEncode(buf[:0], f)
	})
	if allocs != 0 {
		t.Fatalf("AppendEncode allocated %.1f times per run; want 0", allocs)
	}
}
