package codec

import (
	"bytes"
	"errors"
	"testing"
)

// TestFrameRoundTrip verifies Encode followed by Decode preserves both the
// OpType and the full payload for every defined operation.
func TestFrameRoundTrip(t *testing.T) {
	cases := []struct {
		name  string
		op    OpType
		pay   []byte
	}{
		{"cache set", OpCacheSet, []byte("user:1")},
		{"cache del", OpCacheDel, []byte("user:1")},
		{"db put", OpDBPut, []byte("key=value")},
		{"queue pub", OpQueuePub, []byte("topic|msg")},
		{"queue ack", OpQueueAck, []byte("msgid-42")},
		{"tx commit", OpTxCommit, []byte("txn:abc")},
		{"empty payload", OpCacheSet, nil},
		{"large payload", OpDBPut, make([]byte, 1024*1024)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			orig := Frame{OpType: tc.op, Payload: tc.pay}
			encoded := Encode(orig)

			decoded, err := Decode(bytes.NewReader(encoded))
			if err != nil {
				t.Fatalf("Decode returned error: %v", err)
			}

			if decoded.OpType != orig.OpType {
				t.Fatalf("OpType mismatch: got %#x, want %#x", decoded.OpType, orig.OpType)
			}
			if !bytes.Equal(decoded.Payload, orig.Payload) {
				t.Fatalf("Payload mismatch: got %q, want %q", decoded.Payload, orig.Payload)
			}
		})
	}
}

// TestFrameSingleBitCorruption verifies that flipping a single bit anywhere in
// the OpType or payload region causes Decode to return ErrCorruptFrame.
func TestFrameSingleBitCorruption(t *testing.T) {
	orig := Frame{OpType: OpQueuePub, Payload: []byte("hello world")}
	encoded := Encode(orig)

	// Flip a bit in the payload (byte offset 4 [op] + 3 = index 7 of frame).
	corrupted := append([]byte(nil), encoded...)
	payloadIdx := headerSize + opTypeSize + 3
	corrupted[payloadIdx] ^= 0x01

	if _, err := Decode(bytes.NewReader(corrupted)); err != nil {
		if !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame, got %v", err)
		}
	} else {
		t.Fatal("expected ErrCorruptFrame for payload bit flip, got nil")
	}

	// Flip a bit in the OpType byte (offset 4).
	corrupted[2] = encoded[2] // reset payload
	corrupted = append([]byte(nil), encoded...)
	corrupted[headerSize] ^= 0x01
	if _, err := Decode(bytes.NewReader(corrupted)); err != nil {
		if !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame, got %v", err)
		}
	} else {
		t.Fatal("expected ErrCorruptFrame for OpType bit flip, got nil")
	}

	// Flip a bit in the stored CRC itself (last 4 bytes).
	corrupted = append([]byte(nil), encoded...)
	crcIdx := len(corrupted) - 1
	corrupted[crcIdx] ^= 0x01
	if _, err := Decode(bytes.NewReader(corrupted)); err != nil {
		if !errors.Is(err, ErrCorruptFrame) {
			t.Fatalf("expected ErrCorruptFrame, got %v", err)
		}
	} else {
		t.Fatal("expected ErrCorruptFrame for CRC bit flip, got nil")
	}
}
