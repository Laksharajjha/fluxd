package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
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

// TestFrameTornWrite verifies that a stream cut off mid-frame returns
// io.ErrUnexpectedEOF rather than silently producing a partial frame.
func TestFrameTornWrite(t *testing.T) {
	orig := Frame{OpType: OpCacheSet, Payload: []byte("some data")}
	encoded := Encode(orig)

	// Truncate at every possible byte boundary; each should be unexpected EOF.
	for cut := 1; cut < len(encoded); cut++ {
		reader := bytes.NewReader(encoded[:cut])
		if _, err := Decode(reader); err != nil {
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("cut at %d: expected io.ErrUnexpectedEOF, got %v", cut, err)
			}
		} else {
			t.Fatalf("cut at %d: expected io.ErrUnexpectedEOF, got nil", cut)
		}
	}

	// A completely empty reader must return io.EOF (clean end of stream).
	if _, err := Decode(bytes.NewReader(nil)); err != nil {
		if !errors.Is(err, io.EOF) {
			t.Fatalf("empty stream: expected io.EOF, got %v", err)
		}
	} else {
		t.Fatal("empty stream: expected io.EOF, got nil")
	}
}

// TestFrameOversizedHeader verifies that a garbage length header larger than
// maxFrameSize returns ErrFrameTooLarge before any large allocation.
func TestFrameOversizedHeader(t *testing.T) {
	// Advertise maxFrameSize + 1 payload bytes.
	hdr := make([]byte, headerSize)
	binary.LittleEndian.PutUint32(hdr, maxFrameSize+1)
	reader := bytes.NewReader(hdr)

	if _, err := Decode(reader); err != nil {
		if !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("expected ErrFrameTooLarge, got %v", err)
		}
	} else {
		t.Fatal("expected ErrFrameTooLarge, got nil")
	}

	// Exactly maxFrameSize is allowed (header only; no payload follows, so
	// the subsequent payload read will return io.ErrUnexpectedEOF).
	hdr = make([]byte, headerSize)
	binary.LittleEndian.PutUint32(hdr, maxFrameSize)
	reader = bytes.NewReader(hdr)
	if _, err := Decode(reader); err != nil {
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("maxFrameSize header with no payload: expected io.ErrUnexpectedEOF, got %v", err)
		}
	} else {
		t.Fatal("maxFrameSize header with no payload: expected io.ErrUnexpectedEOF, got nil")
	}
}
