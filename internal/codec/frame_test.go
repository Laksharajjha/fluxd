package codec

import (
	"bytes"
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
