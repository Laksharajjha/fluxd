// Package codec implements the deterministic binary wire frame format used by
// fluxd.  Every operation (cache set/delete, db put, queue publish/ack, tx
// commit) is transported as a single self-describing frame:
//
//	[4B PayloadLen (uint32 LittleEndian)][1B OpType][Payload (N bytes)]
//	[4B CRC32 IEEE (uint32 LittleEndian)]
//
// The CRC32 covers exactly [OpType + Payload], never the length header.  This
// means a torn write that corrupts the length field cannot be "validated" by
// the CRC, and Decode will reject it before allocating anything based on the
// bogus length.
package codec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// maxFrameSize is the largest payload we will ever allocate for a single
// frame.  It is enforced in Decode before any heap allocation, so a torn or
// partially-crashed write that garbage-fills the 4-byte length header cannot
// cause an out-of-memory kill by advertising an absurd payload size.
const maxFrameSize = 16 * 1024 * 1024 // 16 MB

// OpType identifies the logical operation carried inside a frame payload.
type OpType uint8

const (
	OpCacheSet OpType = 0x01 // upsert a key/value into the TTL cache
	OpCacheDel OpType = 0x02 // delete a key from the TTL cache
	OpDBPut    OpType = 0x03 // put a key/value into the embedded database
	OpQueuePub OpType = 0x04 // publish a message to the broker queue
	OpQueueAck OpType = 0x05 // acknowledge a consumed queue message
	OpTxCommit OpType = 0x06 // commit a multi-key transaction
)

// Frame is a single wire message.  PayloadLen is derived from len(Payload)
// during Encode and verified during Decode.
type Frame struct {
	OpType  OpType
	Payload []byte
}

// Record is an alias for Frame, used by the WAL layer to name a single
// durable log entry.  Record and Frame are interchangeable.
type Record = Frame

// ErrCorruptFrame is returned when the trailing CRC32 does not match the
// [OpType + Payload] bytes, i.e. the frame was written incompletely or a bit
// flipped in transit / on disk.
var ErrCorruptFrame = errors.New("corrupt frame: crc32 mismatch")

// ErrFrameTooLarge is returned by Decode when the length header advertises a
// payload larger than maxFrameSize.  This guards against OOM from torn crash
// writes that corrupt the length field.
var ErrFrameTooLarge = errors.New("frame too large: exceeds maxFrameSize")

// headerSize is the fixed 4-byte length prefix of every frame.
const headerSize = 4

// opTypeSize is the 1-byte operation discriminator.
const opTypeSize = 1

// crcSize is the 4-byte trailing checksum.
const crcSize = 4

// Encode serializes f into its canonical binary wire form.
//
// Layout (byte offsets, 0-based):
//
//	[0:4]   PayloadLen  little-endian uint32 == len(Payload)
//	[4:5]   OpType      1 byte
//	[5:5+N] Payload     N bytes
//	[5+N:9+N] CRC32     IEEE crc32 over bytes [4:5+N] (OpType+Payload)
//
// The CRC deliberately excludes the length header so that a length-field
// corruption is detectable independently of the payload checksum.
func Encode(f Frame) []byte {
	// 4 (len) + 1 (op) + N (payload) + 4 (crc)
	return AppendEncode(make([]byte, 0, EncodedLen(f)), f)
}

// EncodedLen returns the exact number of bytes Encode(f) produces.
func EncodedLen(f Frame) int {
	return headerSize + opTypeSize + len(f.Payload) + crcSize
}

// AppendEncode appends the canonical encoding of f to dst and returns the
// extended slice.  It performs no allocation when dst has enough spare
// capacity, which lets hot paths (e.g. WAL.Append) reuse one scratch buffer
// instead of allocating a fresh frame per record.  The layout is identical to
// Encode.
func AppendEncode(dst []byte, f Frame) []byte {
	payloadLen := len(f.Payload)
	start := len(dst)

	// [0:4] PayloadLen, little-endian.
	dst = binary.LittleEndian.AppendUint32(dst, uint32(payloadLen))

	// [4:5] OpType.
	dst = append(dst, byte(f.OpType))

	// [5:5+N] Payload.
	dst = append(dst, f.Payload...)

	// [5+N:9+N] CRC32 IEEE over OpType+Payload (bytes [4:5+N] of this frame).
	crc := crc32.ChecksumIEEE(dst[start+headerSize:])
	dst = binary.LittleEndian.AppendUint32(dst, crc)

	return dst
}
