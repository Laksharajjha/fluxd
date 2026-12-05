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
)
