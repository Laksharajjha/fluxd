/**
 * Client-side deterministic implementations of fluxd's binary wire codec,
 * IEEE CRC32 checksum, and FNV-1a 32-bit shard hash.
 *
 * Every byte offset, endianness, and payload layout mirrors:
 *   - internal/codec/frame.go
 *   - internal/engine/cache.go
 *   - internal/docstore/store.go
 *   - internal/broker/broker.go
 *   - internal/tx/coordinator.go
 */

export const OP_TYPES = {
  OpCacheSet: 0x01,
  OpCacheDel: 0x02,
  OpDBPut: 0x03,
  OpQueuePub: 0x04,
  OpQueueAck: 0x05,
  OpTxCommit: 0x06,
} as const;

export const OP_TYPE_NAMES: Record<number, string> = {
  0x01: 'OpCacheSet',
  0x02: 'OpCacheDel',
  0x03: 'OpDBPut',
  0x04: 'OpQueuePub',
  0x05: 'OpQueueAck',
  0x06: 'OpTxCommit',
};

export const MAX_FRAME_SIZE = 16 * 1024 * 1024; // 16 MB OOM guard in codec.Decode

// Precomputed IEEE 802.3 CRC32 lookup table (polynomial 0xEDB88320)
const CRC32_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
      c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
    table[i] = c >>> 0;
  }
  return table;
})();

export function crc32IEEE(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.length; i++) {
    crc = CRC32_TABLE[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

/**
 * Exact Go hash/fnv.New32a() + (& 0x0F) shard routing used in ShardedCache.
 */
export function fnv32a(str: string): number {
  const bytes = new TextEncoder().encode(str);
  let hash = 0x811c9dc5;
  for (let i = 0; i < bytes.length; i++) {
    hash ^= bytes[i];
    // 32-bit FNV prime 0x01000193 using Math.imul to stay exact in 32-bit int space
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash >>> 0;
}

export function shardOf(key: string): number {
  return fnv32a(key) & 15;
}

export type ByteRegion = 'header' | 'optype' | 'payload' | 'crc';

export interface EncodedByteMeta {
  offset: number;
  value: number;
  region: ByteRegion;
  fieldLabel: string;
  detail: string;
}

export interface EncodedFrameResult {
  raw: Uint8Array;
  bytes: EncodedByteMeta[];
  opType: number;
  opName: string;
  payloadLen: number;
  crc32: number;
  commandSummary: string;
  parseError?: string;
}

const textEncoder = new TextEncoder();

class ByteBuilder {
  private chunks: number[] = [];
  private tags: { len: number; label: string; detail: string }[] = [];

  writeUint16LE(v: number, label: string, detail: string) {
    const u = v & 0xffff;
    this.chunks.push(u & 0xff, (u >>> 8) & 0xff);
    this.tags.push({ len: 2, label, detail });
  }

  writeUint32LE(v: number, label: string, detail: string) {
    const u = v >>> 0;
    this.chunks.push(u & 0xff, (u >>> 8) & 0xff, (u >>> 16) & 0xff, (u >>> 24) & 0xff);
    this.tags.push({ len: 4, label, detail });
  }

  writeUint64LE(v: bigint, label: string, detail: string) {
    for (let i = 0; i < 8; i++) {
      this.chunks.push(Number((v >> BigInt(i * 8)) & 0xffn));
    }
    this.tags.push({ len: 8, label, detail });
  }

  writeBytes(bytes: Uint8Array, label: string, detail: string) {
    for (let i = 0; i < bytes.length; i++) {
      this.chunks.push(bytes[i]);
    }
    if (bytes.length > 0) {
      this.tags.push({ len: bytes.length, label, detail });
    }
  }

  build(): { payload: Uint8Array; fieldAt: (idx: number) => { label: string; detail: string } } {
    const payload = new Uint8Array(this.chunks);
    const map: { label: string; detail: string }[] = [];
    for (const t of this.tags) {
      for (let i = 0; i < t.len; i++) {
        map.push({
          label: t.label,
          detail: `${t.detail} (byte ${i + 1} of ${t.len})`,
        });
      }
    }
    return {
      payload,
      fieldAt: (idx: number) => map[idx] ?? { label: 'payload', detail: 'payload byte' },
    };
  }
}

/**
 * Splits a shell-like RESP command line respecting single/double quotes and JSON braces.
 */
export function tokenizeCommand(input: string): string[] {
  const tokens: string[] = [];
  let cur = '';
  let quote: '"' | "'" | null = null;
  let braceDepth = 0;

  for (let i = 0; i < input.length; i++) {
    const ch = input[i];
    if (quote) {
      if (ch === quote && input[i - 1] !== '\\') {
        quote = null;
      } else {
        cur += ch;
      }
      continue;
    }
    if (ch === '{' && cur.length === 0) {
      braceDepth = 1;
      cur += ch;
      continue;
    }
    if (braceDepth > 0) {
      cur += ch;
      if (ch === '{') braceDepth++;
      else if (ch === '}') {
        braceDepth--;
        if (braceDepth === 0) {
          tokens.push(cur);
          cur = '';
        }
      }
      continue;
    }
    if (ch === '"' || ch === "'") {
      quote = ch;
      continue;
    }
    if (/\s/.test(ch)) {
      if (cur.length > 0) {
        tokens.push(cur);
        cur = '';
      }
      continue;
    }
    cur += ch;
  }
  if (cur.length > 0) {
    tokens.push(cur);
  }
  return tokens;
}

export function encodeCommandToFrame(commandLine: string): EncodedFrameResult {
  const tokens = tokenizeCommand(commandLine.trim());
  const cmd = (tokens[0] ?? 'SET').toUpperCase();
  const bb = new ByteBuilder();

  let opType: number = OP_TYPES.OpCacheSet;
  let commandSummary = '';
  let parseError: string | undefined;

  if (cmd === 'TX.EXEC') {
    opType = OP_TYPES.OpTxCommit;
    const table = tokens[1] ?? 'orders';
    const docID = tokens[2] ?? 'ord_99';
    const jsonDoc = tokens[3] ?? '{"status":"paid"}';
    const cacheKey = tokens[4] ?? `cache:${docID}`;
    const queue = tokens[5] ?? 'events';
    const eventPayload = tokens[6] ?? '{"event":"paid"}';

    const tB = textEncoder.encode(table);
    const idB = textEncoder.encode(docID);
    const jB = textEncoder.encode(jsonDoc);
    const cB = textEncoder.encode(cacheKey);
    const qB = textEncoder.encode(queue);
    const eB = textEncoder.encode(eventPayload);

    bb.writeUint16LE(tB.length, 'tableLen', `uint16 LE = ${tB.length}`);
    bb.writeBytes(tB, 'table', `table "${table}"`);
    bb.writeUint16LE(idB.length, 'docIDLen', `uint16 LE = ${idB.length}`);
    bb.writeBytes(idB, 'docID', `docID "${docID}"`);
    bb.writeUint32LE(jB.length, 'jsonLen', `uint32 LE = ${jB.length}`);
    bb.writeBytes(jB, 'docJSON', `JSON document (${jB.length}B)`);
    bb.writeUint16LE(cB.length, 'cacheKeyLen', `uint16 LE = ${cB.length}`);
    bb.writeBytes(cB, 'invalidateKey', `cache invalidation key "${cacheKey}"`);
    bb.writeUint16LE(qB.length, 'queueLen', `uint16 LE = ${qB.length}`);
    bb.writeBytes(qB, 'publishQueue', `target queue "${queue}"`);
    bb.writeUint32LE(eB.length, 'eventLen', `uint32 LE = ${eB.length}`);
    bb.writeBytes(eB, 'eventPayload', `outbox event (${eB.length}B)`);
    commandSummary = `TX.EXEC ${table}/${docID} -> invalidate ${cacheKey} -> pub ${queue}`;
  } else if (cmd === 'DB.PUT') {
    opType = OP_TYPES.OpDBPut;
    const table = tokens[1] ?? 'orders';
    const id = tokens[2] ?? 'ord_99';
    const jsonDoc = tokens[3] ?? '{"status":"pending"}';

    const tB = textEncoder.encode(table);
    const idB = textEncoder.encode(id);
    const jB = textEncoder.encode(jsonDoc);

    bb.writeUint16LE(tB.length, 'tableLen', `uint16 LE = ${tB.length}`);
    bb.writeBytes(tB, 'table', `table "${table}"`);
    bb.writeUint16LE(idB.length, 'docIDLen', `uint16 LE = ${idB.length}`);
    bb.writeBytes(idB, 'docID', `docID "${id}"`);
    bb.writeUint32LE(jB.length, 'payloadLen', `uint32 LE = ${jB.length}`);
    bb.writeBytes(jB, 'jsonDoc', `JSON payload (${jB.length}B)`);
    commandSummary = `DB.PUT ${table} ${id} (${jB.length}B JSON)`;
  } else if (cmd === 'Q.PUB') {
    opType = OP_TYPES.OpQueuePub;
    const queue = tokens[1] ?? 'orders';
    const payloadStr = tokens[2] ?? '{"order_id":"ord_99"}';

    const qB = textEncoder.encode(queue);
    const pB = textEncoder.encode(payloadStr);

    bb.writeUint16LE(qB.length, 'queueLen', `uint16 LE = ${qB.length}`);
    bb.writeBytes(qB, 'queue', `queue "${queue}"`);
    bb.writeUint32LE(pB.length, 'payloadLen', `uint32 LE = ${pB.length}`);
    bb.writeBytes(pB, 'msgPayload', `message bytes (${pB.length}B)`);
    commandSummary = `Q.PUB ${queue} (${pB.length}B payload)`;
  } else if (cmd === 'Q.ACK') {
    opType = OP_TYPES.OpQueueAck;
    const queue = tokens[1] ?? 'orders';
    const msgID = tokens[2] ?? 'msg-7f3a1c';

    const qB = textEncoder.encode(queue);
    const idB = textEncoder.encode(msgID);

    bb.writeUint16LE(qB.length, 'queueLen', `uint16 LE = ${qB.length}`);
    bb.writeBytes(qB, 'queue', `queue "${queue}"`);
    bb.writeUint16LE(idB.length, 'msgIDLen', `uint16 LE = ${idB.length}`);
    bb.writeBytes(idB, 'msgID', `msgID "${msgID}"`);
    commandSummary = `Q.ACK ${queue} ${msgID}`;
  } else if (cmd === 'DEL') {
    opType = OP_TYPES.OpCacheDel;
    const key = tokens[1] ?? 'session:42';
    const kB = textEncoder.encode(key);
    bb.writeUint32LE(kB.length, 'keyLen', `uint32 LE = ${kB.length}`);
    bb.writeBytes(kB, 'key', `cache key "${key}"`);
    commandSummary = `DEL ${key}`;
  } else {
    // Default / SET
    if (cmd !== 'SET') {
      parseError = `Unknown command "${cmd}" — showing OpCacheSet framing fallback.`;
    }
    opType = OP_TYPES.OpCacheSet;
    const key = tokens[1] ?? 'session:42';
    const val = tokens[2] ?? 'active';
    let expiresAt = 0n;
    if (tokens[3]?.toUpperCase() === 'EX' && tokens[4]) {
      const sec = parseInt(tokens[4], 10);
      if (!Number.isNaN(sec) && sec > 0) {
        // Fixed deterministic reference epoch for stable hex inspection
        expiresAt = 1765000000000000000n + BigInt(sec) * 1_000_000_000n;
      }
    }
    const kB = textEncoder.encode(key);
    const vB = textEncoder.encode(val);

    bb.writeUint32LE(kB.length, 'keyLen', `uint32 LE = ${kB.length}`);
    bb.writeBytes(kB, 'key', `cache key "${key}"`);
    bb.writeUint32LE(vB.length, 'valLen', `uint32 LE = ${vB.length}`);
    bb.writeBytes(vB, 'value', `cache value "${val}"`);
    bb.writeUint64LE(expiresAt, 'expiresAt', expiresAt === 0n ? '0 (no TTL)' : `unix nanos (${expiresAt})`);
    commandSummary = `SET ${key} "${val}"${expiresAt > 0n ? ` EX ${tokens[4]}` : ''}`;
  }

  const { payload, fieldAt } = bb.build();
  const payloadLen = payload.length;
  const totalLen = 4 + 1 + payloadLen + 4;
  const raw = new Uint8Array(totalLen);
  const view = new DataView(raw.buffer);

  // [0:4] PayloadLen uint32 LE
  view.setUint32(0, payloadLen, true);
  // [4] OpType 1 byte
  raw[4] = opType;
  // [5:5+N] Payload
  raw.set(payload, 5);
  // [5+N:9+N] IEEE CRC32 over [OpType + Payload] (bytes 4 .. 5+N-1)
  const crc = crc32IEEE(raw.subarray(4, 5 + payloadLen));
  view.setUint32(5 + payloadLen, crc, true);

  const bytes: EncodedByteMeta[] = [];
  for (let i = 0; i < totalLen; i++) {
    if (i < 4) {
      bytes.push({
        offset: i,
        value: raw[i],
        region: 'header',
        fieldLabel: 'PayloadLen',
        detail: `uint32 LE = ${payloadLen} bytes (byte ${i + 1} of 4, excluded from CRC32)`,
      });
    } else if (i === 4) {
      bytes.push({
        offset: i,
        value: raw[i],
        region: 'optype',
        fieldLabel: 'OpType',
        detail: `${OP_TYPE_NAMES[opType]} (0x${opType.toString(16).padStart(2, '0')}) — covered by CRC32`,
      });
    } else if (i < 5 + payloadLen) {
      const f = fieldAt(i - 5);
      bytes.push({
        offset: i,
        value: raw[i],
        region: 'payload',
        fieldLabel: f.label,
        detail: f.detail,
      });
    } else {
      const ci = i - (5 + payloadLen);
      bytes.push({
        offset: i,
        value: raw[i],
        region: 'crc',
        fieldLabel: 'CRC32 IEEE',
        detail: `0x${crc.toString(16).toUpperCase().padStart(8, '0')} LE over [OpType+Payload] (byte ${ci + 1} of 4)`,
      });
    }
  }

  return {
    raw,
    bytes,
    opType,
    opName: OP_TYPE_NAMES[opType] ?? 'Unknown',
    payloadLen,
    crc32: crc,
    commandSummary,
    parseError,
  };
}

export interface DecodeCheckResult {
  ok: boolean;
  errorName: 'OK' | 'ErrCorruptFrame' | 'io.ErrUnexpectedEOF' | 'ErrFrameTooLarge';
  message: string;
  declaredLen: number;
  expectedCRC?: number;
  actualCRC?: number;
}

/**
 * Mirrors codec.Decode(r io.Reader) from internal/codec/frame.go exactly.
 */
export function verifyEncodedFrame(raw: Uint8Array): DecodeCheckResult {
  if (raw.length < 4) {
    return {
      ok: false,
      errorName: 'io.ErrUnexpectedEOF',
      message: `io.ReadFull failed on 4B length header (got ${raw.length}B). Truncating to validOffset.`,
      declaredLen: 0,
    };
  }
  const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  const declaredLen = view.getUint32(0, true);

  if (declaredLen > MAX_FRAME_SIZE) {
    return {
      ok: false,
      errorName: 'ErrFrameTooLarge',
      message: `codec.ErrFrameTooLarge: header claims ${(declaredLen / (1024 * 1024)).toFixed(1)} MB > 16 MB maxFrameSize. Rejected BEFORE allocation.`,
      declaredLen,
    };
  }

  const expectedTotal = 4 + 1 + declaredLen + 4;
  if (raw.length < expectedTotal) {
    return {
      ok: false,
      errorName: 'io.ErrUnexpectedEOF',
      message: `Torn write detected: expected ${expectedTotal}B frame (len=${declaredLen}), hit EOF at ${raw.length}B. Truncating tail back to validOffset.`,
      declaredLen,
    };
  }

  const computedCRC = crc32IEEE(raw.subarray(4, 5 + declaredLen));
  const storedCRC = view.getUint32(5 + declaredLen, true);
  if (computedCRC !== storedCRC) {
    return {
      ok: false,
      errorName: 'ErrCorruptFrame',
      message: `codec.ErrCorruptFrame: CRC32 mismatch (computed 0x${computedCRC
        .toString(16)
        .toUpperCase()
        .padStart(8, '0')} != stored 0x${storedCRC
        .toString(16)
        .toUpperCase()
        .padStart(8, '0')}). Truncating back to validOffset.`,
      declaredLen,
      expectedCRC: storedCRC,
      actualCRC: computedCRC,
    };
  }

  return {
    ok: true,
    errorName: 'OK',
    message: `Frame verified: ${expectedTotal}B valid, CRC32 0x${computedCRC
      .toString(16)
      .toUpperCase()
      .padStart(8, '0')} matched.`,
    declaredLen,
    expectedCRC: storedCRC,
    actualCRC: computedCRC,
  };
}
