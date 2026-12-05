import React, { useEffect, useMemo, useState } from 'react';
import { motion } from 'framer-motion';
import {
  encodeCommandToFrame,
  verifyEncodedFrame,
  type ByteRegion,
  type EncodedByteMeta,
} from '../lib/fluxdCodec';

const PRESETS = [
  {
    label: 'TX.EXEC',
    op: '0x06',
    cmd: 'TX.EXEC orders ord_99 {"status":"paid"} cache:ord_99 events {"event":"paid"}',
  },
  {
    label: 'DB.PUT',
    op: '0x03',
    cmd: 'DB.PUT orders ord_99 {"status":"pending","region":"us-east"}',
  },
  {
    label: 'Q.PUB',
    op: '0x04',
    cmd: 'Q.PUB orders {"order_id":"ord_99"}',
  },
  {
    label: 'SET',
    op: '0x01',
    cmd: 'SET session:42 active EX 60',
  },
];

type FaultMode =
  | { kind: 'none' }
  | { kind: 'bitflip'; index: number }
  | { kind: 'torn'; dropBytes: number }
  | { kind: 'oom_header' };

const REGION_STYLE: Record<
  ByteRegion,
  { badge: string; border: string; bg: string; text: string; name: string }
> = {
  header: {
    badge: 'border-[#F5B700]/50 bg-[#F5B700]/10 text-[#F5B700]',
    border: 'border-[#F5B700]/40 hover:border-[#F5B700]',
    bg: 'bg-[#F5B700]/10',
    text: 'text-[#F5B700]',
    name: 'PayloadLen (4B LE)',
  },
  optype: {
    badge: 'border-[#38BDF8]/50 bg-[#38BDF8]/10 text-[#38BDF8]',
    border: 'border-[#38BDF8]/40 hover:border-[#38BDF8]',
    bg: 'bg-[#38BDF8]/10',
    text: 'text-[#38BDF8]',
    name: 'OpType (1B)',
  },
  payload: {
    badge: 'border-[#3F3F46] bg-[#18181B] text-[#E4E4E7]',
    border: 'border-[#2E2E34] hover:border-[#71717A]',
    bg: 'bg-[#16161A]',
    text: 'text-[#E4E4E7]',
    name: 'Payload (N Bytes)',
  },
  crc: {
    badge: 'border-[#10B981]/50 bg-[#10B981]/10 text-[#10B981]',
    border: 'border-[#10B981]/40 hover:border-[#10B981]',
    bg: 'bg-[#10B981]/10',
    text: 'text-[#10B981]',
    name: 'IEEE CRC32 (4B LE)',
  },
};

export const WireFrameSimulator: React.FC = () => {
  const [command, setCommand] = useState(PRESETS[0].cmd);
  const [fault, setFault] = useState<FaultMode>({ kind: 'none' });
  const [inspectedOffset, setInspectedOffset] = useState<number>(4);
  const [replayStage, setReplayStage] = useState<number>(3); // 0..3

  const cleanEncoded = useMemo(() => encodeCommandToFrame(command), [command]);

  // Apply active fault injection (bit-flip, torn write, or OOM header corruption)
  const { mutatedRaw, displayBytes, tornCount, flippedIndices } = useMemo(() => {
    const raw = new Uint8Array(cleanEncoded.raw);
    const flipped = new Set<number>();
    let cut = 0;

    if (fault.kind === 'bitflip' && fault.index < raw.length) {
      raw[fault.index] ^= 0x01;
      flipped.add(fault.index);
    } else if (fault.kind === 'oom_header' && raw.length >= 4) {
      // Set uint32 LE PayloadLen = 64 MB (> 16 MB maxFrameSize)
      raw[0] = 0x00;
      raw[1] = 0x00;
      raw[2] = 0x00;
      raw[3] = 0x04;
      flipped.add(0);
      flipped.add(1);
      flipped.add(2);
      flipped.add(3);
    } else if (fault.kind === 'torn') {
      cut = Math.min(fault.dropBytes, Math.max(1, raw.length - 1));
    }

    const sliced = cut > 0 ? raw.subarray(0, raw.length - cut) : raw;
    const metas: EncodedByteMeta[] = cleanEncoded.bytes.map((b, idx) => ({
      ...b,
      value: idx < raw.length ? raw[idx] : b.value,
    }));

    return {
      mutatedRaw: sliced,
      displayBytes: metas,
      tornCount: cut,
      flippedIndices: flipped,
    };
  }, [cleanEncoded, fault]);

  const decodeResult = useMemo(() => verifyEncodedFrame(mutatedRaw), [mutatedRaw]);

  const triggerReplay = (nextFault: FaultMode) => {
    setFault(nextFault);
    setReplayStage(0);
  };

  useEffect(() => {
    if (replayStage >= 3) return;
    const id = window.setTimeout(() => setReplayStage((s) => s + 1), 240);
    return () => window.clearTimeout(id);
  }, [replayStage]);

  const activeByte =
    displayBytes[Math.min(inspectedOffset, displayBytes.length - 1)] ?? displayBytes[0];
  const n = cleanEncoded.payloadLen;

  const isAsciiPrintable = (v: number) => v >= 0x20 && v <= 0x7e;

  return (
    <section id="wire-codec" className="border-b border-[#222226] py-16">
      <div className="mx-auto max-w-6xl px-4 sm:px-6">
        {/* Section Heading */}
        <div className="flex flex-col justify-between gap-4 md:flex-row md:items-end">
          <div>
            <div className="font-mono text-xs uppercase tracking-wider text-[#F5B700]">
              02 · Binary Wire Frame &amp; Crash Recovery
            </div>
            <h2 className="mt-1.5 text-2xl font-semibold tracking-tight text-[#F4F4F6] sm:text-3xl">
              Self-Healing CRC32 Framing (`codec` + `wal`)
            </h2>
            <p className="mt-2 max-w-2xl text-sm leading-relaxed text-[#A1A1AA]">
              Every mutation compiles into a deterministic Little-Endian frame. The IEEE CRC32 covers{' '}
              <code className="font-mono text-[#38BDF8]">[OpType + Payload]</code> and deliberately
              excludes the length header so corrupt lengths cannot forge a valid checksum.
            </p>
          </div>

          <div className="font-mono text-xs text-[#71717A]">
            <span className="text-[#E4E4E7]">internal/codec/frame.go</span> ·{' '}
            <span className="text-[#10B981]">internal/wal/wal.go</span>
          </div>
        </div>

        {/* Main Interactive Console */}
        <div className="mt-8 rounded-lg border border-[#222226] bg-[#121214]">
          {/* Command Input & Presets */}
          <div className="border-b border-[#222226] p-4 sm:p-5">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div className="flex flex-wrap items-center gap-2">
                <span className="font-mono text-[11px] uppercase tracking-wider text-[#71717A]">
                  Command Presets:
                </span>
                {PRESETS.map((p) => {
                  const active = command === p.cmd;
                  return (
                    <button
                      key={p.label}
                      type="button"
                      onClick={() => {
                        setCommand(p.cmd);
                        triggerReplay({ kind: 'none' });
                        setInspectedOffset(4);
                      }}
                      className={`rounded border px-2.5 py-1 font-mono text-xs transition-colors ${
                        active
                          ? 'border-[#F5B700]/60 bg-[#F5B700]/15 text-[#F5B700]'
                          : 'border-[#222226] bg-[#0B0B0B] text-[#A1A1AA] hover:border-[#3F3F46] hover:text-[#F4F4F6]'
                      }`}
                    >
                      {p.label} <span className="text-[#71717A]">{p.op}</span>
                    </button>
                  );
                })}
              </div>

              <div className="font-mono text-[11px] text-[#A1A1AA] tabular-nums">
                Total Frame:{' '}
                <span className="font-semibold text-[#F4F4F6]">{cleanEncoded.raw.length} B</span>{' '}
                <span className="text-[#71717A]">(4B len + 1B op + {n}B payload + 4B crc)</span>
              </div>
            </div>

            <div className="mt-3 flex items-center gap-2 rounded border border-[#222226] bg-[#0B0B0B] px-3 py-2 focus-within:border-[#F5B700]/60">
              <span className="font-mono text-xs text-[#F5B700]">resp&gt;</span>
              <input
                type="text"
                aria-label="Custom RESP command input"
                value={command}
                onChange={(e) => {
                  setCommand(e.target.value);
                  setFault({ kind: 'none' });
                }}
                className="w-full bg-transparent font-mono text-xs text-[#F4F4F6] outline-none placeholder:text-[#71717A]"
                placeholder='TX.EXEC orders ord_99 {"status":"paid"} cache:ord_99 events {"event":"paid"}'
              />
            </div>
            {cleanEncoded.parseError && (
              <div className="mt-1.5 font-mono text-[11px] text-[#F5B700]">
                {cleanEncoded.parseError}
              </div>
            )}
          </div>

          {/* Frame Layout Legend */}
          <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[#222226] bg-[#0B0B0B]/50 px-4 py-2.5 sm:px-5">
            <div className="flex flex-wrap items-center gap-2 font-mono text-[11px]">
              <span className={`rounded border px-2 py-0.5 ${REGION_STYLE.header.badge}`}>
                [0..3] PayloadLen = {n}
              </span>
              <span className={`rounded border px-2 py-0.5 ${REGION_STYLE.optype.badge}`}>
                [4] {cleanEncoded.opName} (0x{cleanEncoded.opType.toString(16).padStart(2, '0')})
              </span>
              <span className={`rounded border px-2 py-0.5 ${REGION_STYLE.payload.badge}`}>
                [5..{4 + n}] Payload ({n}B)
              </span>
              <span className={`rounded border px-2 py-0.5 ${REGION_STYLE.crc.badge}`}>
                [{5 + n}..{8 + n}] CRC32 = 0x
                {cleanEncoded.crc32.toString(16).toUpperCase().padStart(8, '0')}
              </span>
            </div>

            <span className="font-mono text-[11px] text-[#71717A]">
              Hover to inspect offset · Click any byte to bit-flip
            </span>
          </div>

          {/* Hex / Byte Grid + Inspector */}
          <div className="grid grid-cols-1 lg:grid-cols-12">
            {/* Byte Cells */}
            <div className="border-b border-[#222226] p-4 sm:p-5 lg:col-span-8 lg:border-b-0 lg:border-r">
              <div className="flex flex-wrap gap-1.5">
                {displayBytes.map((b) => {
                  const isTorn = tornCount > 0 && b.offset >= displayBytes.length - tornCount;
                  const isFlipped = flippedIndices.has(b.offset);
                  const isSelected = inspectedOffset === b.offset;
                  const style = REGION_STYLE[b.region];

                  return (
                    <button
                      key={b.offset}
                      type="button"
                      onMouseEnter={() => setInspectedOffset(b.offset)}
                      onFocus={() => setInspectedOffset(b.offset)}
                      onClick={() => {
                        setInspectedOffset(b.offset);
                        triggerReplay({ kind: 'bitflip', index: b.offset });
                      }}
                      title={`Offset ${b.offset} (0x${b.offset.toString(16)}): ${b.fieldLabel}`}
                      className={`group relative flex h-11 w-10 flex-col items-center justify-center rounded border font-mono transition-all ${
                        isTorn
                          ? 'border-dashed border-[#F43F5E]/60 bg-[#F43F5E]/10 text-[#F43F5E] opacity-55'
                          : isFlipped
                          ? 'border-[#F43F5E] bg-[#F43F5E]/20 text-[#F43F5E] ring-1 ring-[#F43F5E]'
                          : `${style.border} ${style.bg} ${style.text}`
                      } ${isSelected ? 'ring-1 ring-[#F4F4F6]' : ''}`}
                    >
                      <span className="text-[8px] leading-none text-[#71717A]">
                        {b.offset.toString().padStart(2, '0')}
                      </span>
                      <span className="mt-0.5 text-xs font-semibold leading-none">
                        {isTorn ? '--' : b.value.toString(16).toUpperCase().padStart(2, '0')}
                      </span>
                      <span className="mt-0.5 text-[8px] leading-none text-[#A1A1AA]">
                        {isTorn ? 'EOF' : isAsciiPrintable(b.value) ? String.fromCharCode(b.value) : '.'}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Byte Inspector Tooltip Panel */}
            <div className="flex flex-col justify-between bg-[#0E0E10] p-4 sm:p-5 lg:col-span-4">
              {activeByte && (
                <div>
                  <div className="flex items-center justify-between">
                    <span className="font-mono text-[11px] uppercase tracking-wider text-[#71717A]">
                      Byte Offset Inspector
                    </span>
                    <span
                      className={`rounded border px-1.5 py-0.5 font-mono text-[10px] ${
                        REGION_STYLE[activeByte.region].badge
                      }`}
                    >
                      {REGION_STYLE[activeByte.region].name}
                    </span>
                  </div>

                  <div className="mt-3 grid grid-cols-3 gap-2 font-mono">
                    <div className="rounded border border-[#222226] bg-[#0B0B0B] p-2">
                      <div className="text-[10px] text-[#71717A]">OFFSET</div>
                      <div className="mt-0.5 text-sm font-semibold text-[#F4F4F6]">
                        {activeByte.offset} <span className="text-[10px] text-[#71717A]">(0x{activeByte.offset.toString(16)})</span>
                      </div>
                    </div>
                    <div className="rounded border border-[#222226] bg-[#0B0B0B] p-2">
                      <div className="text-[10px] text-[#71717A]">HEX</div>
                      <div className="mt-0.5 text-sm font-semibold text-[#F5B700]">
                        0x{activeByte.value.toString(16).toUpperCase().padStart(2, '0')}
                      </div>
                    </div>
                    <div className="rounded border border-[#222226] bg-[#0B0B0B] p-2">
                      <div className="text-[10px] text-[#71717A]">ASCII</div>
                      <div className="mt-0.5 text-sm font-semibold text-[#38BDF8]">
                        {isAsciiPrintable(activeByte.value)
                          ? `'${String.fromCharCode(activeByte.value)}'`
                          : 'N/A'}
                      </div>
                    </div>
                  </div>

                  <div className="mt-2 rounded border border-[#222226] bg-[#0B0B0B] p-2.5 font-mono text-xs">
                    <div className="flex justify-between text-[10px] text-[#71717A]">
                      <span>BINARY</span>
                      <span>FIELD: {activeByte.fieldLabel}</span>
                    </div>
                    <div className="mt-1 text-[#E4E4E7]">
                      {activeByte.value.toString(2).padStart(8, '0')}
                    </div>
                    <div className="mt-1.5 text-[11px] leading-relaxed text-[#A1A1AA]">
                      {activeByte.detail}
                    </div>
                  </div>
                </div>
              )}

              {/* Fault Injection Controls */}
              <div className="mt-4 border-t border-[#222226] pt-4">
                <div className="font-mono text-[10px] uppercase tracking-wider text-[#71717A]">
                  Simulate Power Loss / Corruption
                </div>
                <div className="mt-2 grid grid-cols-2 gap-2">
                  <button
                    type="button"
                    onClick={() => {
                      const target = Math.min(6, cleanEncoded.raw.length - 1);
                      setInspectedOffset(target);
                      triggerReplay({ kind: 'bitflip', index: target });
                    }}
                    className="rounded border border-[#F43F5E]/40 bg-[#F43F5E]/10 px-2.5 py-2 font-mono text-[11px] font-medium text-[#F43F5E] transition-colors hover:bg-[#F43F5E]/20"
                  >
                    Bit-Flip Payload
                  </button>
                  <button
                    type="button"
                    onClick={() => triggerReplay({ kind: 'torn', dropBytes: 3 })}
                    className="rounded border border-[#F43F5E]/40 bg-[#F43F5E]/10 px-2.5 py-2 font-mono text-[11px] font-medium text-[#F43F5E] transition-colors hover:bg-[#F43F5E]/20"
                  >
                    Torn Write (-3B)
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setInspectedOffset(3);
                      triggerReplay({ kind: 'oom_header' });
                    }}
                    className="rounded border border-[#F5B700]/40 bg-[#F5B700]/10 px-2.5 py-2 font-mono text-[11px] font-medium text-[#F5B700] transition-colors hover:bg-[#F5B700]/20"
                  >
                    Corrupt Len (&gt;16MB)
                  </button>
                  <button
                    type="button"
                    onClick={() => triggerReplay({ kind: 'none' })}
                    className="rounded border border-[#10B981]/40 bg-[#10B981]/10 px-2.5 py-2 font-mono text-[11px] font-medium text-[#10B981] transition-colors hover:bg-[#10B981]/20"
                  >
                    Restore Clean Frame
                  </button>
                </div>
              </div>
            </div>
          </div>

          {/* Animated WAL Replay & Truncation Pass */}
          <div className="border-t border-[#222226] bg-[#0B0B0B] p-4 sm:p-5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="font-mono text-xs font-medium text-[#F4F4F6]">
                WAL Crash-Recovery Pass (<code className="text-[#10B981]">wal.Open()</code> -&gt;{' '}
                <code className="text-[#38BDF8]">replay()</code>)
              </div>
              <span
                className={`rounded border px-2 py-0.5 font-mono text-[11px] font-semibold ${
                  decodeResult.ok
                    ? 'border-[#10B981]/50 bg-[#10B981]/10 text-[#10B981]'
                    : 'border-[#F43F5E]/50 bg-[#F43F5E]/10 text-[#F43F5E]'
                }`}
              >
                {decodeResult.errorName}
              </span>
            </div>

            {/* 3-Frame WAL File Strip */}
            <div className="mt-3 grid grid-cols-1 gap-2.5 sm:grid-cols-3">
              <WALFrameTile
                index={1}
                offsets="0..47"
                op="OpCacheSet (0x01)"
                active={replayStage >= 1}
                status="ok"
                note="CRC32 OK -> validOffset = 48"
              />
              <WALFrameTile
                index={2}
                offsets="48..111"
                op="OpDBPut (0x03)"
                active={replayStage >= 2}
                status="ok"
                note="CRC32 OK -> validOffset = 112"
              />
              <WALFrameTile
                index={3}
                offsets={`112..${112 + mutatedRaw.length - 1}`}
                op={`${cleanEncoded.opName} (0x${cleanEncoded.opType.toString(16).padStart(2, '0')})`}
                active={replayStage >= 3}
                status={decodeResult.ok ? 'ok' : 'fault'}
                note={
                  decodeResult.ok
                    ? `CRC32 OK -> validOffset = ${112 + mutatedRaw.length}`
                    : `${decodeResult.errorName} -> Truncate(112)`
                }
              />
            </div>

            {/* Diagnostic Log Line */}
            <div className="mt-3 rounded border border-[#222226] bg-[#121214] px-3.5 py-2.5 font-mono text-xs">
              <span className={decodeResult.ok ? 'text-[#10B981]' : 'text-[#F43F5E]'}>
                [{decodeResult.ok ? 'REPLAY OK' : 'SELF-HEAL TRUNCATE'}]
              </span>{' '}
              <span className="text-[#E4E4E7]">{decodeResult.message}</span>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
};

const WALFrameTile: React.FC<{
  index: number;
  offsets: string;
  op: string;
  active: boolean;
  status: 'ok' | 'fault';
  note: string;
}> = ({ index, offsets, op, active, status, note }) => {
  const isFault = status === 'fault';
  return (
    <motion.div
      animate={{
        borderColor: !active
          ? '#222226'
          : isFault
          ? 'rgba(244, 63, 94, 0.7)'
          : 'rgba(16, 185, 129, 0.55)',
      }}
      transition={{ duration: 0.2 }}
      className={`rounded border p-3 font-mono ${
        !active
          ? 'bg-[#121214] opacity-50'
          : isFault
          ? 'bg-[#F43F5E]/5'
          : 'bg-[#10B981]/5'
      }`}
    >
      <div className="flex items-center justify-between text-[10px]">
        <span className="text-[#71717A]">FRAME #{index} · B[{offsets}]</span>
        <span className={isFault ? 'text-[#F43F5E]' : 'text-[#10B981]'}>
          {!active ? 'PENDING' : isFault ? 'REJECTED' : 'VALID'}
        </span>
      </div>
      <div className="mt-1 text-xs font-semibold text-[#F4F4F6]">{op}</div>
      <div className={`mt-1 text-[11px] ${isFault ? 'text-[#F43F5E]' : 'text-[#A1A1AA]'}`}>
        {note}
      </div>
    </motion.div>
  );
};
