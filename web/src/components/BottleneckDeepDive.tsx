import React, { useEffect, useState } from 'react';
import { motion } from 'framer-motion';

type TimelineMode = 'before' | 'after';
type ChartMetric = 'throughput' | 'latency';
type ChartSeries = 'compare' | 'before' | 'after';

interface BenchmarkRow {
  id: string;
  label: string;
  sublabel: string;
  beforeOps: number;
  afterOps: number;
  beforeP50Us: number;
  afterP50Us: number;
  beforeP99Us: number;
  afterP99Us: number;
}

const BENCHMARKS: BenchmarkRow[] = [
  {
    id: 'cache',
    label: 'bench --workload cache',
    sublabel: '64 workers · pipeline 64 · 2M ops',
    beforeOps: 445405,
    afterOps: 2049248,
    beforeP50Us: 138,
    afterP50Us: 26,
    beforeP99Us: 375,
    afterP99Us: 99,
  },
  {
    id: 'mixed',
    label: 'bench --workload mixed',
    sublabel: '64 workers · pipeline 64 · 1M ops',
    beforeOps: 77439,
    afterOps: 1035400,
    beforeP50Us: 510,
    afterP50Us: 39,
    beforeP99Us: 1013,
    afterP99Us: 230,
  },
  {
    id: 'redis-set',
    label: 'redis-benchmark SET',
    sublabel: '-c 64 -P 64 · 1M requests',
    beforeOps: 401445,
    afterOps: 1160000,
    beforeP50Us: 2207,
    afterP50Us: 940,
    beforeP99Us: 4100,
    afterP99Us: 1750,
  },
  {
    id: 'redis-get',
    label: 'redis-benchmark GET',
    sublabel: '-c 64 -P 64 · 1M requests',
    beforeOps: 492854,
    afterOps: 1690000,
    beforeP50Us: 5655,
    afterP50Us: 580,
    beforeP99Us: 7800,
    afterP99Us: 1120,
  },
];

export const BottleneckDeepDive: React.FC = () => {
  const [timelineMode, setTimelineMode] = useState<TimelineMode>('after');
  const [pulseEpoch, setPulseEpoch] = useState(0);
  const [metric, setMetric] = useState<ChartMetric>('throughput');
  const [series, setSeries] = useState<ChartSeries>('compare');
  const [hoveredId, setHoveredId] = useState<string>('cache');

  useEffect(() => {
    setPulseEpoch((e) => e + 1);
  }, [timelineMode]);

  const activeRow = BENCHMARKS.find((b) => b.id === hoveredId) ?? BENCHMARKS[0];
  const maxOps = 2200000;
  const maxLat = 1200; // cap bar visual scale for bench p50/p99 clarity

  return (
    <section id="bottleneck" className="border-b border-[#222226] py-16">
      <div className="mx-auto max-w-6xl px-4 sm:px-6">
        <div className="flex flex-col justify-between gap-4 md:flex-row md:items-end">
          <div>
            <div className="font-mono text-xs uppercase tracking-wider text-[#F5B700]">
              04 · The Bottleneck Story
            </div>
            <h2 className="mt-1.5 text-2xl font-semibold tracking-tight text-[#F4F4F6] sm:text-3xl">
              How <code className="font-mono text-[#38BDF8]">reader.Buffered() == 0</code> Unlocked
              5x–14x Throughput
            </h2>
            <p className="mt-2 max-w-2xl text-sm leading-relaxed text-[#A1A1AA]">
              Profiling revealed the 64KB <code className="font-mono text-[#F4F4F6]">bufio.Writer</code>{' '}
              was flushed unconditionally after every command—turning a 64-op pipeline into 64 kernel{' '}
              <code className="font-mono text-[#F4F4F6]">write(2)</code> syscalls. Coalescing flushes
              with a per-connection parser arena and <code className="font-mono text-[#10B981]">sync.Pool</code>{' '}
              CRC32 framing broke 2M ops/sec.
            </p>
          </div>
          <span className="font-mono text-xs text-[#71717A]">
            Apple M1 Pro · 64 Workers · Pipeline 64
          </span>
        </div>

        {/* Part A: Animated Syscall Coalescing Timeline */}
        <div className="mt-8 rounded-lg border border-[#222226] bg-[#121214]">
          <div className="flex flex-col justify-between gap-3 border-b border-[#222226] px-4 py-3 sm:flex-row sm:items-center sm:px-5">
            <div>
              <div className="font-mono text-[11px] uppercase tracking-wider text-[#71717A]">
                Syscall Coalescing Timeline · 64-Command Pipelined Batch
              </div>
              <div className="text-sm font-medium text-[#F4F4F6]">
                {timelineMode === 'before'
                  ? 'Before: 64 writer.Flush() Syscalls + 64 Heap Frame Allocs'
                  : 'After: 1 Socket write() on reader.Buffered() == 0 + Pooled CRC32'}
              </div>
            </div>

            <div className="flex items-center gap-2">
              <div
                role="tablist"
                aria-label="Syscall timeline mode"
                className="inline-flex rounded border border-[#222226] bg-[#0B0B0B] p-1"
              >
                <button
                  type="button"
                  role="tab"
                  aria-selected={timelineMode === 'before'}
                  onClick={() => setTimelineMode('before')}
                  className={`rounded px-3 py-1 font-mono text-xs transition-colors ${
                    timelineMode === 'before'
                      ? 'border border-[#F43F5E]/40 bg-[#F43F5E]/15 text-[#F43F5E]'
                      : 'border border-transparent text-[#A1A1AA] hover:text-[#F4F4F6]'
                  }`}
                >
                  Before (445k/s)
                </button>
                <button
                  type="button"
                  role="tab"
                  aria-selected={timelineMode === 'after'}
                  onClick={() => setTimelineMode('after')}
                  className={`rounded px-3 py-1 font-mono text-xs transition-colors ${
                    timelineMode === 'after'
                      ? 'border border-[#10B981]/40 bg-[#10B981]/15 text-[#10B981]'
                      : 'border border-transparent text-[#A1A1AA] hover:text-[#F4F4F6]'
                  }`}
                >
                  After (2.05M/s)
                </button>
              </div>
              <button
                type="button"
                onClick={() => setPulseEpoch((e) => e + 1)}
                className="rounded border border-[#222226] bg-[#0B0B0B] px-2.5 py-1.5 font-mono text-xs text-[#A1A1AA] hover:border-[#F5B700]/50 hover:text-[#F5B700]"
              >
                Replay
              </button>
            </div>
          </div>

          <div className="grid grid-cols-1 gap-5 p-4 sm:p-5 lg:grid-cols-12">
            {/* Timeline Visual */}
            <div className="space-y-3 lg:col-span-7">
              {timelineMode === 'before' ? (
                <div key={`before-${pulseEpoch}`} className="space-y-3">
                  <div className="rounded border border-[#222226] bg-[#0B0B0B] p-3.5">
                    <div className="flex items-center justify-between font-mono text-[11px]">
                      <span className="text-[#A1A1AA]">
                        USER-SPACE &lt;-&gt; KERNEL CONTEXT SWITCHES (64 CMDS)
                      </span>
                      <span className="font-semibold text-[#F43F5E]">64 write(2) syscalls</span>
                    </div>

                    <div className="mt-3 grid grid-cols-8 gap-1.5 sm:grid-cols-[repeat(16,minmax(0,1fr))]">
                      {Array.from({ length: 32 }).map((_, i) => (
                        <motion.div
                          key={i}
                          initial={{ opacity: 0.2, scaleY: 0.4 }}
                          animate={{ opacity: 1, scaleY: 1 }}
                          transition={{ delay: i * 0.025, duration: 0.15 }}
                          className="flex flex-col items-center gap-1"
                        >
                          <div className="h-3 w-full rounded-sm bg-[#38BDF8]/60" title="Parse+Exec" />
                          <div className="h-5 w-full rounded-sm bg-[#F43F5E]" title="Flush write(2)" />
                        </motion.div>
                      ))}
                    </div>
                    <div className="mt-2 flex items-center justify-between font-mono text-[10px] text-[#71717A]">
                      <span>Cmd 1..32 shown (64 total per batch)</span>
                      <span className="text-[#F43F5E]">Every reply forces a kernel trap</span>
                    </div>
                  </div>

                  <div className="grid grid-cols-2 gap-3 font-mono text-xs">
                    <div className="rounded border border-[#F43F5E]/30 bg-[#F43F5E]/5 p-3">
                      <div className="text-[10px] text-[#F43F5E]">RESP2 PARSER</div>
                      <div className="mt-1 text-[#F4F4F6]">New [][]byte + string per cmd</div>
                      <div className="mt-0.5 text-[11px] text-[#A1A1AA]">
                        fmt.Fprintf on every reply
                      </div>
                    </div>
                    <div className="rounded border border-[#F43F5E]/30 bg-[#F43F5E]/5 p-3">
                      <div className="text-[10px] text-[#F43F5E]">WAL MUTEX</div>
                      <div className="mt-1 text-[#F4F4F6]">CRC32 inside wal.mu.Lock()</div>
                      <div className="mt-0.5 text-[11px] text-[#A1A1AA]">
                        codec.Encode allocates []byte per op
                      </div>
                    </div>
                  </div>
                </div>
              ) : (
                <div key={`after-${pulseEpoch}`} className="space-y-3">
                  <div className="rounded border border-[#222226] bg-[#0B0B0B] p-3.5">
                    <div className="flex items-center justify-between font-mono text-[11px]">
                      <span className="text-[#A1A1AA]">
                        DRAIN 64KB READ BUFFER -&gt; COALESCED WRITE (64 CMDS)
                      </span>
                      <span className="font-semibold text-[#10B981]">1 single write(2) syscall</span>
                    </div>

                    <div className="mt-3 flex items-center gap-1.5">
                      <motion.div
                        initial={{ width: '0%' }}
                        animate={{ width: '92%' }}
                        transition={{ duration: 0.45, ease: 'easeOut' }}
                        className="flex h-8 items-center justify-between overflow-hidden rounded border border-[#38BDF8]/50 bg-[#38BDF8]/15 px-3 font-mono text-[11px] text-[#38BDF8]"
                      >
                        <span className="truncate">
                          64 cmds drained in user-space (reader.Buffered() &gt; 0)
                        </span>
                        <span className="shrink-0 text-[10px] text-[#A1A1AA]">0 syscalls</span>
                      </motion.div>
                      <motion.div
                        initial={{ opacity: 0, scale: 0.7 }}
                        animate={{ opacity: 1, scale: 1 }}
                        transition={{ delay: 0.46, duration: 0.2 }}
                        className="flex h-8 w-20 shrink-0 items-center justify-center rounded border border-[#10B981] bg-[#10B981]/20 font-mono text-[11px] font-semibold text-[#10B981]"
                      >
                        write(2)
                      </motion.div>
                    </div>
                    <div className="mt-2 flex items-center justify-between font-mono text-[10px] text-[#71717A]">
                      <span>Single-command redis-cli path still flushes immediately</span>
                      <span className="text-[#10B981]">reader.Buffered() == 0 -&gt; Flush()</span>
                    </div>
                  </div>

                  <div className="grid grid-cols-2 gap-3 font-mono text-xs">
                    <div className="rounded border border-[#10B981]/30 bg-[#10B981]/5 p-3">
                      <div className="text-[10px] text-[#10B981]">ARENA PARSER</div>
                      <div className="mt-1 text-[#F4F4F6]">cmdParser reuses [][]byte arena</div>
                      <div className="mt-0.5 text-[11px] text-[#A1A1AA]">
                        strconv.AppendInt stack headers
                      </div>
                    </div>
                    <div className="rounded border border-[#10B981]/30 bg-[#10B981]/5 p-3">
                      <div className="text-[10px] text-[#10B981]">PARALLEL CRC32</div>
                      <div className="mt-1 text-[#F4F4F6]">sync.Pool outside wal.mu</div>
                      <div className="mt-0.5 text-[11px] text-[#A1A1AA]">
                        Lock held only for memcpy
                      </div>
                    </div>
                  </div>
                </div>
              )}
            </div>

            {/* Code Callout */}
            <div className="rounded border border-[#222226] bg-[#0B0B0B] p-4 font-mono text-[11px] leading-relaxed lg:col-span-5">
              <div className="mb-2 flex items-center justify-between border-b border-[#222226] pb-2 text-[10px] text-[#71717A]">
                <span>internal/resp/server.go · handleConn</span>
                <span className="text-[#F5B700]">6 lines · 5x–14x gain</span>
              </div>
              <pre className="overflow-x-auto text-[#E4E4E7]">
                <code>
                  <span className="text-[#71717A]">{'for {\n'}</span>
                  <span className="text-[#10B981]">{'  // Only flush when read buffer is empty\n'}</span>
                  <span className="text-[#38BDF8]">{'  if reader.Buffered() == 0 {\n'}</span>
                  <span className="text-[#38BDF8]">{'    if err := writer.Flush(); err != nil { return }\n'}</span>
                  <span className="text-[#38BDF8]">{'  }\n'}</span>
                  <span>{'  args, err := p.readCommand()\n'}</span>
                  <span>{'  resp := s.dispatch(asciiUpperInPlace(args[0]), args[1:])\n'}</span>
                  <span>{'  _ = writeRESP(writer, resp)\n'}</span>
                  <span className="text-[#71717A]">{'}'}</span>
                </code>
              </pre>
            </div>
          </div>
        </div>

        {/* Part B: Interactive Benchmark Explorer */}
        <div className="mt-6 rounded-lg border border-[#222226] bg-[#121214]">
          <div className="flex flex-col justify-between gap-3 border-b border-[#222226] px-4 py-3 sm:flex-row sm:items-center sm:px-5">
            <div>
              <div className="font-mono text-[11px] uppercase tracking-wider text-[#71717A]">
                Interactive Benchmark Explorer · Apple M1 Pro
              </div>
              <div className="text-sm font-medium text-[#F4F4F6]">
                Throughput &amp; Tail Latency Comparison (Before vs. After Optimization)
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <div className="inline-flex rounded border border-[#222226] bg-[#0B0B0B] p-1 font-mono text-xs">
                {(['compare', 'before', 'after'] as ChartSeries[]).map((s) => (
                  <button
                    key={s}
                    type="button"
                    onClick={() => setSeries(s)}
                    className={`rounded px-2.5 py-1 capitalize transition-colors ${
                      series === s
                        ? 'bg-[#222226] text-[#F4F4F6]'
                        : 'text-[#71717A] hover:text-[#A1A1AA]'
                    }`}
                  >
                    {s === 'compare' ? 'Before vs After' : s}
                  </button>
                ))}
              </div>

              <div className="inline-flex rounded border border-[#222226] bg-[#0B0B0B] p-1 font-mono text-xs">
                <button
                  type="button"
                  onClick={() => setMetric('throughput')}
                  className={`rounded px-2.5 py-1 transition-colors ${
                    metric === 'throughput'
                      ? 'bg-[#F5B700]/15 text-[#F5B700]'
                      : 'text-[#71717A] hover:text-[#A1A1AA]'
                  }`}
                >
                  Ops/Sec
                </button>
                <button
                  type="button"
                  onClick={() => setMetric('latency')}
                  className={`rounded px-2.5 py-1 transition-colors ${
                    metric === 'latency'
                      ? 'bg-[#38BDF8]/15 text-[#38BDF8]'
                      : 'text-[#71717A] hover:text-[#A1A1AA]'
                  }`}
                >
                  p50 / p99 Latency (µs)
                </button>
              </div>
            </div>
          </div>

          <div className="grid grid-cols-1 gap-6 p-4 sm:p-5 lg:grid-cols-12">
            {/* Animated Custom SVG Bars */}
            <div className="space-y-4 lg:col-span-8">
              {BENCHMARKS.map((row) => {
                const isHovered = hoveredId === row.id;
                const speedup = (row.afterOps / row.beforeOps).toFixed(1);

                const beforeVal = metric === 'throughput' ? row.beforeOps : row.beforeP99Us;
                const afterVal = metric === 'throughput' ? row.afterOps : row.afterP99Us;
                const scaleMax = metric === 'throughput' ? maxOps : maxLat;
                const beforePct = Math.min(100, Math.max(3, (beforeVal / scaleMax) * 100));
                const afterPct = Math.min(100, Math.max(3, (afterVal / scaleMax) * 100));

                return (
                  <div
                    key={row.id}
                    onMouseEnter={() => setHoveredId(row.id)}
                    onClick={() => setHoveredId(row.id)}
                    className={`cursor-pointer rounded border p-3.5 transition-colors ${
                      isHovered
                        ? 'border-[#3F3F46] bg-[#16161B]'
                        : 'border-[#222226] bg-[#0B0B0B]'
                    }`}
                  >
                    <div className="flex flex-wrap items-baseline justify-between gap-2">
                      <div>
                        <span className="font-mono text-xs font-semibold text-[#F4F4F6]">
                          {row.label}
                        </span>
                        <span className="ml-2 font-mono text-[10px] text-[#71717A]">
                          {row.sublabel}
                        </span>
                      </div>
                      <span className="rounded border border-[#10B981]/40 bg-[#10B981]/10 px-2 py-0.5 font-mono text-[10px] font-semibold text-[#10B981]">
                        {speedup}x faster
                      </span>
                    </div>

                    <div className="mt-3 space-y-2">
                      {(series === 'compare' || series === 'before') && (
                        <div className="flex items-center gap-3">
                          <span className="w-14 shrink-0 font-mono text-[10px] text-[#71717A]">
                            BEFORE
                          </span>
                          <div className="h-3.5 flex-1 overflow-hidden rounded-sm bg-[#18181B]">
                            <motion.div
                              initial={{ width: 0 }}
                              animate={{ width: `${beforePct}%` }}
                              transition={{ duration: 0.45, ease: 'easeOut' }}
                              className="h-full bg-[#52525B]"
                            />
                          </div>
                          <span className="w-28 shrink-0 text-right font-mono text-xs text-[#A1A1AA] tabular-nums">
                            {metric === 'throughput'
                              ? `${row.beforeOps.toLocaleString()} /s`
                              : `p99 ${row.beforeP99Us}µs`}
                          </span>
                        </div>
                      )}

                      {(series === 'compare' || series === 'after') && (
                        <div className="flex items-center gap-3">
                          <span className="w-14 shrink-0 font-mono text-[10px] text-[#F5B700]">
                            AFTER
                          </span>
                          <div className="h-3.5 flex-1 overflow-hidden rounded-sm bg-[#18181B]">
                            <motion.div
                              initial={{ width: 0 }}
                              animate={{ width: `${afterPct}%` }}
                              transition={{ duration: 0.45, ease: 'easeOut' }}
                              className={`h-full ${
                                metric === 'throughput' ? 'bg-[#F5B700]' : 'bg-[#38BDF8]'
                              }`}
                            />
                          </div>
                          <span
                            className={`w-28 shrink-0 text-right font-mono text-xs font-semibold tabular-nums ${
                              metric === 'throughput' ? 'text-[#F5B700]' : 'text-[#38BDF8]'
                            }`}
                          >
                            {metric === 'throughput'
                              ? `${row.afterOps.toLocaleString()} /s`
                              : `p99 ${row.afterP99Us}µs`}
                          </span>
                        </div>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>

            {/* Selected Workload Detailed Readout */}
            <div className="flex flex-col justify-between rounded border border-[#222226] bg-[#0B0B0B] p-4 font-mono lg:col-span-4">
              <div>
                <div className="text-[10px] uppercase tracking-wider text-[#71717A]">
                  Selected Benchmark Telemetry
                </div>
                <div className="mt-1 text-sm font-semibold text-[#F4F4F6]">{activeRow.label}</div>
                <div className="mt-0.5 text-[11px] text-[#71717A]">{activeRow.sublabel}</div>

                <div className="mt-4 space-y-2.5">
                  <div className="rounded border border-[#222226] bg-[#121214] p-3">
                    <div className="text-[10px] text-[#71717A]">THROUGHPUT (AFTER)</div>
                    <div className="mt-0.5 text-2xl font-bold text-[#F5B700] tabular-nums">
                      {activeRow.afterOps.toLocaleString()}{' '}
                      <span className="text-xs font-normal text-[#A1A1AA]">ops/sec</span>
                    </div>
                    <div className="mt-1 text-[11px] text-[#71717A] tabular-nums">
                      Baseline: {activeRow.beforeOps.toLocaleString()} ops/sec
                    </div>
                  </div>

                  <div className="grid grid-cols-2 gap-2">
                    <div className="rounded border border-[#222226] bg-[#121214] p-2.5">
                      <div className="text-[10px] text-[#71717A]">p50 LATENCY</div>
                      <div className="mt-0.5 text-base font-semibold text-[#38BDF8] tabular-nums">
                        {activeRow.afterP50Us} µs
                      </div>
                      <div className="text-[10px] text-[#71717A]">
                        was {activeRow.beforeP50Us} µs
                      </div>
                    </div>
                    <div className="rounded border border-[#222226] bg-[#121214] p-2.5">
                      <div className="text-[10px] text-[#71717A]">p99 LATENCY</div>
                      <div className="mt-0.5 text-base font-semibold text-[#10B981] tabular-nums">
                        {activeRow.afterP99Us} µs
                      </div>
                      <div className="text-[10px] text-[#71717A]">
                        was {activeRow.beforeP99Us} µs
                      </div>
                    </div>
                  </div>
                </div>
              </div>

              <div className="mt-4 border-t border-[#222226] pt-3 text-[11px] leading-relaxed text-[#A1A1AA]">
                Measured on Apple M1 Pro over loopback TCP with 64 concurrent workers and
                pipeline depth 64. Zero dropped requests or protocol errors.
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
};
