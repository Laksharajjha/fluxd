import React, { useState } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

type TopologyMode = 'legacy' | 'fluxd';

export const HeroArchitecture: React.FC = () => {
  const [mode, setMode] = useState<TopologyMode>('fluxd');
  const [copied, setCopied] = useState(false);

  const installCmd = 'go install github.com/Laksharajjha/fluxd/cmd/fluxd@latest';

  const copyInstall = async () => {
    try {
      await navigator.clipboard.writeText(installCmd);
      setCopied(true);
      setTimeout(() => setCopied(false), 1800);
    } catch {
      // ignore clipboard errors
    }
  };

  return (
    <section id="architecture" className="relative border-b border-[#222226] bg-blueprint-grid">
      <div className="mx-auto max-w-6xl px-4 pb-16 pt-12 sm:px-6 sm:pt-16">
        {/* Eyebrow */}
        <div className="mb-5 flex flex-wrap items-center gap-2 font-mono text-[11px] uppercase tracking-wider text-[#A1A1AA]">
          <span className="inline-flex items-center gap-1.5 rounded border border-[#F5B700]/35 bg-[#F5B700]/10 px-2 py-0.5 text-[#F5B700]">
            <span className="h-1.5 w-1.5 rounded-full bg-[#F5B700]" />
            Unified Storage + Broker + Cache
          </span>
          <span className="rounded border border-[#222226] bg-[#121214] px-2 py-0.5 text-[#A1A1AA]">
            Zero External Dependencies
          </span>
          <span className="rounded border border-[#222226] bg-[#121214] px-2 py-0.5 text-[#38BDF8]">
            RESP2 :6380 · HTTP :8080
          </span>
        </div>

        {/* Headline */}
        <h1 className="max-w-4xl text-3xl font-semibold tracking-tight text-[#F4F4F6] sm:text-5xl sm:leading-[1.08]">
          One Binary. Zero External Dependencies.{' '}
          <span className="font-mono text-[#F5B700] tabular-nums">2.05M Ops/Sec.</span>
        </h1>

        <p className="mt-4 max-w-2xl text-base leading-relaxed text-[#A1A1AA]">
          <code className="font-mono text-[#F4F4F6]">fluxd</code> collapses an inverted-index JSON
          document store, a lease-based message broker with DLQ, and a 16-shard TTL cache into one
          Go process sharing a single CRC32 write-ahead log. Execute{' '}
          <code className="rounded border border-[#222226] bg-[#121214] px-1.5 py-0.5 font-mono text-xs text-[#F5B700]">
            TX.EXEC
          </code>{' '}
          atomically without outbox polling or dual-write failure windows.
        </p>

        {/* Action bar */}
        <div className="mt-7 flex flex-col gap-3 sm:flex-row sm:items-center">
          <a
            href="https://github.com/Laksharajjha/fluxd"
            target="_blank"
            rel="noreferrer"
            className="inline-flex items-center justify-center gap-2 rounded border border-[#F5B700] bg-[#F5B700] px-4 py-2.5 font-mono text-xs font-semibold text-[#0B0B0B] transition-colors hover:bg-[#ffc61a]"
          >
            <span>Inspect Source on GitHub</span>
            <span aria-hidden="true">-&gt;</span>
          </a>

          <button
            type="button"
            onClick={copyInstall}
            className="group flex items-center justify-between gap-3 rounded border border-[#222226] bg-[#121214] px-3.5 py-2.5 text-left font-mono text-xs text-[#E4E4E7] transition-colors hover:border-[#3F3F46]"
          >
            <span className="truncate">
              <span className="mr-2 text-[#71717A]">$</span>
              {installCmd}
            </span>
            <span className="shrink-0 rounded border border-[#222226] bg-[#0B0B0B] px-2 py-0.5 text-[10px] font-medium text-[#F5B700]">
              {copied ? 'COPIED' : 'COPY'}
            </span>
          </button>
        </div>

        {/* Interactive Dual-Mode Topology */}
        <div className="mt-12 rounded-lg border border-[#222226] bg-[#121214]">
          {/* Diagram Toolbar */}
          <div className="flex flex-col justify-between gap-3 border-b border-[#222226] px-4 py-3 sm:flex-row sm:items-center sm:px-5">
            <div>
              <div className="font-mono text-[11px] uppercase tracking-wider text-[#71717A]">
                Interactive Topology · Fig 1.0
              </div>
              <div className="text-sm font-medium text-[#F4F4F6]">
                The Architecture Collapse: Outbox Transaction Path
              </div>
            </div>

            <div
              role="tablist"
              aria-label="Architecture topology mode"
              className="inline-flex rounded border border-[#222226] bg-[#0B0B0B] p-1"
            >
              <button
                type="button"
                role="tab"
                aria-selected={mode === 'legacy'}
                onClick={() => setMode('legacy')}
                className={`rounded px-3 py-1.5 font-mono text-xs transition-colors ${
                  mode === 'legacy'
                    ? 'bg-[#F43F5E]/15 text-[#F43F5E] border border-[#F43F5E]/40'
                    : 'text-[#A1A1AA] hover:text-[#F4F4F6] border border-transparent'
                }`}
              >
                Legacy Stack (4 Daemons)
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={mode === 'fluxd'}
                onClick={() => setMode('fluxd')}
                className={`rounded px-3 py-1.5 font-mono text-xs transition-colors ${
                  mode === 'fluxd'
                    ? 'bg-[#F5B700]/15 text-[#F5B700] border border-[#F5B700]/40'
                    : 'text-[#A1A1AA] hover:text-[#F4F4F6] border border-transparent'
                }`}
              >
                fluxd Unified Engine
              </button>
            </div>
          </div>

          {/* Diagram Canvas */}
          <div className="relative overflow-hidden p-4 sm:p-6">
            <AnimatePresence mode="wait">
              {mode === 'legacy' ? (
                <motion.div
                  key="legacy-canvas"
                  initial={{ opacity: 0.4 }}
                  animate={{ opacity: 1 }}
                  exit={{ opacity: 0.4 }}
                  transition={{ duration: 0.2 }}
                  className="space-y-4"
                >
                  {/* Legacy 4-daemon horizontal pipeline */}
                  <div className="grid grid-cols-1 gap-3 lg:grid-cols-12 lg:items-center">
                    {/* Client / App */}
                    <div className="lg:col-span-2 rounded border border-[#222226] bg-[#0B0B0B] p-3">
                      <div className="font-mono text-[10px] text-[#38BDF8]">CLIENT</div>
                      <div className="mt-1 font-mono text-xs font-semibold text-[#F4F4F6]">
                        App Service
                      </div>
                      <div className="mt-1 font-mono text-[10px] text-[#71717A]">
                        JSON marshal + SQL
                      </div>
                    </div>

                    {/* Hop 1 SVG */}
                    <div className="hidden lg:flex lg:col-span-1 items-center justify-center">
                      <PacketWire color="#38BDF8" label="TCP #1" />
                    </div>

                    {/* Postgres */}
                    <motion.div
                      layoutId="node-docstore"
                      className="lg:col-span-3 rounded border border-[#222226] bg-[#0B0B0B] p-3.5"
                    >
                      <div className="flex items-center justify-between">
                        <span className="font-mono text-[10px] text-[#A1A1AA]">DAEMON 1 · :5432</span>
                        <span className="rounded bg-[#222226] px-1.5 py-0.5 font-mono text-[10px] text-[#A1A1AA]">
                          fsync #1
                        </span>
                      </div>
                      <div className="mt-1 font-mono text-sm font-semibold text-[#F4F4F6]">
                        PostgreSQL + Outbox Table
                      </div>
                      <div className="mt-1.5 font-mono text-[11px] text-[#71717A]">
                        INSERT orders + INSERT outbox_events
                      </div>
                    </motion.div>

                    {/* Hop 2 + Dual Write Hazard */}
                    <div className="flex items-center justify-center lg:col-span-1">
                      <PacketWire color="#F43F5E" label="POLL" dashed />
                    </div>

                    {/* Outbox Relay Worker */}
                    <div className="lg:col-span-2 rounded border border-dashed border-[#F43F5E]/50 bg-[#F43F5E]/5 p-3">
                      <div className="font-mono text-[10px] text-[#F43F5E]">DAEMON 2 · WORKER</div>
                      <div className="mt-1 font-mono text-xs font-semibold text-[#F4F4F6]">
                        Outbox Poller
                      </div>
                      <div className="mt-1 font-mono text-[10px] text-[#F43F5E]">
                        Dual-write failure window
                      </div>
                    </div>

                    {/* Hop 3 + 4 */}
                    <div className="hidden lg:flex lg:col-span-1 items-center justify-center">
                      <PacketWire color="#F43F5E" label="TCP #3/4" dashed />
                    </div>

                    {/* Redis + RabbitMQ split */}
                    <div className="lg:col-span-2 flex flex-col gap-2.5">
                      <motion.div
                        layoutId="node-cache"
                        className="rounded border border-[#222226] bg-[#0B0B0B] p-2.5"
                      >
                        <div className="flex items-center justify-between font-mono text-[10px]">
                          <span className="text-[#38BDF8]">DAEMON 3 · :6379</span>
                          <span className="text-[#71717A]">DEL</span>
                        </div>
                        <div className="mt-0.5 font-mono text-xs font-semibold text-[#F4F4F6]">
                          Redis Cache
                        </div>
                      </motion.div>

                      <motion.div
                        layoutId="node-broker"
                        className="rounded border border-[#222226] bg-[#0B0B0B] p-2.5"
                      >
                        <div className="flex items-center justify-between font-mono text-[10px]">
                          <span className="text-[#F5B700]">DAEMON 4 · :5672</span>
                          <span className="text-[#71717A]">fsync #2</span>
                        </div>
                        <div className="mt-0.5 font-mono text-xs font-semibold text-[#F4F4F6]">
                          RabbitMQ Broker
                        </div>
                      </motion.div>
                    </div>
                  </div>

                  {/* Failure Diagnosis Banner */}
                  <div className="flex flex-col gap-2 rounded border border-[#F43F5E]/30 bg-[#F43F5E]/5 px-4 py-3 font-mono text-xs sm:flex-row sm:items-center sm:justify-between">
                    <div className="text-[#F4F4F6]">
                      <span className="mr-2 font-semibold text-[#F43F5E]">FAILURE SURFACE:</span>
                      4 TCP hops, 2 separate WAL/fsync paths, and 50ms+ outbox polling lag. A
                      crash between DB commit and cache/broker emit leaves stale reads or phantom
                      events.
                    </div>
                    <span className="shrink-0 text-[#F43F5E]">~15k–80k ops/s</span>
                  </div>
                </motion.div>
              ) : (
                <motion.div
                  key="fluxd-canvas"
                  initial={{ opacity: 0.4 }}
                  animate={{ opacity: 1 }}
                  exit={{ opacity: 0.4 }}
                  transition={{ duration: 0.2 }}
                  className="space-y-4"
                >
                  <div className="grid grid-cols-1 gap-4 lg:grid-cols-12 lg:items-stretch">
                    {/* Client + Single RESP2 Hop */}
                    <div className="flex flex-col justify-center gap-3 lg:col-span-3">
                      <div className="rounded border border-[#222226] bg-[#0B0B0B] p-3.5">
                        <div className="font-mono text-[10px] text-[#38BDF8]">
                          CLIENT · PIPELINED RESP2
                        </div>
                        <div className="mt-1 font-mono text-xs font-semibold text-[#F4F4F6]">
                          redis-cli / redis-py / Go
                        </div>
                        <div className="mt-2 rounded bg-[#121214] p-2 font-mono text-[10px] leading-relaxed text-[#A1A1AA]">
                          TX.EXEC orders ord_99 &#123;...&#125; cache:ord_99 events &#123;...&#125;
                        </div>
                      </div>
                      <div className="hidden items-center justify-center lg:flex">
                        <PacketWire color="#38BDF8" label="1 TCP HOP · :6380" />
                      </div>
                    </div>

                    {/* Unified Single Process Container */}
                    <div className="rounded-lg border border-[#F5B700]/45 bg-[#0B0B0B] p-4 lg:col-span-9">
                      <div className="mb-3 flex flex-wrap items-center justify-between gap-2 border-b border-[#222226] pb-2.5">
                        <div className="flex items-center gap-2 font-mono text-xs font-semibold text-[#F5B700]">
                          <span className="h-2 w-2 rounded-full bg-[#10B981]" />
                          <span>fluxd Single OS Process</span>
                        </div>
                        <div className="flex flex-wrap gap-2 font-mono text-[10px] text-[#A1A1AA]">
                          <span className="rounded border border-[#222226] bg-[#121214] px-2 py-0.5 text-[#38BDF8]">
                            64KB Coalesced RESP2
                          </span>
                          <span className="rounded border border-[#222226] bg-[#121214] px-2 py-0.5 text-[#10B981]">
                            Zero IPC Serialization
                          </span>
                        </div>
                      </div>

                      {/* 3 In-Memory Engines */}
                      <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
                        <motion.div
                          layoutId="node-docstore"
                          className="rounded border border-[#222226] bg-[#121214] p-3"
                        >
                          <div className="font-mono text-[10px] text-[#F5B700]">ENGINE 1 · IN-MEM</div>
                          <div className="mt-1 font-mono text-xs font-semibold text-[#F4F4F6]">
                            DocStore + Indexes
                          </div>
                          <div className="mt-1 font-mono text-[10px] text-[#71717A]">
                            PutNoWAL() + O(1) index update
                          </div>
                        </motion.div>

                        <motion.div
                          layoutId="node-cache"
                          className="rounded border border-[#222226] bg-[#121214] p-3"
                        >
                          <div className="font-mono text-[10px] text-[#38BDF8]">ENGINE 2 · 16-SHARD</div>
                          <div className="mt-1 font-mono text-xs font-semibold text-[#F4F4F6]">
                            ShardedCache (TTL)
                          </div>
                          <div className="mt-1 font-mono text-[10px] text-[#71717A]">
                            DelNoWAL() · fnv32a(k) &amp; 15
                          </div>
                        </motion.div>

                        <motion.div
                          layoutId="node-broker"
                          className="rounded border border-[#222226] bg-[#121214] p-3"
                        >
                          <div className="font-mono text-[10px] text-[#10B981]">ENGINE 3 · LEASE+DLQ</div>
                          <div className="mt-1 font-mono text-xs font-semibold text-[#F4F4F6]">
                            Broker Queues
                          </div>
                          <div className="mt-1 font-mono text-[10px] text-[#71717A]">
                            PublishNoWAL() · 30s leases
                          </div>
                        </motion.div>
                      </div>

                      {/* Shared Group-Commit WAL bar */}
                      <div className="mt-3 rounded border border-[#10B981]/45 bg-[#10B981]/5 p-3">
                        <div className="flex flex-col justify-between gap-2 sm:flex-row sm:items-center">
                          <div className="font-mono text-xs">
                            <span className="font-semibold text-[#10B981]">
                              SHARED GROUP-COMMIT WAL
                            </span>
                            <span className="ml-2 text-[#A1A1AA]">
                              ./data/fluxd.wal · 256KB bufio + sync.Pool CRC32
                            </span>
                          </div>
                          <span className="font-mono text-[10px] text-[#10B981]">
                            1 ATOMIC OpTxCommit FRAME (0x06)
                          </span>
                        </div>
                        <div className="mt-2 h-1.5 w-full overflow-hidden rounded-full bg-[#18181B]">
                          <motion.div
                            className="h-full w-1/3 rounded-full bg-[#10B981]"
                            animate={{ x: ['-100%', '350%'] }}
                            transition={{ duration: 1.8, repeat: Infinity, ease: 'linear' }}
                          />
                        </div>
                      </div>
                    </div>
                  </div>

                  {/* Unified Summary Banner */}
                  <div className="flex flex-col gap-2 rounded border border-[#10B981]/30 bg-[#10B981]/5 px-4 py-3 font-mono text-xs sm:flex-row sm:items-center sm:justify-between">
                    <div className="text-[#F4F4F6]">
                      <span className="mr-2 font-semibold text-[#10B981]">ATOMICITY GUARANTEED:</span>
                      Doc write, cache invalidation, and event publish pack into one WAL frame
                      before memory mutation. Crash before apply heals automatically on WAL replay.
                    </div>
                    <span className="shrink-0 font-semibold text-[#F5B700]">2,049,248 ops/s</span>
                  </div>
                </motion.div>
              )}
            </AnimatePresence>

            {/* Telemetry Comparison Strip */}
            <div className="mt-5 grid grid-cols-2 gap-3 border-t border-[#222226] pt-4 sm:grid-cols-4">
              <MetricCell
                label="Network Hops (TX)"
                value={mode === 'legacy' ? '4 TCP hops' : '1 TCP hop'}
                accent={mode === 'legacy' ? 'fault' : 'amber'}
              />
              <MetricCell
                label="External Daemons"
                value={mode === 'legacy' ? '4 processes' : '0 (1 binary)'}
                accent={mode === 'legacy' ? 'fault' : 'wal'}
              />
              <MetricCell
                label="Outbox Consistency"
                value={mode === 'legacy' ? 'Polled / Dual-Write' : 'Single WAL Frame'}
                accent={mode === 'legacy' ? 'fault' : 'wal'}
              />
              <MetricCell
                label="Measured Peak"
                value={mode === 'legacy' ? '~15k–80k ops/s' : '2.05M ops/s'}
                accent={mode === 'legacy' ? 'muted' : 'amber'}
              />
            </div>
          </div>
        </div>
      </div>
    </section>
  );
};

const PacketWire: React.FC<{ color: string; label: string; dashed?: boolean }> = ({
  color,
  label,
  dashed = false,
}) => (
  <div className="flex w-full flex-col items-center gap-1">
    <svg viewBox="0 0 80 16" className="h-4 w-full overflow-visible" aria-hidden="true">
      <line
        x1="2"
        y1="8"
        x2="78"
        y2="8"
        stroke={color}
        strokeOpacity="0.45"
        strokeWidth="1.5"
        strokeDasharray={dashed ? '4 3' : undefined}
      />
      <motion.circle
        r="3"
        cy="8"
        fill={color}
        initial={{ cx: 4 }}
        animate={{ cx: [4, 76] }}
        transition={{ duration: 1.2, repeat: Infinity, ease: 'linear' }}
      />
    </svg>
    <span className="font-mono text-[9px] tracking-tight" style={{ color }}>
      {label}
    </span>
  </div>
);

const MetricCell: React.FC<{
  label: string;
  value: string;
  accent: 'amber' | 'wal' | 'fault' | 'muted';
}> = ({ label, value, accent }) => {
  const colorMap = {
    amber: 'text-[#F5B700]',
    wal: 'text-[#10B981]',
    fault: 'text-[#F43F5E]',
    muted: 'text-[#A1A1AA]',
  };
  return (
    <div className="rounded border border-[#222226] bg-[#0B0B0B] px-3 py-2.5">
      <div className="font-mono text-[10px] uppercase tracking-wider text-[#71717A]">{label}</div>
      <div className={`mt-0.5 font-mono text-sm font-semibold tabular-nums ${colorMap[accent]}`}>
        {value}
      </div>
    </div>
  );
};
