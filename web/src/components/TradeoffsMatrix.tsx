import React from 'react';

const SOLVED_TODAY = [
  {
    title: 'Single-Node 2.05M Ops/Sec Throughput',
    detail:
      'In-process cache, DocStore, and broker eliminate inter-service TCP hops and JSON serialization overhead between storage tiers.',
    tag: 'VERIFIED',
  },
  {
    title: 'Atomic Outbox (TX.EXEC)',
    detail:
      'Doc write, cache invalidation, and queue publish pack into one OpTxCommit WAL frame—no 2PC, no polling workers, no dual-write gap.',
    tag: 'ATOMIC WAL',
  },
  {
    title: 'Drop-In RESP2 Wire Compatibility',
    detail:
      'Speaks native Redis RESP2 on :6380 including CONFIG GET compatibility so redis-cli, redis-py, redis-benchmark, and memtier_benchmark work unchanged.',
    tag: 'RESP2',
  },
  {
    title: 'Deterministic testing/synctest Verification',
    detail:
      'Virtual-clock unit tests deterministically prove 10s TTL eviction and 30s broker lease redelivery without flaky time.Sleep() waits.',
    tag: 'SYNCTEST',
  },
  {
    title: 'Self-Healing Torn-Tail Recovery',
    detail:
      'CRC32 covers [OpType+Payload] excluding PayloadLen; wal.Open() truncates torn crash writes back to validOffset automatically.',
    tag: 'CRC32',
  },
];

const V2_TRADEOFFS = [
  {
    title: 'No WAL Compaction / Snapshotting Yet',
    detail:
      'The append-only WAL grows monotonically across writes and restarts. Periodic point-in-time snapshots + log compaction are scoped for v2.',
    scope: 'v2 ROADMAP',
  },
  {
    title: 'RAM-Bound Working Set',
    detail:
      'All cache keys, JSON documents, inverted secondary indexes, and queue states live in memory and are rebuilt via WAL replay on boot.',
    scope: 'BY DESIGN',
  },
  {
    title: 'Single-Node (No Raft Replication)',
    detail:
      'Engineered as a high-speed vertical single-node engine. Multi-node Raft consensus and read replicas are outside v1 scope.',
    scope: 'SINGLE-NODE',
  },
  {
    title: 'Page-Cache Group Commit vs. Per-Op fsync',
    detail:
      'Defaults to 2ms buffered OS page-cache flushes (syncOnFlush=false) to reach 1M–2M ops/s. Enabling fsync per flush trades throughput for strict power-loss durability.',
    scope: 'CONFIGURABLE',
  },
  {
    title: 'Global WAL Mutex on Writes',
    detail:
      'GET scales linearly across 16 shards (1.69M+ req/s), while writes copy encoded frames sequentially under wal.mu. Sharded WAL segments are the next scaling step.',
    scope: 'NEXT BOTTLENECK',
  },
];

export const TradeoffsMatrix: React.FC = () => {
  return (
    <section id="tradeoffs" className="py-16">
      <div className="mx-auto max-w-6xl px-4 sm:px-6">
        <div>
          <div className="font-mono text-xs uppercase tracking-wider text-[#F5B700]">
            05 · Engineering Tradeoffs &amp; Scope
          </div>
          <h2 className="mt-1.5 text-2xl font-semibold tracking-tight text-[#F4F4F6] sm:text-3xl">
            Honest Architecture Matrix
          </h2>
          <p className="mt-2 max-w-2xl text-sm leading-relaxed text-[#A1A1AA]">
            Every storage engine makes explicit compromises between latency, durability, and
            operational complexity. Here is exactly what <code className="font-mono text-[#F4F4F6]">fluxd</code>{' '}
            guarantees in v1 and what remains intentionally unbuilt.
          </p>
        </div>

        <div className="mt-8 grid grid-cols-1 gap-6 lg:grid-cols-2">
          {/* Solved Today */}
          <div className="rounded-lg border border-[#222226] bg-[#121214]">
            <div className="flex items-center justify-between border-b border-[#222226] px-5 py-3.5">
              <div className="flex items-center gap-2 font-mono text-xs font-semibold text-[#10B981]">
                <span className="h-2 w-2 rounded-full bg-[#10B981]" />
                <span>SOLVED TODAY (v1 PRODUCTION KERNEL)</span>
              </div>
              <span className="font-mono text-[10px] text-[#71717A]">go test -race ./...</span>
            </div>

            <div className="divide-y divide-[#222226]">
              {SOLVED_TODAY.map((item) => (
                <div key={item.title} className="p-4 sm:px-5">
                  <div className="flex items-center justify-between gap-2">
                    <h3 className="font-mono text-xs font-semibold text-[#F4F4F6]">
                      {item.title}
                    </h3>
                    <span className="shrink-0 rounded border border-[#10B981]/35 bg-[#10B981]/10 px-2 py-0.5 font-mono text-[10px] text-[#10B981]">
                      {item.tag}
                    </span>
                  </div>
                  <p className="mt-1.5 text-xs leading-relaxed text-[#A1A1AA]">{item.detail}</p>
                </div>
              ))}
            </div>
          </div>

          {/* Explicit v2 Tradeoffs */}
          <div className="rounded-lg border border-[#222226] bg-[#121214]">
            <div className="flex items-center justify-between border-b border-[#222226] px-5 py-3.5">
              <div className="flex items-center gap-2 font-mono text-xs font-semibold text-[#F5B700]">
                <span className="h-2 w-2 rounded-full bg-[#F5B700]" />
                <span>EXPLICIT TRADEOFFS &amp; v2 BOUNDARIES</span>
              </div>
              <span className="font-mono text-[10px] text-[#71717A]">TRANSPARENT SCOPE</span>
            </div>

            <div className="divide-y divide-[#222226]">
              {V2_TRADEOFFS.map((item) => (
                <div key={item.title} className="p-4 sm:px-5">
                  <div className="flex items-center justify-between gap-2">
                    <h3 className="font-mono text-xs font-semibold text-[#F4F4F6]">
                      {item.title}
                    </h3>
                    <span className="shrink-0 rounded border border-[#F5B700]/35 bg-[#F5B700]/10 px-2 py-0.5 font-mono text-[10px] text-[#F5B700]">
                      {item.scope}
                    </span>
                  </div>
                  <p className="mt-1.5 text-xs leading-relaxed text-[#A1A1AA]">{item.detail}</p>
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>
    </section>
  );
};
