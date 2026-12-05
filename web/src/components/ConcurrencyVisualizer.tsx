import React, { useEffect, useMemo, useState } from 'react';
import { motion, AnimatePresence } from 'framer-motion';
import { fnv32a } from '../lib/fluxdCodec';

type EngineTab = 'shards' | 'index' | 'broker';

const TABS: { id: EngineTab; label: string; module: string }[] = [
  { id: 'shards', label: '16-Shard Lock Striping', module: 'ShardedCache' },
  { id: 'index', label: 'Inverted Secondary Index Cleanup', module: 'DocStore' },
  { id: 'broker', label: 'Visibility Leases & DLQ', module: 'Broker' },
];

export const ConcurrencyVisualizer: React.FC = () => {
  const [activeTab, setActiveTab] = useState<EngineTab>('shards');

  const onTabKeyDown = (e: React.KeyboardEvent, idx: number) => {
    if (e.key === 'ArrowRight') {
      e.preventDefault();
      setActiveTab(TABS[(idx + 1) % TABS.length].id);
    } else if (e.key === 'ArrowLeft') {
      e.preventDefault();
      setActiveTab(TABS[(idx - 1 + TABS.length) % TABS.length].id);
    }
  };

  return (
    <section id="concurrency" className="border-b border-[#222226] py-16">
      <div className="mx-auto max-w-6xl px-4 sm:px-6">
        <div>
          <div className="font-mono text-xs uppercase tracking-wider text-[#F5B700]">
            03 · Engine Internals &amp; State Machines
          </div>
          <h2 className="mt-1.5 text-2xl font-semibold tracking-tight text-[#F4F4F6] sm:text-3xl">
            Zero-Contention Sharding, Index Hygiene &amp; Lease Semantics
          </h2>
          <p className="mt-2 max-w-2xl text-sm leading-relaxed text-[#A1A1AA]">
            Explore how each storage primitive enforces correctness without external coordinators:
            real <code className="font-mono text-[#F4F4F6]">fnv32a(key) &amp; 15</code> sharding,
            ghost-free inverted index updates, and{' '}
            <code className="font-mono text-[#F4F4F6]">testing/synctest</code> lease reclamation.
          </p>
        </div>

        <div className="mt-8 rounded-lg border border-[#222226] bg-[#121214]">
          {/* Accessible Tab Bar */}
          <div
            role="tablist"
            aria-label="fluxd engine internals"
            className="flex flex-wrap border-b border-[#222226] bg-[#0B0B0B]/60 px-2 pt-2 sm:px-4"
          >
            {TABS.map((t, idx) => {
              const selected = activeTab === t.id;
              return (
                <button
                  key={t.id}
                  id={`tab-${t.id}`}
                  type="button"
                  role="tab"
                  aria-selected={selected}
                  aria-controls={`panel-${t.id}`}
                  tabIndex={selected ? 0 : -1}
                  onClick={() => setActiveTab(t.id)}
                  onKeyDown={(e) => onTabKeyDown(e, idx)}
                  className={`relative mr-1 border-b-2 px-4 py-3 text-left font-mono text-xs transition-colors ${
                    selected
                      ? 'border-[#F5B700] text-[#F4F4F6]'
                      : 'border-transparent text-[#71717A] hover:text-[#A1A1AA]'
                  }`}
                >
                  <span className="mr-2 text-[10px] text-[#F5B700]">{t.module}</span>
                  <span>{t.label}</span>
                </button>
              );
            })}
          </div>

          <div className="p-4 sm:p-6">
            <AnimatePresence mode="wait">
              {activeTab === 'shards' && (
                <div key="shards" id="panel-shards" role="tabpanel" aria-labelledby="tab-shards">
                  <ShardedCacheSim />
                </div>
              )}
              {activeTab === 'index' && (
                <div key="index" id="panel-index" role="tabpanel" aria-labelledby="tab-index">
                  <DocStoreIndexSim />
                </div>
              )}
              {activeTab === 'broker' && (
                <div key="broker" id="panel-broker" role="tabpanel" aria-labelledby="tab-broker">
                  <BrokerLeaseSim />
                </div>
              )}
            </AnimatePresence>
          </div>
        </div>
      </div>
    </section>
  );
};

// -----------------------------------------------------------------------------
// Tab A: 16-Shard Lock Striping (fnv32a & 15)
// -----------------------------------------------------------------------------

interface ShardBucket {
  keys: string[];
  lockActive: boolean;
  lastHash?: string;
}

const SAMPLE_KEYS = [
  'user:1001',
  'session:9f2a',
  'rate:ip:10.0.0.4',
  'cart:ord_99',
  'feature:checkout_v2',
  'tok:auth_8821',
  'sku:laptop_m3',
  'geo:us-east-1',
  'inv:wh_04',
  'quota:org_77',
  'cache:ord_100',
  'lock:job_42',
  'user:1002',
  'session:3c8b',
  'rate:ip:10.0.0.9',
  'cart:ord_104',
  'feature:dark_ui',
  'tok:auth_9910',
  'sku:gpu_h100',
  'geo:eu-west-1',
  'inv:wh_11',
  'quota:org_12',
  'cache:ord_205',
  'lock:job_99',
  'user:4410',
  'session:7e1d',
  'rate:ip:192.168.1.8',
  'cart:ord_312',
  'feature:wal_v2',
  'tok:auth_1104',
  'sku:ssd_nvme',
  'geo:ap-south-1',
];

const ShardedCacheSim: React.FC = () => {
  const [shards, setShards] = useState<ShardBucket[]>(() =>
    Array.from({ length: 16 }, () => ({ keys: [], lockActive: false }))
  );
  const [customKey, setCustomKey] = useState('orders:ord_99');
  const [burstCount, setBurstCount] = useState(0);
  const [totalOps, setTotalOps] = useState(0);
  const [lastDispatch, setLastDispatch] = useState<{
    key: string;
    hashHex: string;
    shard: number;
  } | null>(null);

  const customHash = useMemo(() => fnv32a(customKey || ' '), [customKey]);
  const customShard = customHash & 15;

  const insertKey = (key: string) => {
    const h = fnv32a(key);
    const idx = h & 15;
    const hashHex = `0x${h.toString(16).padStart(8, '0')}`;

    setLastDispatch({ key, hashHex, shard: idx });
    setTotalOps((n) => n + 1);
    setShards((prev) =>
      prev.map((s, i) =>
        i === idx
          ? {
              keys: [key, ...s.keys.filter((k) => k !== key)].slice(0, 4),
              lockActive: true,
              lastHash: hashHex,
            }
          : s
      )
    );

    window.setTimeout(() => {
      setShards((prev) => prev.map((s, i) => (i === idx ? { ...s, lockActive: false } : s)));
    }, 320);
  };

  const burst32 = () => {
    setBurstCount((c) => c + 1);
    SAMPLE_KEYS.forEach((k, idx) => {
      window.setTimeout(() => {
        insertKey(`${k}${burstCount > 0 ? `#${burstCount}` : ''}`);
      }, Math.floor(idx / 8) * 90);
    });
  };

  const resetShards = () => {
    setShards(Array.from({ length: 16 }, () => ({ keys: [], lockActive: false })));
    setTotalOps(0);
    setLastDispatch(null);
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-col justify-between gap-3 lg:flex-row lg:items-center">
        <div className="flex flex-wrap items-center gap-2">
          <div className="flex items-center gap-2 rounded border border-[#222226] bg-[#0B0B0B] px-3 py-1.5">
            <span className="font-mono text-[11px] text-[#71717A]">key=</span>
            <input
              type="text"
              aria-label="Cache key to hash"
              value={customKey}
              onChange={(e) => setCustomKey(e.target.value)}
              className="w-40 bg-transparent font-mono text-xs text-[#F4F4F6] outline-none"
            />
            <span className="font-mono text-[10px] text-[#38BDF8]">
              fnv32a &amp; 15 = {customShard}
            </span>
          </div>
          <button
            type="button"
            onClick={() => customKey && insertKey(customKey)}
            className="rounded border border-[#222226] bg-[#0B0B0B] px-3 py-1.5 font-mono text-xs text-[#E4E4E7] hover:border-[#F5B700]/60 hover:text-[#F5B700]"
          >
            SET Key
          </button>
          <button
            type="button"
            onClick={burst32}
            className="rounded border border-[#F5B700] bg-[#F5B700] px-3.5 py-1.5 font-mono text-xs font-semibold text-[#0B0B0B] hover:bg-[#ffc61a]"
          >
            Burst 32 Concurrent Keys
          </button>
          <button
            type="button"
            onClick={resetShards}
            className="rounded border border-[#222226] bg-[#0B0B0B] px-2.5 py-1.5 font-mono text-xs text-[#71717A] hover:text-[#F4F4F6]"
          >
            Clear
          </button>
        </div>

        <div className="flex flex-wrap items-center gap-3 font-mono text-xs">
          <div className="rounded border border-[#222226] bg-[#0B0B0B] px-2.5 py-1">
            <span className="text-[#71717A]">Ops: </span>
            <span className="font-semibold text-[#F4F4F6] tabular-nums">{totalOps}</span>
          </div>
          <div className="rounded border border-[#10B981]/30 bg-[#10B981]/5 px-2.5 py-1 text-[#10B981]">
            16 Independent sync.RWMutex Lanes
          </div>
        </div>
      </div>

      {lastDispatch && (
        <div className="rounded border border-[#222226] bg-[#0B0B0B] px-3 py-2 font-mono text-xs text-[#A1A1AA]">
          <span className="text-[#F5B700]">ROUTING:</span>{' '}
          <code className="text-[#F4F4F6]">fnv32a(&quot;{lastDispatch.key}&quot;)</code> ={' '}
          <span className="text-[#38BDF8]">{lastDispatch.hashHex}</span> &amp;{' '}
          <span className="text-[#E4E4E7]">0x0F</span> -&gt;{' '}
          <span className="font-semibold text-[#10B981]">
            Shard {lastDispatch.shard.toString().padStart(2, '0')}
          </span>
        </div>
      )}

      {/* 16 Shards Grid */}
      <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4 lg:grid-cols-8">
        {shards.map((shard, idx) => {
          const isPreview = idx === customShard;
          return (
            <motion.div
              key={idx}
              animate={{
                borderColor: shard.lockActive
                  ? '#F5B700'
                  : isPreview
                  ? 'rgba(56, 189, 248, 0.5)'
                  : '#222226',
                backgroundColor: shard.lockActive ? 'rgba(245, 183, 0, 0.08)' : '#0B0B0B',
              }}
              transition={{ duration: 0.15 }}
              className="flex min-h-[104px] flex-col justify-between rounded border p-2.5 font-mono"
            >
              <div>
                <div className="flex items-center justify-between text-[10px]">
                  <span className="font-semibold text-[#E4E4E7]">
                    S{idx.toString().padStart(2, '0')}
                  </span>
                  <span
                    className={`rounded px-1 py-0.5 text-[9px] ${
                      shard.lockActive
                        ? 'bg-[#F5B700]/20 text-[#F5B700]'
                        : 'bg-[#18181B] text-[#71717A]'
                    }`}
                  >
                    {shard.lockActive ? 'W-LOCK' : 'IDLE'}
                  </span>
                </div>
                <div className="mt-2 space-y-1">
                  {shard.keys.length === 0 ? (
                    <div className="text-[10px] text-[#3F3F46]">empty</div>
                  ) : (
                    shard.keys.map((k) => (
                      <div
                        key={k}
                        className="truncate rounded bg-[#141418] px-1.5 py-0.5 text-[10px] text-[#A1A1AA]"
                        title={k}
                      >
                        {k}
                      </div>
                    ))
                  )}
                </div>
              </div>
              <div className="mt-2 text-[9px] text-[#71717A] tabular-nums">
                &amp; 15 == {idx}
              </div>
            </motion.div>
          );
        })}
      </div>
    </div>
  );
};

// -----------------------------------------------------------------------------
// Tab B: Inverted Secondary Index Cleanup (DocStore)
// -----------------------------------------------------------------------------

type OrderStatus = 'pending' | 'paid' | 'shipped' | 'cancelled';

const DocStoreIndexSim: React.FC = () => {
  const [ord99Status, setOrd99Status] = useState<OrderStatus>('pending');
  const [lastTransition, setLastTransition] = useState<{
    removed: OrderStatus | null;
    inserted: OrderStatus;
    stepLabel: string;
  }>({
    removed: null,
    inserted: 'pending',
    stepLabel: 'Initial insert: ord_99 indexed under status="pending"',
  });
  const [queryStatus, setQueryStatus] = useState<OrderStatus>('shipped');

  // Fixed sibling docs so DB.QUERY illustrates real set lookups
  const allDocs: Record<string, { status: OrderStatus; region: string }> = {
    ord_99: { status: ord99Status, region: 'us-east' },
    ord_100: { status: 'pending', region: 'eu-west' },
    ord_101: { status: 'shipped', region: 'us-east' },
  };

  const invertedStatus = useMemo(() => {
    const map: Record<OrderStatus, string[]> = {
      pending: [],
      paid: [],
      shipped: [],
      cancelled: [],
    };
    Object.entries(allDocs).forEach(([id, doc]) => {
      map[doc.status].push(id);
    });
    return map;
  }, [ord99Status]);

  const updateOrd99 = (next: OrderStatus) => {
    if (next === ord99Status) return;
    const prev = ord99Status;
    setOrd99Status(next);
    setQueryStatus(next);
    setLastTransition({
      removed: prev,
      inserted: next,
      stepLabel: `DB.PUT orders ord_99 '{"status":"${next}"}' -> deindex("${prev}") + index("${next}")`,
    });
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-col justify-between gap-3 sm:flex-row sm:items-center">
        <div className="flex flex-wrap items-center gap-2">
          <span className="font-mono text-xs text-[#A1A1AA]">Mutate ord_99 status:</span>
          {(['pending', 'paid', 'shipped', 'cancelled'] as OrderStatus[]).map((st) => (
            <button
              key={st}
              type="button"
              onClick={() => updateOrd99(st)}
              className={`rounded border px-3 py-1.5 font-mono text-xs transition-colors ${
                ord99Status === st
                  ? 'border-[#F5B700] bg-[#F5B700]/15 text-[#F5B700]'
                  : 'border-[#222226] bg-[#0B0B0B] text-[#A1A1AA] hover:border-[#3F3F46] hover:text-[#F4F4F6]'
              }`}
            >
              DB.PUT status=&quot;{st}&quot;
            </button>
          ))}
        </div>

        <button
          type="button"
          onClick={() => updateOrd99(ord99Status === 'pending' ? 'shipped' : 'pending')}
          className="rounded border border-[#38BDF8]/50 bg-[#38BDF8]/10 px-3 py-1.5 font-mono text-xs font-medium text-[#38BDF8] hover:bg-[#38BDF8]/20"
        >
          Step: pending &lt;-&gt; shipped
        </button>
      </div>

      {/* Operation Trace */}
      <div className="rounded border border-[#222226] bg-[#0B0B0B] px-3.5 py-2.5 font-mono text-xs">
        <span className="text-[#F5B700]">TRACE:</span>{' '}
        <span className="text-[#F4F4F6]">{lastTransition.stepLabel}</span>
      </div>

      {/* Internal Table Maps */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        {/* docs[id] & parsed[id] */}
        <div className="space-y-2.5 rounded border border-[#222226] bg-[#0B0B0B] p-4 lg:col-span-5">
          <div className="font-mono text-[11px] uppercase tracking-wider text-[#71717A]">
            Table.docs &amp; Table.parsed (Primary Map)
          </div>
          {Object.entries(allDocs).map(([id, doc]) => (
            <div
              key={id}
              className={`rounded border p-2.5 font-mono text-xs ${
                id === 'ord_99'
                  ? 'border-[#F5B700]/40 bg-[#F5B700]/5'
                  : 'border-[#222226] bg-[#121214]'
              }`}
            >
              <div className="flex items-center justify-between">
                <span className="font-semibold text-[#F4F4F6]">{id}</span>
                {id === 'ord_99' && (
                  <span className="text-[10px] text-[#F5B700]">MUTATED DOC</span>
                )}
              </div>
              <div className="mt-1 text-[11px] text-[#A1A1AA]">
                {`{"status":"`}
                <span className="text-[#10B981]">{doc.status}</span>
                {`","region":"${doc.region}"}`}
              </div>
            </div>
          ))}
        </div>

        {/* Inverted Index: indexes["status"][val] */}
        <div className="space-y-3 rounded border border-[#222226] bg-[#0B0B0B] p-4 lg:col-span-7">
          <div className="flex items-center justify-between">
            <span className="font-mono text-[11px] uppercase tracking-wider text-[#71717A]">
              Table.indexes[&quot;status&quot;] (Inverted O(1) Buckets)
            </span>
            <span className="font-mono text-[10px] text-[#10B981]">Zero Stale Index Ghosts</span>
          </div>

          <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
            {(['pending', 'paid', 'shipped', 'cancelled'] as OrderStatus[]).map((st) => {
              const ids = invertedStatus[st];
              const wasRemoved = lastTransition.removed === st;
              const wasInserted = lastTransition.inserted === st;

              return (
                <motion.div
                  key={st}
                  layout
                  className={`rounded border p-3 font-mono text-xs ${
                    wasInserted
                      ? 'border-[#10B981]/60 bg-[#10B981]/10'
                      : wasRemoved
                      ? 'border-[#F43F5E]/50 bg-[#F43F5E]/5'
                      : 'border-[#222226] bg-[#121214]'
                  }`}
                >
                  <div className="flex items-center justify-between">
                    <span className="font-semibold text-[#F4F4F6]">&quot;{st}&quot;</span>
                    {wasRemoved && (
                      <span className="text-[10px] text-[#F43F5E]">- ord_99 pruned</span>
                    )}
                    {wasInserted && (
                      <span className="text-[10px] text-[#10B981]">+ ord_99 indexed</span>
                    )}
                  </div>
                  <div className="mt-2 flex flex-wrap gap-1.5">
                    {ids.length === 0 ? (
                      <span className="text-[11px] text-[#52525B]">Set &#123; empty &#125;</span>
                    ) : (
                      ids.map((docId) => (
                        <span
                          key={docId}
                          className={`rounded border px-2 py-0.5 text-[11px] ${
                            docId === 'ord_99'
                              ? 'border-[#10B981]/50 bg-[#10B981]/15 text-[#10B981]'
                              : 'border-[#222226] bg-[#0B0B0B] text-[#E4E4E7]'
                          }`}
                        >
                          {docId}
                        </span>
                      ))
                    )}
                  </div>
                </motion.div>
              );
            })}
          </div>

          {/* Live DB.QUERY verification */}
          <div className="rounded border border-[#222226] bg-[#121214] p-3 font-mono text-xs">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <span className="text-[#38BDF8]">DB.QUERY orders status</span>
                <select
                  aria-label="Select status to query"
                  value={queryStatus}
                  onChange={(e) => setQueryStatus(e.target.value as OrderStatus)}
                  className="rounded border border-[#222226] bg-[#0B0B0B] px-2 py-0.5 text-xs text-[#F5B700] outline-none"
                >
                  <option value="pending">pending</option>
                  <option value="paid">paid</option>
                  <option value="shipped">shipped</option>
                  <option value="cancelled">cancelled</option>
                </select>
              </div>
              <span className="text-[#10B981]">
                -&gt; [{invertedStatus[queryStatus].join(', ') || 'empty'}] (O(1) lookup)
              </span>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};

// -----------------------------------------------------------------------------
// Tab C: Broker Visibility Leases & DLQ (maxAttempts = 3)
// -----------------------------------------------------------------------------

interface SimMessage {
  id: string;
  payload: string;
  attempts: number;
  leaseExpiresAtSec: number | null;
}

const BrokerLeaseSim: React.FC = () => {
  const [virtualSec, setVirtualSec] = useState(0);
  const [seq, setSeq] = useState(2);
  const [ready, setReady] = useState<SimMessage[]>([
    { id: 'msg-8a4c01', payload: '{"order":"ord_99"}', attempts: 0, leaseExpiresAtSec: null },
  ]);
  const [inflight, setInflight] = useState<SimMessage[]>([]);
  const [dlq, setDlq] = useState<SimMessage[]>([]);
  const [logLine, setLogLine] = useState(
    'Ready: msg-8a4c01 queued. Click Q.CONSUME to lease for 30s virtual time.'
  );

  const publish = () => {
    const id = `msg-8a4c${seq.toString(16).padStart(2, '0')}`;
    setSeq((s) => s + 1);
    setReady((r) => [
      ...r,
      { id, payload: `{"order":"ord_${100 + seq}"}`, attempts: 0, leaseExpiresAtSec: null },
    ]);
    setLogLine(`Q.PUB orders -> appended OpQueuePub WAL frame, enqueued ${id}`);
  };

  const consume = () => {
    if (ready.length === 0) {
      setLogLine('Q.CONSUME orders 30000 -> $-1 (ready queue empty)');
      return;
    }
    const [head, ...rest] = ready;
    const leased: SimMessage = {
      ...head,
      attempts: head.attempts + 1,
      leaseExpiresAtSec: virtualSec + 30,
    };
    setReady(rest);
    setInflight((inf) => [...inf, leased]);
    setLogLine(
      `Q.CONSUME orders 30000 -> leased ${leased.id} (Attempts=${leased.attempts}/3, LeaseUntil=t+${leased.leaseExpiresAtSec}s)`
    );
  };

  const ackFirst = () => {
    if (inflight.length === 0) return;
    const [head, ...rest] = inflight;
    setInflight(rest);
    setLogLine(`Q.ACK orders ${head.id} -> appended OpQueueAck to WAL, removed from inflight`);
  };

  const nackFirst = () => {
    if (inflight.length === 0) return;
    const [head, ...rest] = inflight;
    setInflight(rest);
    if (head.attempts < 3) {
      setReady((r) => [{ ...head, leaseExpiresAtSec: null }, ...r]);
      setLogLine(
        `Q.NACK orders ${head.id} -> Attempts=${head.attempts} < 3 -> re-queued at front of ready`
      );
    } else {
      setDlq((d) => [...d, { ...head, leaseExpiresAtSec: null }]);
      setLogLine(
        `Q.NACK orders ${head.id} -> Attempts=${head.attempts} >= 3 -> routed to orders.dlq`
      );
    }
  };

  const simulateCrashAdvance31s = () => {
    const nextClock = virtualSec + 31;
    setVirtualSec(nextClock);

    // Reap expired leases exactly like Broker.Reap()
    const stillInflight: SimMessage[] = [];
    const requeue: SimMessage[] = [];
    const deadLetter: SimMessage[] = [];

    for (const msg of inflight) {
      if (msg.leaseExpiresAtSec !== null && nextClock > msg.leaseExpiresAtSec) {
        if (msg.attempts < 3) {
          requeue.push({ ...msg, leaseExpiresAtSec: null });
        } else {
          deadLetter.push({ ...msg, leaseExpiresAtSec: null });
        }
      } else {
        stillInflight.push(msg);
      }
    }

    setInflight(stillInflight);
    if (requeue.length > 0) {
      setReady((r) => [...requeue, ...r]);
    }
    if (deadLetter.length > 0) {
      setDlq((d) => [...d, ...deadLetter]);
    }

    if (requeue.length === 0 && deadLetter.length === 0) {
      setLogLine(`Virtual clock -> t=${nextClock}s. No expired inflight leases.`);
    } else if (deadLetter.length > 0) {
      setLogLine(
        `Virtual clock -> t=${nextClock}s (+31s). Lease expired at Attempts=3 -> b.Reap() routed ${deadLetter
          .map((m) => m.id)
          .join(', ')} to orders.dlq`
      );
    } else {
      setLogLine(
        `Virtual clock -> t=${nextClock}s (+31s). Consumer crashed! Lease expired -> b.Reap() auto-requeued ${requeue
          .map((m) => m.id)
          .join(', ')} for redelivery.`
      );
    }
  };

  useEffect(() => {
    // keep clock monotonic
  }, [virtualSec]);

  return (
    <div className="space-y-4">
      {/* Controls & Virtual Clock */}
      <div className="flex flex-col justify-between gap-3 lg:flex-row lg:items-center">
        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={publish}
            className="rounded border border-[#222226] bg-[#0B0B0B] px-3 py-1.5 font-mono text-xs text-[#E4E4E7] hover:border-[#38BDF8]/60 hover:text-[#38BDF8]"
          >
            Q.PUB
          </button>
          <button
            type="button"
            onClick={consume}
            className="rounded border border-[#F5B700] bg-[#F5B700] px-3 py-1.5 font-mono text-xs font-semibold text-[#0B0B0B] hover:bg-[#ffc61a]"
          >
            Q.CONSUME (30s lease)
          </button>
          <button
            type="button"
            onClick={ackFirst}
            disabled={inflight.length === 0}
            className="rounded border border-[#10B981]/50 bg-[#10B981]/10 px-3 py-1.5 font-mono text-xs text-[#10B981] disabled:opacity-40"
          >
            Q.ACK
          </button>
          <button
            type="button"
            onClick={nackFirst}
            disabled={inflight.length === 0}
            className="rounded border border-[#222226] bg-[#0B0B0B] px-3 py-1.5 font-mono text-xs text-[#A1A1AA] hover:text-[#F4F4F6] disabled:opacity-40"
          >
            Q.NACK
          </button>
          <button
            type="button"
            onClick={simulateCrashAdvance31s}
            className="rounded border border-[#F43F5E]/50 bg-[#F43F5E]/15 px-3 py-1.5 font-mono text-xs font-medium text-[#F43F5E] hover:bg-[#F43F5E]/25"
          >
            Simulate Crash (+31s Virtual Clock)
          </button>
        </div>

        <div className="flex items-center gap-2 rounded border border-[#222226] bg-[#0B0B0B] px-3 py-1.5 font-mono text-xs tabular-nums">
          <span className="text-[#71717A]">synctest clock:</span>
          <span className="font-semibold text-[#38BDF8]">t = {virtualSec}.0s</span>
        </div>
      </div>

      {/* 3 Queue Lanes */}
      <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
        <QueueLane
          title="ready (FIFO)"
          count={ready.length}
          accent="cyan"
          messages={ready}
          emptyText="No ready messages"
        />
        <QueueLane
          title="inflight (30s lease)"
          count={inflight.length}
          accent="amber"
          messages={inflight}
          emptyText="No leased messages"
          virtualSec={virtualSec}
        />
        <QueueLane
          title="orders.dlq (Attempts >= 3)"
          count={dlq.length}
          accent="rose"
          messages={dlq}
          emptyText="DLQ empty"
        />
      </div>

      <div className="rounded border border-[#222226] bg-[#0B0B0B] px-3.5 py-2.5 font-mono text-xs text-[#E4E4E7]">
        <span className="text-[#38BDF8]">BROKER:</span> {logLine}
      </div>
    </div>
  );
};

const QueueLane: React.FC<{
  title: string;
  count: number;
  accent: 'cyan' | 'amber' | 'rose';
  messages: SimMessage[];
  emptyText: string;
  virtualSec?: number;
}> = ({ title, count, accent, messages, emptyText, virtualSec }) => {
  const accentColor = {
    cyan: 'text-[#38BDF8] border-[#38BDF8]/30',
    amber: 'text-[#F5B700] border-[#F5B700]/30',
    rose: 'text-[#F43F5E] border-[#F43F5E]/30',
  }[accent];

  return (
    <div className="rounded border border-[#222226] bg-[#0B0B0B] p-3.5 font-mono">
      <div className="flex items-center justify-between border-b border-[#222226] pb-2">
        <span className={`text-xs font-semibold ${accentColor.split(' ')[0]}`}>{title}</span>
        <span className="rounded bg-[#18181B] px-2 py-0.5 text-[10px] text-[#A1A1AA] tabular-nums">
          {count}
        </span>
      </div>
      <div className="mt-2.5 space-y-2 min-h-[116px]">
        {messages.length === 0 ? (
          <div className="py-6 text-center text-[11px] text-[#52525B]">{emptyText}</div>
        ) : (
          messages.map((m) => (
            <motion.div
              key={m.id + m.attempts}
              layout
              initial={{ opacity: 0, y: 6 }}
              animate={{ opacity: 1, y: 0 }}
              className={`rounded border bg-[#121214] p-2.5 text-[11px] ${accentColor.split(' ')[1]}`}
            >
              <div className="flex items-center justify-between">
                <span className="font-semibold text-[#F4F4F6]">{m.id}</span>
                <span className="rounded bg-[#1C1C21] px-1.5 py-0.5 text-[10px] text-[#F5B700]">
                  Attempts: {m.attempts}/3
                </span>
              </div>
              <div className="mt-1 truncate text-[#A1A1AA]">{m.payload}</div>
              {m.leaseExpiresAtSec !== null && virtualSec !== undefined && (
                <div className="mt-1 text-[10px] text-[#71717A]">
                  LeaseUntil: t+{m.leaseExpiresAtSec}s ({m.leaseExpiresAtSec - virtualSec}s left)
                </div>
              )}
            </motion.div>
          ))
        )}
      </div>
    </div>
  );
};
