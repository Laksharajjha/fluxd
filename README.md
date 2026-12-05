# fluxd

Single-binary unified Document Store, Message Broker, and TTL Cache in Go with zero external dependencies.

- **Interactive Architecture Explorer:** [https://fluxd-chi.vercel.app](https://fluxd-chi.vercel.app)
- **Install:** `go install github.com/Laksharajjha/fluxd/cmd/fluxd@latest`

---

## Quickstart

```bash
# Install directly (Go 1.25+)
go install github.com/Laksharajjha/fluxd/cmd/fluxd@latest

# Start RESP2 (:6380) + HTTP console (:8080) with group-commit WAL
fluxd --resp-addr :6380 --http-addr :8080 --wal ./data/fluxd.wal --flush-ms 2
```

Or build from source and run tests:

```bash
go build -o bin/fluxd ./cmd/fluxd
go build -o bin/bench ./cmd/bench
go test -race ./...
```

---

## Architecture

`fluxd` collapses cache, JSON document storage, and message queuing into one Go process sharing a single write-ahead log so cross-engine outbox transactions commit without network hops or polling workers.

```
  RESP2 Clients (redis-cli, redis-py, Go)       Browser / Operators
                     |                                   |
               TCP :6380                           HTTP :8080
                     v                                   v
          +---------------------+            +-----------------------+
          |  RESP2 TCP Server   |            | Embedded Web Console  |
          |  64KB bufio +       |            | /api/stats, /api/exec |
          |  cmdParser arena    |            +-----------------------+
          +----------+----------+                        |
                     |                                   |
                     +-----------------+-----------------+
                                       |
                                       v
                        +-----------------------------+
                        |     Unified Coordinator     |
                        |      (Atomic TX.EXEC)       |
                        +------+-------+-------+------+
                               |       |       |
            +------------------+       |       +------------------+
            v                          v                          v
  +-------------------+    +-----------------------+    +---------------------+
  |  16-Shard Cache   |    |  Inverted-Index       |    |  Visibility-Lease   |
  |  fnv32a(k) & 15   |    |  DocStore             |    |  Broker + DLQ       |
  |  Probabilistic    |    |  O(1) stale-pointer   |    |  30s lease reaper   |
  |  TTL reaper       |    |  cleanup on update    |    |  3 attempts -> .dlq |
  +---------+---------+    +-----------+-----------+    +----------+----------+
            |                          |                           |
            +--------------------------+---------------------------+
                                       |
                                       v
                    +-------------------------------------+
                    |  Shared Group-Commit CRC32 WAL      |
                    |  sync.Pool frame encode + 256KB     |
                    |  bufio + torn-tail self-healing     |
                    +-------------------------------------+
```

---

## Wire Protocol & Binary Frame Spec

### WAL Binary Frame Layout (`internal/codec`)

Every mutating operation is serialized as a deterministic Little-Endian frame before touching in-memory structures:

```
  +------------------+-------------+--------------------+--------------------+
  | PayloadLen (4B)  | OpType (1B) | Payload (N bytes)  | IEEE CRC32 (4B)    |
  | uint32 LE        | 0x01..0x06  | op-specific bytes  | uint32 LE          |
  +------------------+-------------+--------------------+--------------------+
  0                  4             5                   5+N                  9+N
```

- **CRC32 scope:** Covers `[OpType + Payload]` (`bytes [4 .. 5+N)`), deliberately excluding `PayloadLen`. A corrupted length header cannot pass checksum validation.
- **OOM guard:** `codec.Decode` checks `PayloadLen <= 16 MB` before allocating payload memory (`ErrFrameTooLarge`).
- **Self-healing replay:** `wal.Open` scans from offset `0`, tracking `validOffset` after each valid frame. On `ErrCorruptFrame`, `ErrFrameTooLarge`, or `io.ErrUnexpectedEOF` (torn crash tail), it truncates the file back to `validOffset` and seeks there for new appends.
- **OpTypes:** `0x01` `OpCacheSet`, `0x02` `OpCacheDel`, `0x03` `OpDBPut`, `0x04` `OpQueuePub`, `0x05` `OpQueueAck`, `0x06` `OpTxCommit`.

### Supported RESP2 Commands (`internal/resp`)

| Domain | Command | Arguments | Behavior |
|--------|---------|-----------|----------|
| Cache | `SET` | `key value [EX sec]` | Writes `OpCacheSet` to WAL, sets entry in `fnv32a(key) & 15` shard |
| Cache | `GET` | `key` | Reads from target shard; lazily evicts expired entries |
| Cache | `DEL` | `key` | Writes `OpCacheDel` to WAL, deletes from shard |
| Cache | `INCR` | `key` | Atomic per-shard integer increment persisted as `OpCacheSet` |
| DocStore | `DB.PUT` | `table id jsonDoc` | Validates JSON, writes `OpDBPut`, prunes stale index pointers, re-indexes scalars |
| DocStore | `DB.GET` | `table id` | Returns raw JSON document by primary ID |
| DocStore | `DB.QUERY` | `table field value` | `O(1)` lookup on inverted secondary index `indexes[field][canonicalValue]` |
| Broker | `Q.PUB` | `queue payload` | Writes `OpQueuePub` to WAL, appends message to `ready` FIFO |
| Broker | `Q.CONSUME` | `queue timeoutMs` | Leases head message (`Attempts++`, `LeaseUntil = now + timeout`) |
| Broker | `Q.ACK` | `queue msgID` | Writes `OpQueueAck` to WAL, removes message from `inflight` |
| Broker | `Q.NACK` | `queue msgID` | Re-queues at front of `ready` if `Attempts < 3`, else routes to DLQ |
| Outbox | `TX.EXEC` | `table id json cacheKey queue event` | Packs `PutNoWAL` + `DelNoWAL` + `PublishNoWAL` into one atomic `OpTxCommit` frame |
| Ops | `PING` / `INFO` / `CONFIG GET` | `[param]` | Health check, engine counters, and `redis-benchmark` / `redis-cli` compatibility |

---

## Verified Benchmarks (Apple M1 Pro, 0 Errors)

Three hot-path changes unlocked a **4.6x to 13.4x** jump across pipelined workloads:
1. **Coalesced socket flushes (`internal/resp`):** Call `writer.Flush()` only when `reader.Buffered() == 0`, turning a pipelined batch into one `write(2)` syscall while keeping single `redis-cli` commands non-blocking.
2. **Zero-allocation command parsing:** Per-connection `cmdParser` arena reuses `[][]byte` slices, upper-cases commands in place, and writes RESP2 headers with stack buffers via `strconv.AppendInt`.
3. **Pooled parallel CRC32 framing (`internal/wal`):** `AppendEncoded` and `sync.Pool` scratch buffers compute frame checksums outside `wal.mu`, reducing the critical section to a `memcpy` into the 256 KB WAL `bufio.Writer`.

| Workload | Config | Before | After | Speedup | Latency (After) |
|----------|--------|--------|-------|---------|-----------------|
| `bench --workload cache` | 64 workers, pipeline 32, 2M ops | 445,405 ops/s | **2,049,248 ops/s** | **4.6x** | p50: `26 µs`, p99: `99 µs` |
| `bench --workload mixed` | 64 workers, pipeline 32, 1M ops | 77,439 ops/s | **1,035,400 ops/s** | **13.4x** | p50: `39 µs`, p99: `230 µs` |
| `redis-benchmark` (`SET`) | `-c 32 -P 16` | 401,445 req/s | **1.16M SET/sec** | **2.9x** | p50: `0.263 ms` |
| `redis-benchmark` (`GET`) | `-c 32 -P 16` | 492,854 req/s | **1.69M GET/sec** | **3.4x** | p50: `0.167 ms` |

All runs recorded **0 errors** and zero `CONFIG` warnings.

---

## Honest Engineering Scope & V2 Roadmap

### Current v1 Boundaries
- **In-memory working set with WAL durability:** All cache items, JSON documents, inverted indexes, and broker queues reside in RAM and are reconstructed from the WAL on startup.
- **No WAL compaction or snapshotting yet:** The append-only WAL grows monotonically across restarts until manually rotated.
- **Single-node architecture:** No Raft consensus, clustering, or multi-node replication.
- **OS page-cache group commit by default:** `wal.Open` flushes buffered writes to the OS page cache every `--flush-ms 2` (`syncOnFlush = false`) to sustain 1M+ ops/sec; `SetSyncOnFlush(true)` trades throughput for strict per-flush `fsync`.

### Planned V2 Additions
- **WAL compaction & point-in-time snapshotting:** Periodic background checkpoints to bound startup replay time and disk footprint.
- **Sharded WAL segments:** Partitioning the write-ahead log alongside the 16 cache shards to remove the remaining global `wal.mu` serialization on writes.

---

## License & Trademarks

Licensed under the [MIT License](LICENSE).

Redis, RabbitMQ, and PostgreSQL are trademarks of their respective owners. `fluxd` is an independent educational/systems project with no affiliation or endorsement.
