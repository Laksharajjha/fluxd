# fluxd

A unified embedded database, message broker, and TTL cache written in Go
(standard library only, zero external dependencies).

```
                 +---------------------+
                 |      fluxd          |
                 |                     |
   +-------+     |  +---------------+  |
   | cache |     |  |  WAL (shared) |  |
   +-------+     |  +---------------+  |
   +-------+     |  +---------------+  |
   | docDB |     |  |  ShardedCache |  |
   +-------+     |  |  (16 shards)  |  |
   +-------+     |  +---------------+  |
   | broker|     |  |  DocStore     |  |
   +-------+     |  |  + Inverted   |  |
                 |  |    Indexes    |  |
   RESP2 TCP :6380 |  |  Broker       |  |
   HTTP   :8080    |  |  + Visibility |  |
                 |  |    Leases + DLQ |  |
                 |  +---------------+  |
                 +---------+-----------+
                           |
                   +-------v-------+
                   |   Coordinator |
                   |  (Atomic Out) |
                   +---------------+
```

## Features

- **Tiered storage engine**: TTL cache, JSON document store with inverted
  secondary indexes, and durable message broker with visibility leases + DLQ
- **Write-ahead log**: Single WAL shared by all engines, group-commit flusher,
  self-healing crash recovery (torn-tail truncation)
- **Atomic outbox**: `TX.EXEC` packs doc write + cache invalidation + event
  publish into one WAL record (`OpTxCommit`)
- **RESP2 protocol**: Native Redis wire protocol over TCP with pipelining
- **Web console**: Embedded dark-mode SPA at `:8080` with live stats polling
- **Deterministic testing**: `testing/synctest` virtual-clock tests for TTL
  expiry and lease redelivery

## Quickstart

### 1. Build

```bash
go build ./cmd/fluxd/
go build ./cmd/bench/
```

### 2. Start fluxd

```bash
./fluxd --resp-addr :6380 --http-addr :8080 --wal ./data/fluxd.wal --flush-ms 2
```

### 3. Use it

**With redis-cli** (RESP2 over TCP):

```bash
# Cache
redis-cli -p 6380 SET mykey "hello" EX 60
redis-cli -p 6380 GET mykey
redis-cli -p 6380 INCR counter

# Document store with inverted indexes
redis-cli -p 6380 DB.PUT orders ord_1 '{"status":"pending","region":"us-east"}'
redis-cli -p 6380 DB.GET orders ord_1
redis-cli -p 6380 DB.QUERY orders status pending

# Message broker with visibility leases
redis-cli -p 6380 Q.PUB orders "order-payload"
redis-cli -p 6380 Q.CONSUME orders 5000
redis-cli -p 6380 Q.ACK orders <msg-id>

# Atomic outbox transaction
redis-cli -p 6380 TX.EXEC orders doc_1 '{"id":"doc_1","status":"paid"}' cache:doc_1 events '{"event":"paid"}'

# Telemetry
redis-cli -p 6380 INFO
```

**With Python redis-py**:

```python
import redis
r = redis.Redis(host='127.0.0.1', port=6380)
r.set('mykey', 'hello', ex=60)
print(r.get('mykey'))
r.execute_command('DB.PUT', 'orders', 'ord_1', '{"status":"pending"}')
r.execute_command('DB.QUERY', 'orders', 'status', 'pending')
r.execute_command('Q.PUB', 'orders', 'payload')
```

**With memtier_benchmark**:

```bash
memtier_benchmark -s 127.0.0.1 -p 6380 --protocol=redis \
  --clients=64 --threads=4 --test-time=60 \
  --data-size=64 --ratio=1:1 --key-pattern=S:S
```

## Web Console

Open http://localhost:8080 for the embedded dark-mode console:

- **Live stats**: polled every 500ms (ops/sec breakdown, WAL size)
- **Command executor**: run any fluxd command from the browser

## API

### GET /api/stats

Returns JSON with operation counters and WAL size.

### POST /api/exec

Executes a fluxd command. Accepts JSON (`{"command": "PING", "args": []}`) or raw RESP2.

## Testing

```bash
go test -race ./...
```

## Benchmark

```bash
./bench --addr 127.0.0.1:6380 --workers 64 --pipeline 32 --ops 2000000 --workload cache
```

## Docker

```bash
docker build -t fluxd .
docker run -p 6380:6380 -p 8080:8080 fluxd \
  --resp-addr :6380 --http-addr :8080 --wal /data/fluxd.wal --flush-ms 2
```

## Architecture Notes

- **ShardedCache**: 16 lock-striped shards (`fnv32a(key) & 15`), active TTL
  reaper (Redis-style probabilistic expiry, 20 keys/shard, 100ms interval)
- **DocStore**: Per-table `sync.RWMutex`, inverted secondary index
  (`field -> canonicalValue -> set of docIDs`), stale index cleanup on update
  prevents index ghosts
- **Broker**: Per-queue mutex, ready FIFO + inflight map + DLQ, visibility
  leases with background reaper, max 3 delivery attempts before DLQ
- **WAL**: Group-commit (background flusher every 2ms), torn-tail self-healing
  (truncate at last valid offset), `io.ReadFull` for clean EOF semantics
- **Coordinator**: Single WAL shared by all engines, atomic outbox via
  `OpTxCommit`, lock-free `atomic.Uint64` counters