# rudis

A Redis-compatible in-memory key-value store written in Rust. Speaks RESP2 on
TCP, so the official `redis-cli` (and any Redis client library) connects to it
out of the box.

Built as a cargo workspace with two crates:

| crate | what it is |
|---|---|
| [`rudis-core`](rudis-core/) | library: RESP2 protocol, sharded storage engine, pub/sub, persistence |
| [`rudis-server`](rudis-server/) | binary: async TCP server, connection handling, command dispatch |

## Quick start

```sh
# Start the server (in-memory only)
cargo run --release -p rudis-server

# With persistence
cargo run --release -p rudis-server -- --aof rudis.aof --snapshot rudis.rdb

# On a different port (e.g. when a real Redis owns 6379)
cargo run --release -p rudis-server -- --port 6390
```

Talk to it with the official client:

```
$ redis-cli -p 6390
127.0.0.1:6390> SET session token EX 60
OK
127.0.0.1:6390> TTL session
(integer) 60
127.0.0.1:6390> INCR hits
(integer) 1
127.0.0.1:6390> RPUSH jobs a b c
(integer) 3
127.0.0.1:6390> LRANGE jobs 0 -1
1) "a"  2) "b"  3) "c"
127.0.0.1:6390> SUBSCRIBE news        # in another terminal: PUBLISH news hi
```

## Architecture

```
redis-cli ──TCP──> [Connection task] ──> [RESP parser] ──> [Command dispatch] ──> [Sharded store]
                       (per client)       (bytes→frames)      (GET/SET/...)         (16 shards)
                                                                    │
                                                              [AOF writer] ──> disk
```

**TCP accept loop** (`rudis-server/src/server.rs`) — the server listens on
port 6379 and spawns one lightweight tokio task per client connection, so a
single process handles thousands of concurrent connections without OS
threads.

**RESP parser** (`rudis-core/src/resp.rs`) — Redis clients send framed
messages like `*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n` (an array of 3
bulk strings: `SET foo bar`). The parser is incremental: it reads raw bytes
off the socket into a buffer, returns "incomplete" for partial frames (TCP
can split a message anywhere), and produces typed `Frame` values once enough
bytes arrive. The encoder walks a `Frame` back into wire bytes.

**Command dispatch** (`rudis-core/src/command.rs`,
`rudis-server/src/handler.rs`) — a `Frame` is matched into a typed `Command`
enum (`Set { key, value, expire }`, …), executed against the store, and the
result is encoded back into RESP and written to the socket. Malformed input
becomes a RESP error reply; the connection stays open, like real Redis.

**Sharded store** (`rudis-core/src/store.rs`) — the naive design is one big
`RwLock<HashMap>`: every write blocks every other client. rudis hashes each
key to one of **16 independent shards**, each with its own lock, so writes to
different keys almost never contend. The benchmark below quantifies the
difference.

**TTL** — two mechanisms cooperating, the same strategy real Redis uses:
* *lazy*: every read checks the entry's deadline and treats expired entries
  as missing (removing them opportunistically);
* *active*: a background task sweeps expired keys every **100 ms**.

Deadlines are stored as absolute unix-epoch milliseconds so they survive
persistence (see below).

**Pub/sub** (`rudis-core/src/pubsub.rs`) — each channel is a tokio
`broadcast` channel. A subscribing connection switches into subscriber mode:
it `select!`s between frames from the client (SUBSCRIBE / UNSUBSCRIBE / PING)
and messages fanned in from its subscriptions. `PUBLISH` returns the
receiver count — exactly the number of live subscribers.

**AOF persistence** (`rudis-core/src/persistence.rs`) — everything lives in
RAM, so a crash would lose it all. The fix: every successful write command is
appended to a file *as RESP*, and replayed through the same parser on
startup — **the store is the log's fold**. Two details worth stealing:
* appends go through an unbounded channel to a dedicated writer task, so
  client latency is decoupled from `fsync` latency;
* relative TTLs are rewritten to absolute deadlines (`SET k v EX 10` is
  logged as `SET k v PXAT <unix-ms>`), so replaying the log hours later can
  never resurrect a key that should have expired.

**BGSAVE snapshots** — `BGSAVE` serialises the store without blocking
writers: entries are cloned shard-by-shard (only one shard read-locked at a
time, and `Bytes` clones are refcount bumps), encoded as a *compacted*
command log, written to a temp file, fsynced, and atomically renamed into
place. Loading a snapshot reuses the AOF replay code — a snapshot is just a
log with the history squashed out.

On startup: if an AOF exists it wins (it is the full history); otherwise the
snapshot is loaded.

## Supported commands

```
PING  ECHO  GET  SET [EX s|PX ms|EXAT s|PXAT ms]  DEL  EXISTS
INCR  DECR  TTL  EXPIRE  PEXPIREAT
LPUSH  RPUSH  LRANGE
SUBSCRIBE  UNSUBSCRIBE  PUBLISH
BGSAVE
```

## Benchmark: single lock vs 16 shards

`cargo bench -p rudis-core` — criterion, 8 OS threads hammering a shared
keyspace of 1024 keys, each thread doing 4096 SET+GET pairs per measured
iteration. Machine: Windows 11, x86-64.

| backend | time / iteration | throughput | speedup |
|---|---|---|---|
| `single_lock` (one `RwLock<HashMap>`) | 17.11 ms | 3.83 M ops/s | 1x |
| `sharded_16` (16 shards) | **2.21 ms** | **29.6 M ops/s** | **~7.7x** |

Why: with a single lock, eight writers serialize — the lock is the whole
database. With 16 shards, two threads only collide when their keys hash to
the same shard (~6% of the time for two random keys), so almost all
operations proceed in parallel. Criterion's full HTML report lands in
`target/criterion/report/index.html`.

## Testing

```sh
cargo test            # everything: 91 tests
cargo bench -p rudis-core
```

* **RESP parser unit tests** — including the property that *every strict
  prefix* of a valid frame parses as "incomplete" (never an error, never a
  wrong frame), plus reassembly of frames dribbled in byte-by-byte.
* **Store unit tests** — expiration, WRONGTYPE errors, INCR overflow,
  LRANGE index edge cases, cross-thread consistency.
* **Persistence unit tests** — replay folds, truncated-tail tolerance,
  absolute-TTL replay, snapshot round-trips.
* **Integration tests** — spawn a real server on an ephemeral port and speak
  raw RESP over TCP: pipelining, split frames, concurrent clients, pub/sub
  fan-out, and full kill-the-server-and-restart persistence scenarios.

Error handling: no `unwrap()` on server paths — connection and storage
errors are typed with `thiserror` (`RudisError`, `CommandError`,
`StoreError`) and client-facing variants `Display` as Redis-style wire
messages (`ERR ...`, `WRONGTYPE ...`).

## Design decisions & trade-offs

* **`std::sync::RwLock`, not async locks** — critical sections are a few map
  operations and never held across `.await`, so blocking locks are both
  faster and simpler. Poisoned locks are recovered with `into_inner()`.
* **One task per connection, shared-nothing dispatch** — no actor/channel hop
  on the hot path; a GET is: parse → hash → lock one shard → reply.
* **The AOF is RESP** — one parser for the wire, the log, and snapshots.
* **Sweeper scans everything** — real Redis samples keys probabilistically;
  at this scale a full scan every 100 ms is simpler and cheap.
* **`BGSAVE` clones, real Redis forks** — Redis gets copy-on-write snapshots
  from `fork()`; that isn't portable (or available on Windows), so rudis
  clones entries shard-by-shard, which is O(n) but only briefly locks each
  shard, keeping writers unblocked.

---

### Built by Nima Zare

**Nima Zare** — Full-Stack Developer & Product Builder · Shiraz, Iran · remote worldwide

- Portfolio: [nimabuild.podu.dev](https://nimabuild.podu.dev/)
- GitHub: [@nima1991zare](https://github.com/nima1991zare)
- LinkedIn: [nima-zare-dev](https://www.linkedin.com/in/nima-zare-dev/)
- Email: nima1991zare@gmail.com
