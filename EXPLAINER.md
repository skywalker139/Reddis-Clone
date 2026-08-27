# MiniRedis — Design Explainer

> **Note on scope.** The project specification in `CLAUDE.md` does not contain an
> EXPLAINER.md section, so this document was written to the obvious intent: a
> walkthrough of *why* the code looks the way it does — the architecture, the
> lifecycle of a request, the algorithms behind the headline features, and the
> trade-offs taken. If a specific EXPLAINER format was intended, point at it and
> this can be reshaped.

---

## 1. Architecture at a glance

```
                       ┌──────────────┐
   redis-cli / nc ────▶ │    Server    │  accept loop + one thread per client
                       └──────┬───────┘
                              │  raw bytes
                       ┌──────▼───────┐
                       │  RespParser  │  bytes → std::vector<std::string>
                       └──────┬───────┘
                              │  parsed command
                       ┌──────▼───────┐
                       │   Handler    │  routing + RESP encoding
                       └──┬────────┬──┘
                          │        │
            ┌─────────────▼──┐  ┌──▼───────────────┐
            │ KvStoreHandler │  │ ListStoreHandler │
            │ strings + TTL  │  │ deque per key    │
            │ + LRU + expiry │  └──────────────────┘
            └───┬────────────┘
                │ exportAll / importRecord
        ┌───────▼────────┐   ┌─────────────┐
        │   RdbWriter    │   │  RdbReader  │
        └────────────────┘   └─────────────┘

        Config — singleton, loaded once in main() before any thread starts
```

Every component has exactly one job, and dependencies point one way: `Server`
knows about `Handler` and the two stores, `Handler` knows about the stores, the
stores know about nobody. Nothing reaches back up. That is what makes each
handler unit-testable in isolation — you can construct a `KvStoreHandler` in a
test with two arguments and no server, socket, or config file in sight.

**Dependency injection over globals.** `Server` takes `Config&`, `KvStoreHandler&`
and `ListStoreHandler&` by reference; `RdbWriter`/`RdbReader` take the store they
operate on. `KvStoreHandler` deliberately does *not* take a `Config&` — it takes
`(size_t max_memory_bytes, std::string eviction_policy)`. Two plain values are
all it needs, and a test does not have to build a config file to exercise
eviction.

There are exactly two pieces of process-wide state, both justified:

- `Config::instance()` — the spec asks for a singleton, it is written once before
  any thread exists and read-only afterwards.
- `g_shutdown_write_fd` in `Server.cpp` — a POSIX signal handler can only touch
  a handful of things safely, and a file-static atomic fd is one of them.

---

## 2. The life of a `SET foo bar EX 100`

1. **Kernel → buffer.** The client thread's `recv()` lands up to 64KB in a
   `std::vector<char>`. TCP gives no framing guarantees, so this may hold half a
   command, three commands, or two and a half.

2. **Parse.** `RespParser::feed()` appends to a per-connection buffer;
   `next()` tries to lift one whole command out of it. The parser is a *pull*
   parser with a cursor: if the command is incomplete it returns `false` and
   **leaves the cursor untouched**, so the next `recv()` simply retries from the
   same point. That single rule is the whole answer to partial reads.

   ```
   *3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
   │      │                                     └─ cursor advances only on success
   │      └─ each element: '$' length line, then exactly N bytes, then CRLF
   └─ element count
   ```

   Bulk lengths are read as counts, never scanned for delimiters, so values
   containing `\r\n`, NUL bytes, or arbitrary binary survive intact. Anything
   that is not `*` is treated as an **inline command** (`SET foo bar\r\n` from
   `nc` or `telnet`), split on whitespace with double-quote support.

3. **Route.** `Handler::handle()` lowercases the verb, checks arity, and
   dispatches. It bumps `total_commands` for every command, whatever the outcome.

4. **Store.** `KvStoreHandler::set()` takes the write lock, builds a
   `RedisEntry`, applies TTL jitter, updates the memory accounting, bumps the
   dirty counter, and runs eviction if the store is now over budget.

5. **Encode and reply.** `Handler` returns `+OK\r\n`. The client loop *keeps
   draining* the parser before sending: if the recv brought 500 pipelined
   commands, all 500 replies are concatenated and written with **one** `send()`.
   That is most of why the pipelined benchmark numbers are what they are.

6. **Disconnect.** `recv()` returning 0 (orderly) or a negative value (reset)
   breaks the loop; the thread closes the fd, decrements the client count, and
   queues its own fd for the accept loop to join.

---

## 3. TTL jitter — the headline feature

```cpp
std::uniform_real_distribution<double> distribution(-0.10, +0.10);
const double factor = 1.0 + distribution(rng_);
```

`SET foo bar EX 100` stores a deadline somewhere in **90–110 seconds**, not 100.

**Why.** Cache stampede, a.k.a. the thundering herd. Populate a cache in a loop —
a deploy warming 50,000 keys, a cron job refreshing a dataset — and every key
gets the same TTL within the same second. Exactly one TTL later, all 50,000
expire *simultaneously*, every subsequent request misses, and the full read load
of the cache lands on the database in one spike. The database is provisioned for
the miss rate, not for 100% of traffic, so it browns out; the retry storm that
follows makes it worse.

Jitter spreads that cliff into a 20-second window. The cache still expires, but
misses arrive as a ramp instead of a wall, and the database only ever sees a
fraction of the herd at a time.

**Consequences accepted deliberately:**

- `TTL key` right after `SET key v EX 100` returns 90–110. The tests assert the
  range, not the value.
- Jitter is applied to `PX` too. The spec says "all TTL values at write time",
  and a millisecond TTL is exactly the case where a stampede is most likely.
- Jitter is applied *once*, at write time — not re-rolled on read — so a key's
  deadline never moves once set.

---

## 4. Expiry: lazy and active, same as Redis

**Lazy.** `GET` checks the deadline before returning. Expired means erase, count
a miss, return null. Cheap, and it guarantees no client ever observes an expired
value. Its weakness: a key nobody reads again is never collected, and holds
memory forever.

**Active.** A background thread closes that hole:

```
every 100ms:
    pick a random starting bucket in the hash table
    walk forward collecting up to 20 keys
    delete the expired ones
    if more than 25% of the sample was expired, sweep again immediately
```

The repeat-if-hot rule is what makes sampling work. Twenty keys out of a million
is a rounding error, but if a quarter of a random sample is dead then the
keyspace is *full* of dead keys, and the loop keeps going until a sample comes
back mostly clean. Redis uses the same trick for the same reason: it bounds
worst-case memory growth without ever paying for a full scan, and the cost per
tick is O(1) in the size of the keyspace.

The burst is capped at 16 rounds per tick so a mass expiry can't starve client
threads of the write lock.

**Sampling an `unordered_map` cheaply.** There is no "random element" operation,
and `std::advance(begin(), rand() % size)` is O(n) — unusable at a million keys.
Instead the sweep picks a random *bucket* index and walks buckets forward:

```cpp
const size_t start_bucket = rng_() % store_.bucket_count();
for (offset = 0; offset < bucket_count && sampled < 20; ++offset) {
    const size_t bucket = (start_bucket + offset) % bucket_count;
    for (auto it = store_.begin(bucket); it != store_.end(bucket) && sampled < 20; ++it) { ... }
}
```

O(1) in the keyspace size, and biased only by bucket occupancy — which is fine,
because the goal is a decent estimate of the expired fraction, not a uniform
sample.

The shutdown path uses a condition variable with a timed wait rather than
`sleep_for`, so `stopActiveExpiry()` returns immediately instead of waiting out
the current 100ms tick.

---

## 5. LRU eviction

Memory is tracked incrementally rather than measured: every insert, overwrite and
erase adjusts `used_memory_` by

```
key.size() + value.size() + sizeof(RedisEntry) + 2*sizeof(std::string) + 32
```

The constant is an allowance for the hash node and the two `std::string` control
blocks. It is an approximation — exact accounting needs an allocator hook — but
it is *monotonic and proportional*, which is all a memory ceiling requires. In
testing, a 20KB ceiling settles at ~20.3KB actual usage.

When `used_memory_ > maxmemory` and the policy is `allkeys-lru`, the store evicts
the key with the oldest `last_accessed` until it fits, counting each in
`evictions`. `GET` refreshes `last_accessed`, so "oldest" means genuinely coldest.

The scan is O(n) per eviction. Real Redis samples a handful of keys and evicts
the oldest of those, accepting an approximation for speed. This implementation
keeps the exact answer because the spec asks for "the key with the oldest
`last_accessed` timestamp", and evictions are rare relative to reads: you only
pay the scan when you are at the ceiling. If that ever became hot, the fix is an
intrusive LRU list threaded through the map nodes — O(1) eviction, one extra
pointer pair per entry.

Under `noeviction`, a write that would exceed the ceiling is refused with
`-ERR OOM command not allowed when used memory > 'maxmemory'` and existing keys
stay readable — same contract as the real server.

---

## 6. Concurrency model

**Thread per client.** Each accepted connection gets a `std::thread`. Honest
about the trade-off: this costs ~8KB of stack plus a kernel task per idle
connection, and stops scaling somewhere in the low thousands of connections. An
`epoll` event loop (what real Redis does, single-threaded) or a thread pool would
be the production answer. Thread-per-client was chosen because it makes the read
loop linear and obvious, and at the connection counts this server targets it is
strictly simpler with no loss.

**Locking.**

| Component | Lock | Rationale |
| --- | --- | --- |
| `KvStoreHandler` | `std::shared_mutex` | `EXISTS`, `TTL`, `KEYS`, `DBSIZE`, `exportAll` share; writes are exclusive |
| `ListStoreHandler` | `std::mutex` | Every list op mutates one end; a reader/writer split would buy nothing |
| `Server` client registry | `std::mutex` | Held briefly, never across a `join()` |
| `RdbWriter` | `std::mutex` + atomic flag | Serialises writers; `BGSAVE` refuses rather than queues |

**The one deliberate compromise:** `GET` takes the **exclusive** lock, not the
shared one. It has to write `last_accessed` to keep LRU meaningful, and mutating
under a shared lock is a data race — the kind that works in testing and corrupts
under load. The alternative (an atomic timestamp inside the entry) would
contradict the specified `RedisEntry` layout. So reads of *metadata* run
concurrently, reads of *values* serialise. Given real Redis executes every
command on a single thread, this is not the bottleneck it looks like.

**Graceful shutdown** is the part most likely to be done wrong, so:

- The signal handler does exactly one thing: `write()` one byte to a
  self-pipe. `write()` is async-signal-safe; mutexes, `malloc` and `std::cout`
  are not, and calling them from a handler is a real deadlock, not a theoretical
  one.
- The accept loop blocks in `select()` on the listener *and* the pipe read end,
  so a signal wakes it immediately rather than after the next connection.
- Shutdown then `::shutdown(fd, SHUT_RDWR)`s every client socket, which makes
  threads parked in `recv()` return 0, and joins them all. Threads are moved out
  of the registry before joining, because a finishing thread needs that same
  mutex to deregister itself — joining while holding it would deadlock.
- Only once every thread is joined does `main()` stop the background threads and
  write the final snapshot. Nothing races the last save.

`SIGPIPE` is ignored process-wide and every `send()` uses `MSG_NOSIGNAL`, so a
client that vanishes mid-reply yields `EPIPE` on one thread instead of killing
the process.

---

## 7. Persistence

### Format

```
"MINIREDIS\n"          10 bytes, magic
0x01                   1 byte, version
repeated per key:
    key_len            uint32 little-endian
    key                key_len bytes
    value_len          uint32 little-endian
    value              value_len bytes
    has_expiry         uint8, 0 or 1
    expiry_ms          int64 little-endian, unix ms (0 when no expiry)
"EOF\n"                4 bytes
```

Length-prefixed, so keys and values are binary-safe — newlines, NULs and
non-UTF-8 bytes round-trip unchanged (there is a test for exactly this). Integers
are written byte-by-byte in explicit little-endian order rather than
`memcpy`-ing native structs, so a snapshot is portable across endianness and
does not depend on struct padding.

**Reading the EOF marker.** The marker sits where a `key_len` would, so the
reader compares those four bytes against `"EOF\n"` *before* interpreting them as
a length. `"EOF\n"` as a little-endian uint32 would be a ~172MB key, which the
64MB field ceiling rejects anyway — belt and braces. Truncated or implausible
records stop the load with a warning and keep whatever loaded successfully,
rather than throwing away the whole file.

**Steady clock in, wall clock out.** Expiry lives in memory as a
`steady_clock::time_point` (immune to NTP steps and clock changes) but is
persisted as an absolute `system_clock` unix timestamp — a monotonic clock reading
is meaningless across a restart. `RdbWriter` converts on the way out,
`RdbReader` converts back, and any key whose deadline passed while the server was
down is counted and dropped instead of resurrected.

**Atomic writes.** Snapshots are written to `dump.rdb.tmp` and then `rename()`d.
`rename(2)` is atomic within a filesystem, so a crash mid-write leaves the
*previous* good snapshot in place rather than a truncated file. Writing in place
is the classic way to lose both copies at once.

**Triggers.** `BGSAVE` (detached thread, refuses if one is already running),
`SAVE` (synchronous), the `save <seconds> <changes>` rules (a dedicated thread
checks once a second; rules are OR-ed, so `save 900 1` + `save 300 10` means a
quiet database snapshots every 15 minutes and a busy one every 5), and shutdown.

**Known limitation, stated plainly:** only the string keyspace is persisted.
Lists live in a separate store with no RDB representation, so they do not survive
a restart. Extending the format means a type byte per record and a list branch in
both reader and writer; the version byte exists so that change can be made
compatibly. There is a test asserting the current behaviour so it can't regress
silently.

---

## 8. Protocol details worth knowing

- **`COMMAND DOCS` is answered.** Modern `redis-cli` sends it on connect; an
  error reply makes the CLI print a warning banner. It gets an empty array.
- **`CLIENT SETINFO`** (library handshake chatter) is acknowledged with `+OK`.
- **`SELECT 0`** succeeds, any other index is an error — there is one database.
- **Cross-type access.** Strings and lists are separate maps, so `Handler` checks
  the other store before acting: `GET` on a list is `WRONGTYPE`, `LPUSH` on a
  string is `WRONGTYPE`, and `SET` over a list replaces it. Without those checks
  one name could hold two values at once, which no client expects.
- **Errors carry codes.** `Handler::error()` prefixes `ERR` unless the message
  already opens with an uppercase code (`WRONGTYPE`, `OOM`), so both shapes are
  encoded correctly by one function.
- **Protocol errors close the connection**, after sending
  `-ERR Protocol error: ...`. A desynchronised stream cannot be recovered — every
  subsequent byte would be misparsed.

---

## 9. Benchmark methodology

The obvious implementation of "send 100,000 pipelined commands, then drain the
replies" **deadlocks**, and it is worth understanding why: the client fills the
kernel send buffer while the server fills its own send buffer with replies
nobody is reading. Both then block in `send()`. Neither side is at fault; the
buffers are just finite.

So `bench.cpp` pipelines in batches (default 1000): write a batch without waiting
for any individual reply, drain that batch's replies, repeat. The pipeline stays
saturated, no deadlock is possible, and the depth is a `--pipeline` flag so you
can see the whole latency/throughput curve.

Replies are counted by a small streaming RESP parser rather than by counting
newlines — a `GET` reply is two lines, a bulk value may itself contain `\n`, and
replies split across `recv()` boundaries have to be tracked across chunks.

Measured (Release, GCC 11, loopback, 100k ops):

| Depth | SET | GET |
| --- | --- | --- |
| 1 | ~54k ops/sec | ~54k ops/sec |
| 16 | ~490k ops/sec | ~516k ops/sec |
| 1000 | ~1.14M ops/sec | ~1.36M ops/sec |

Depth 1 measures loopback round-trip latency, not the server. Deeper pipelines
measure the parser and the store, which is what the code actually controls. GET
beating SET is expected: no allocation, no memory accounting, no eviction check.

---

## 10. Verification performed

Everything below was run against this code, not assumed.

- **Build:** clean Release and Debug builds, `-Wall -Wextra -Wpedantic`, **zero
  warnings**.
- **Protocol conformance:** 68 assertions — the full session from the spec, TTL
  jitter bounds, lazy expiry, negative `LRANGE` indices, empty-list key removal,
  `WRONGTYPE`, arity and syntax errors, `KEYS` globbing, inline commands,
  quoted inline arguments, three pipelined commands in one packet, and a single
  command deliberately split across two TCP writes.
- **Durability:** snapshot → SIGINT → restart → verify. Values, TTL remainders
  and binary-ish payloads all survive; a key that expired during downtime is not
  resurrected; magic, version byte and EOF marker verified against the spec.
- **LRU:** with a 20KB ceiling and 200 writes, the store bounds itself at 92 keys
  and ~20.3KB, evictions are counted, a deliberately hot key survives and the
  coldest one is gone. Under `noeviction` the same load returns `OOM` and leaves
  existing keys readable.
- **Concurrency:** 8 simultaneous clients × 1,500 commands. No errors, every
  value read back correctly, `INCR` lands on exactly 4,000 under contention,
  client count returns to baseline after disconnects, clean exit.
- **ASan + UBSan + LSan:** the whole suite (93 assertions) under
  `-DMINIREDIS_SANITIZE=ON` — **no findings, no leaks**.
- **ThreadSanitizer:** the hot paths — store, parser, sockets, router — are
  **clean under 8-way concurrent load**. TSan does report two paired findings on
  the two `condition_variable::wait_for` shutdown handshakes. Both are
  toolchain artifacts, not bugs, and here is the proof: one of the two reports
  claims a data race where *both* accesses hold the same mutex, which is
  impossible, and a 14-line program containing nothing but the textbook
  `wait_for(lock, timeout, predicate)` shutdown pattern reproduces both reports
  identically on this GCC 11 / libtsan build. TSan mismodels the mutex re-lock on
  the timeout path.
- **`monitor.cpp`** could not be linked here (no `libncurses-dev` on this
  machine, so CMake correctly skipped the target) but was type-checked against a
  stub of the ncurses API. That check caught a genuine portability bug: real
  `ncurses.h` defines `erase()`, `refresh()` and `timeout()` as function-like
  macros, so including it before `<string>` breaks `std::string::erase`. The
  include now comes last, with a comment saying why.

---

## 11. What would change for production

| Now | Production | Why it is fine here |
| --- | --- | --- |
| Thread per client | `epoll` loop or thread pool | Simple and linear; ceiling is ~thousands of connections |
| `GET` takes the write lock | Atomic LRU timestamp, or sharded maps | Real Redis is single-threaded; keeps `RedisEntry` as specified |
| O(n) LRU scan per eviction | Intrusive LRU list, O(1) | Only paid at the memory ceiling |
| Full-snapshot `BGSAVE` | `fork()` + copy-on-write, or an append-only log | Snapshot of a few hundred MB is fast; AOF is a separate feature |
| Strings only in RDB | Type byte per record | Version byte exists precisely to allow this |
| Approximate memory accounting | Allocator instrumentation | Monotonic and proportional is enough for a ceiling |
| One database, no AUTH, no replication | `SELECT`, ACLs, replicas | Out of scope by design |

---

## 12. File map

| File | Responsibility |
| --- | --- |
| `src/main.cpp` | Argument parsing, banner, wiring, startup/shutdown order |
| `src/Config.cpp` | `redis.conf` parsing, memory-size suffixes, logger |
| `src/KvStoreHandler.cpp` | Strings, TTL + jitter, lazy/active expiry, LRU, stats |
| `src/ListStoreHandler.cpp` | Lists over `std::deque`, negative-index `LRANGE` |
| `src/Handler.cpp` | `RespParser` (framing, partial reads, inline) + router + encoders |
| `src/Server.cpp` | Socket setup, accept loop, client loop, signals, shutdown |
| `src/RdbWriter.cpp` | Snapshot encoding, atomic rename, `BGSAVE`, `save` rules |
| `src/RdbReader.cpp` | Snapshot decoding, corruption tolerance, expiry filtering |
| `benchmark/bench.cpp` | Batched-pipeline throughput measurement |
| `monitor/monitor.cpp` | Optional ncurses dashboard polling `INFO` |
