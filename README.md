# MiniRedis

A lightweight Redis clone in modern C++17. Raw POSIX sockets, no Boost, no Asio,
no external dependencies beyond the standard library and pthreads. It speaks
real RESP, so `redis-cli` talks to it directly.

```
███╗   ███╗██╗███╗   ██╗██╗    ██████╗ ███████╗██████╗ ██╗███████╗
████╗ ████║██║████╗  ██║██║    ██╔══██╗██╔════╝██╔══██╗██║██╔════╝
██╔████╔██║██║██╔██╗ ██║██║    ██████╔╝█████╗  ██║  ██║██║███████╗
██║╚██╔╝██║██║██║╚██╗██║██║    ██╔══██╗██╔══╝  ██║  ██║██║╚════██║
██║ ╚═╝ ██║██║██║ ╚████║██║    ██║  ██║███████╗██████╔╝██║███████║
╚═╝     ╚═╝╚═╝╚═╝  ╚═══╝╚═╝    ╚═╝  ╚═╝╚══════╝╚═════╝ ╚═╝╚══════╝
```

## What makes it interesting

| Feature | Where |
| --- | --- |
| **TTL jitter** — every TTL gets ±10% noise so keys written together don't expire together | `KvStoreHandler::set` |
| **LRU eviction** — memory-bounded store, oldest `last_accessed` goes first | `KvStoreHandler::evictIfNeededLocked` |
| **Lazy + active expiry** — collected on read, plus a 100ms probabilistic sweep | `KvStoreHandler::get`, `runExpiryCycle` |
| **Config file** — `redis.conf` style directives, nothing hardcoded | `Config` |
| **Custom RDB** — binary snapshot, atomic rename, expiry-aware reload | `RdbWriter`, `RdbReader` |
| **Benchmark tool** — real ops/sec over a real socket | `benchmark/bench.cpp` |

## Build

```bash
mkdir build && cd build
cmake ..                      # Release by default
cmake --build . -j
```

Explicit build types, and the two extra targets:

```bash
cmake .. -DCMAKE_BUILD_TYPE=Release     # -O2, what you want for benchmarking
cmake .. -DCMAKE_BUILD_TYPE=Debug       # -O0 -g3
cmake .. -DMINIREDIS_SANITIZE=ON        # + AddressSanitizer & UBSan
cmake --build . --target benchmark      # -> ./benchmark/benchmark
cmake --build . --target monitor        # -> ./monitor/monitor (needs libncurses-dev)
```

The `monitor` target is configured only when CMake finds ncurses; without it the
rest of the project still builds and CMake says so at configure time.

## Run

```bash
./mini-redis                        # reads ./redis.conf
./mini-redis --config /etc/miniredis.conf
./mini-redis --version
```

Then, from another terminal:

```
$ redis-cli
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET name "MiniRedis" EX 100
OK
127.0.0.1:6379> GET name
"MiniRedis"
127.0.0.1:6379> TTL name
(integer) 97
127.0.0.1:6379> LPUSH mylist "a" "b" "c"
(integer) 3
127.0.0.1:6379> LRANGE mylist 0 -1
1) "c"
2) "b"
3) "a"
127.0.0.1:6379> INCR counter
(integer) 1
```

No `redis-cli` handy? Inline commands work over plain TCP:

```bash
printf 'SET greeting "hello"\r\nGET greeting\r\n' | nc 127.0.0.1 6379
```

Ctrl-C (SIGINT) or SIGTERM shuts the server down cleanly: it stops accepting,
drains and joins client threads, then writes a final snapshot.

## Commands

**Strings** — `SET key value [EX seconds] [PX milliseconds]`, `GET`, `DEL key [key ...]`,
`EXISTS key [key ...]`, `INCR`, `DECR`, `INCRBY key amount`, `KEYS pattern`,
`TTL`, `PERSIST`, `FLUSHALL`

**Lists** — `LPUSH key element [element ...]`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`,
`LRANGE key start stop` (negative indices supported)

**Server** — `PING [message]`, `ECHO`, `TYPE`, `DBSIZE`, `INFO`, `CONFIG GET pattern`,
`SELECT 0`, `SAVE`, `BGSAVE`, `COMMAND`, `CLIENT`, `QUIT`

`KEYS` supports `*` and `?`. Strings and lists live in separate stores, so
cross-type access returns `WRONGTYPE`, and `SET` over an existing list replaces
it, as real Redis does.

## Configuration

`redis.conf`:

```conf
port 6379
maxmemory 100mb              # 0 or absent = unlimited
maxmemory-policy allkeys-lru # or noeviction
save 900 1                   # snapshot after 900s if >= 1 key changed
save 300 10
loglevel notice              # debug | notice | warning
dbfilename dump.rdb
```

Sizes accept `b`, `k`/`kb`, `m`/`mb`, `g`/`gb`. Multiple `save` rules are OR-ed.
`save ""` disables periodic snapshots. Unknown directives are logged and skipped
rather than fatal.

## Benchmark

Start the server, then:

```bash
./benchmark/benchmark
./benchmark/benchmark --ops 500000 --pipeline 64
./benchmark/benchmark --host 10.0.0.5 --port 6380 --ops 20000 --pipeline 1
```

Measured on this machine (Release, GCC 11, loopback, 100k ops):

| Pipeline depth | SET | GET |
| --- | --- | --- |
| 1 (round trip per command) | ~54k ops/sec | ~54k ops/sec |
| 16 | ~490k ops/sec | ~516k ops/sec |
| 1000 (default) | ~1.14M ops/sec | ~1.36M ops/sec |

At depth 1 the number is dominated by loopback round-trip latency, not by the
server. Deeper pipelines measure the store and parser, which is the interesting
part.

## Layout

```
mini-redis/
├── src/            main, Server, Handler, KvStoreHandler,
│                   ListStoreHandler, RdbWriter, RdbReader, Config
├── include/        one header per component
├── benchmark/      bench.cpp        (target: benchmark)
├── monitor/        monitor.cpp      (optional target: monitor, needs ncurses)
├── CMakeLists.txt
├── redis.conf
├── README.md
└── EXPLAINER.md    design walkthrough: why the code looks like this
```

See [EXPLAINER.md](EXPLAINER.md) for the request lifecycle, the concurrency
model, the RDB format, and the trade-offs behind each decision.
