// KvStoreHandler.hpp - the string keyspace: TTL with jitter, lazy + active
// expiry, and approximate-LRU eviction under a configurable memory ceiling.
//
// Thread safety: every public member function is thread-safe. A
// std::shared_mutex guards the map - read-only commands (EXISTS, TTL, KEYS,
// size, exportAll) take a shared lock and therefore run concurrently, while
// mutating commands take an exclusive lock. GET is deliberately exclusive: it
// has to refresh the entry's last_accessed stamp to keep LRU honest, and a
// shared lock would make that a data race. The stats counters are atomics and
// are readable without holding the lock at all.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <random>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

/// One stored string value plus its expiry and LRU metadata.
struct RedisEntry {
    std::string value;
    std::chrono::steady_clock::time_point expires_at;
    std::chrono::steady_clock::time_point last_accessed;
    bool has_expiry = false;
};

/// A key flattened for persistence: expiry becomes an absolute wall-clock stamp.
struct KvRecord {
    std::string key;
    std::string value;
    bool has_expiry = false;
    int64_t expiry_unix_ms = 0;
};

/// Outcome of an INCR/DECR/INCRBY attempt - return codes instead of exceptions,
/// because errors have to cross thread boundaries as RESP strings.
enum class NumericStatus { Ok, NotAnInteger, Overflow };

/// Outcome of a write that may be refused because the store is at maxmemory.
enum class WriteStatus { Ok, OutOfMemory };

class KvStoreHandler {
public:
    /// Construct a store bounded by max_memory_bytes (0 = unlimited) under the
    /// given eviction policy ("allkeys-lru" or "noeviction").
    KvStoreHandler(size_t max_memory_bytes, std::string eviction_policy);

    /// Stops the active-expiry thread if it is still running.
    ~KvStoreHandler();

    KvStoreHandler(const KvStoreHandler&) = delete;
    KvStoreHandler& operator=(const KvStoreHandler&) = delete;

    /// SET key value [EX s | PX ms] - the TTL, when present, gets +/-10% jitter.
    WriteStatus set(const std::string& key,
                    const std::string& value,
                    std::optional<std::chrono::milliseconds> ttl = std::nullopt);

    /// GET key - lazily deletes the key if it has expired; updates LRU stamp.
    std::optional<std::string> get(const std::string& key);

    /// DEL key [key ...] - returns how many of the given keys actually existed.
    size_t del(const std::vector<std::string>& keys);

    /// EXISTS key - true when the key is present and not expired.
    bool exists(const std::string& key) const;

    /// INCR/DECR/INCRBY - applies delta to the integer value, 0 if key absent.
    NumericStatus incrBy(const std::string& key, int64_t delta, int64_t& new_value);

    /// KEYS pattern - glob matching with `*` and `?`; expired keys are skipped.
    std::vector<std::string> keys(const std::string& pattern) const;

    /// TTL key - remaining seconds, -1 when no expiry, -2 when key is missing.
    int64_t ttl(const std::string& key) const;

    /// PERSIST key - drops the expiry; true when an expiry was actually removed.
    bool persist(const std::string& key);

    /// FLUSHALL - removes every key and resets the memory accounting.
    void flushAll();

    /// Number of live keys (expired-but-not-yet-collected keys are excluded).
    size_t size() const;

    /// Approximate bytes held by keys, values and per-entry overhead.
    size_t usedMemory() const;

    /// Configured memory ceiling in bytes; 0 means unlimited.
    size_t maxMemory() const;

    /// Configured eviction policy name.
    const std::string& evictionPolicy() const;

    /// Writes applied since the last snapshot - drives the `save` rules.
    uint64_t dirtyCount() const;

    /// Resets the dirty counter; called by RdbWriter after a successful save.
    void clearDirtyCount();

    /// Snapshot of the whole keyspace for RdbWriter, with absolute expiry stamps.
    std::vector<KvRecord> exportAll() const;

    /// Insert a record loaded from an RDB file; false when it is already expired.
    bool importRecord(const KvRecord& record);

    /// Launch the background active-expiry thread (idempotent).
    void startActiveExpiry();

    /// Stop and join the background active-expiry thread (idempotent).
    void stopActiveExpiry();

    /// One probabilistic expiry round; returns how many keys it collected.
    size_t runExpiryCycle();

    // --- Stats, exported by INFO and the ncurses dashboard --------------------
    std::atomic<uint64_t> hits{0};
    std::atomic<uint64_t> misses{0};
    std::atomic<uint64_t> total_commands{0};
    std::atomic<uint64_t> evictions{0};

    /// Keys sampled per active-expiry round.
    static constexpr size_t EXPIRY_SAMPLE_SIZE = 20;
    /// Expired-fraction above which the round repeats immediately.
    static constexpr double EXPIRY_REPEAT_THRESHOLD = 0.25;
    /// Sleep between active-expiry rounds.
    static constexpr std::chrono::milliseconds EXPIRY_INTERVAL{100};
    /// TTL jitter applied at write time, as a fraction of the requested TTL.
    static constexpr double TTL_JITTER_RATIO = 0.10;

private:
    /// True when the entry carries an expiry that has already elapsed.
    static bool isExpired(const RedisEntry& entry,
                          std::chrono::steady_clock::time_point now);

    /// Approximate byte cost of storing this key/value pair.
    static size_t entryCost(const std::string& key, const std::string& value);

    /// Erase a key and fix up memory accounting; caller holds the write lock.
    void eraseLocked(const std::unordered_map<std::string, RedisEntry>::iterator& it);

    /// Evict LRU keys until usage fits under maxmemory; caller holds write lock.
    void evictIfNeededLocked();

    /// Apply +/-10% jitter to a TTL; caller holds the write lock (uses rng_).
    std::chrono::milliseconds applyJitterLocked(std::chrono::milliseconds ttl);

    /// Body of the active-expiry thread.
    void activeExpiryLoop();

    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, RedisEntry> store_;
    size_t used_memory_ = 0;
    std::mt19937_64 rng_;  // guarded by mutex_

    const size_t max_memory_bytes_;
    const std::string eviction_policy_;

    std::atomic<uint64_t> dirty_{0};

    std::thread expiry_thread_;
    std::mutex expiry_mutex_;
    std::condition_variable expiry_cv_;
    bool expiry_stop_ = true;  // guarded by expiry_mutex_
};
