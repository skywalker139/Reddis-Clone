// TTL Jitter: We apply +/-10% random jitter to all TTL values at write time.
// This prevents cache stampedes - the thundering herd problem where many keys
// set at the same time expire simultaneously, causing a sudden spike in
// database load. Jitter spreads expiry across a window.
//
// Active Expiry: Redis uses a probabilistic expiry strategy - every 100ms,
// sample 20 random keys and delete expired ones. If >25% were expired,
// repeat immediately. This bounds worst-case memory growth without a full scan.

#include "KvStoreHandler.hpp"

#include <cerrno>
#include <cstdlib>
#include <limits>
#include <utility>

namespace {

using Clock = std::chrono::steady_clock;

/// Strict decimal int64 parse: the whole string must be consumed.
bool parseInt64(const std::string& text, int64_t& out) {
    if (text.empty() || text.size() > 20) {
        return false;
    }
    char* end = nullptr;
    errno = 0;
    const long long value = std::strtoll(text.c_str(), &end, 10);
    if (end == nullptr || *end != '\0' || errno == ERANGE) {
        return false;
    }
    out = static_cast<int64_t>(value);
    return true;
}

/// Recursive glob matcher supporting `*` (any run) and `?` (one character).
bool globMatch(const std::string& pattern, size_t p, const std::string& text, size_t t) {
    while (p < pattern.size()) {
        const char pc = pattern[p];
        if (pc == '*') {
            // Collapse runs of '*' then try every split point.
            while (p + 1 < pattern.size() && pattern[p + 1] == '*') {
                ++p;
            }
            if (p + 1 == pattern.size()) {
                return true;  // trailing '*' swallows the rest
            }
            for (size_t skip = t; skip <= text.size(); ++skip) {
                if (globMatch(pattern, p + 1, text, skip)) {
                    return true;
                }
            }
            return false;
        }
        if (t >= text.size()) {
            return false;
        }
        if (pc != '?' && pc != text[t]) {
            return false;
        }
        ++p;
        ++t;
    }
    return t == text.size();
}

/// Convert a steady_clock deadline into a wall-clock unix millisecond stamp.
int64_t toUnixMillis(Clock::time_point deadline) {
    const auto steady_now = Clock::now();
    const auto system_now = std::chrono::system_clock::now();
    const auto delta = deadline - steady_now;
    const auto absolute = system_now + delta;
    return std::chrono::duration_cast<std::chrono::milliseconds>(absolute.time_since_epoch())
        .count();
}

}  // namespace

KvStoreHandler::KvStoreHandler(size_t max_memory_bytes, std::string eviction_policy)
    : rng_(std::random_device{}()),
      max_memory_bytes_(max_memory_bytes),
      eviction_policy_(std::move(eviction_policy)) {}

KvStoreHandler::~KvStoreHandler() {
    stopActiveExpiry();
}

bool KvStoreHandler::isExpired(const RedisEntry& entry, Clock::time_point now) {
    return entry.has_expiry && entry.expires_at <= now;
}

size_t KvStoreHandler::entryCost(const std::string& key, const std::string& value) {
    // Approximate: the two payloads plus the entry struct plus an allowance for
    // the hash node and the std::string control blocks. Exact accounting would
    // need an allocator hook; this is close enough to bound memory usefully.
    static constexpr size_t OVERHEAD_BYTES = sizeof(RedisEntry) + 2 * sizeof(std::string) + 32;
    return key.size() + value.size() + OVERHEAD_BYTES;
}

std::chrono::milliseconds KvStoreHandler::applyJitterLocked(std::chrono::milliseconds ttl) {
    // Uniform in [-10%, +10%]; a TTL never lands below 1ms.
    std::uniform_real_distribution<double> distribution(-TTL_JITTER_RATIO, TTL_JITTER_RATIO);
    const double factor = 1.0 + distribution(rng_);
    const auto jittered = static_cast<int64_t>(static_cast<double>(ttl.count()) * factor);
    return std::chrono::milliseconds(jittered > 0 ? jittered : 1);
}

void KvStoreHandler::eraseLocked(
    const std::unordered_map<std::string, RedisEntry>::iterator& it) {
    const size_t cost = entryCost(it->first, it->second.value);
    used_memory_ = used_memory_ >= cost ? used_memory_ - cost : 0;
    store_.erase(it);
}

void KvStoreHandler::evictIfNeededLocked() {
    if (max_memory_bytes_ == 0 || eviction_policy_ != "allkeys-lru") {
        return;
    }

    // Evict the globally least recently used key until we fit. The scan is O(n)
    // per eviction; real Redis samples a handful of keys instead. We keep the
    // exact answer because the spec asks for "the key with the oldest
    // last_accessed timestamp", and evictions are rare compared to reads.
    while (used_memory_ > max_memory_bytes_ && !store_.empty()) {
        auto oldest = store_.begin();
        for (auto it = store_.begin(); it != store_.end(); ++it) {
            if (it->second.last_accessed < oldest->second.last_accessed) {
                oldest = it;
            }
        }
        eraseLocked(oldest);
        evictions.fetch_add(1, std::memory_order_relaxed);
    }
}

WriteStatus KvStoreHandler::set(const std::string& key,
                                const std::string& value,
                                std::optional<std::chrono::milliseconds> ttl) {
    const std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto now = Clock::now();

    RedisEntry entry;
    entry.value = value;
    entry.last_accessed = now;
    if (ttl.has_value()) {
        entry.has_expiry = true;
        entry.expires_at = now + applyJitterLocked(*ttl);
    }

    const size_t new_cost = entryCost(key, value);
    auto it = store_.find(key);
    if (it != store_.end()) {
        const size_t old_cost = entryCost(it->first, it->second.value);
        used_memory_ = used_memory_ >= old_cost ? used_memory_ - old_cost : 0;
        it->second = std::move(entry);
    } else {
        // Refuse the write outright under `noeviction` once we are over budget,
        // matching the OOM error the real server returns.
        if (max_memory_bytes_ != 0 && eviction_policy_ == "noeviction" &&
            used_memory_ + new_cost > max_memory_bytes_) {
            return WriteStatus::OutOfMemory;
        }
        store_.emplace(key, std::move(entry));
    }

    used_memory_ += new_cost;
    dirty_.fetch_add(1, std::memory_order_relaxed);
    evictIfNeededLocked();
    return WriteStatus::Ok;
}

std::optional<std::string> KvStoreHandler::get(const std::string& key) {
    // Exclusive rather than shared: a GET refreshes last_accessed, which is what
    // makes LRU eviction meaningful, and mutating under a shared lock would race.
    const std::unique_lock<std::shared_mutex> lock(mutex_);
    auto it = store_.find(key);
    if (it == store_.end()) {
        misses.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
    }

    const auto now = Clock::now();
    if (isExpired(it->second, now)) {
        // Lazy expiry: the read is what finally collects the key.
        eraseLocked(it);
        misses.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
    }

    it->second.last_accessed = now;
    hits.fetch_add(1, std::memory_order_relaxed);
    return it->second.value;
}

size_t KvStoreHandler::del(const std::vector<std::string>& keys) {
    const std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto now = Clock::now();
    size_t removed = 0;

    for (const std::string& key : keys) {
        auto it = store_.find(key);
        if (it == store_.end()) {
            continue;
        }
        // An expired key is already logically gone: collect it, do not count it.
        const bool was_live = !isExpired(it->second, now);
        eraseLocked(it);
        if (was_live) {
            ++removed;
        }
    }

    if (removed > 0) {
        dirty_.fetch_add(removed, std::memory_order_relaxed);
    }
    return removed;
}

bool KvStoreHandler::exists(const std::string& key) const {
    const std::shared_lock<std::shared_mutex> lock(mutex_);
    const auto it = store_.find(key);
    return it != store_.end() && !isExpired(it->second, Clock::now());
}

NumericStatus KvStoreHandler::incrBy(const std::string& key, int64_t delta, int64_t& new_value) {
    const std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto now = Clock::now();

    int64_t current = 0;
    auto it = store_.find(key);
    const bool live = it != store_.end() && !isExpired(it->second, now);

    if (live) {
        if (!parseInt64(it->second.value, current)) {
            return NumericStatus::NotAnInteger;
        }
    }

    if ((delta > 0 && current > std::numeric_limits<int64_t>::max() - delta) ||
        (delta < 0 && current < std::numeric_limits<int64_t>::min() - delta)) {
        return NumericStatus::Overflow;
    }

    new_value = current + delta;
    const std::string encoded = std::to_string(new_value);

    if (it != store_.end()) {
        const size_t old_cost = entryCost(it->first, it->second.value);
        used_memory_ = used_memory_ >= old_cost ? used_memory_ - old_cost : 0;
        if (!live) {
            // The old value had expired: the counter restarts without its TTL.
            it->second.has_expiry = false;
        }
        it->second.value = encoded;
        it->second.last_accessed = now;
        used_memory_ += entryCost(it->first, encoded);
    } else {
        RedisEntry entry;
        entry.value = encoded;
        entry.last_accessed = now;
        used_memory_ += entryCost(key, encoded);
        store_.emplace(key, std::move(entry));
    }

    dirty_.fetch_add(1, std::memory_order_relaxed);
    evictIfNeededLocked();
    return NumericStatus::Ok;
}

std::vector<std::string> KvStoreHandler::keys(const std::string& pattern) const {
    const std::shared_lock<std::shared_mutex> lock(mutex_);
    const auto now = Clock::now();

    std::vector<std::string> matches;
    matches.reserve(store_.size());
    const bool match_all = pattern == "*";

    for (const auto& [key, entry] : store_) {
        if (isExpired(entry, now)) {
            continue;
        }
        if (match_all || globMatch(pattern, 0, key, 0)) {
            matches.push_back(key);
        }
    }
    return matches;
}

int64_t KvStoreHandler::ttl(const std::string& key) const {
    const std::shared_lock<std::shared_mutex> lock(mutex_);
    const auto it = store_.find(key);
    if (it == store_.end()) {
        return -2;
    }

    const auto now = Clock::now();
    if (!it->second.has_expiry) {
        return -1;
    }
    if (it->second.expires_at <= now) {
        return -2;  // expired but not yet collected: report it as gone
    }

    const auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(it->second.expires_at - now).count();
    return (remaining + 999) / 1000;  // round up, as Redis does
}

bool KvStoreHandler::persist(const std::string& key) {
    const std::unique_lock<std::shared_mutex> lock(mutex_);
    auto it = store_.find(key);
    if (it == store_.end() || isExpired(it->second, Clock::now()) || !it->second.has_expiry) {
        return false;
    }
    it->second.has_expiry = false;
    dirty_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

void KvStoreHandler::flushAll() {
    const std::unique_lock<std::shared_mutex> lock(mutex_);
    const size_t flushed = store_.size();
    store_.clear();
    used_memory_ = 0;
    if (flushed > 0) {
        dirty_.fetch_add(flushed, std::memory_order_relaxed);
    }
}

size_t KvStoreHandler::size() const {
    const std::shared_lock<std::shared_mutex> lock(mutex_);
    const auto now = Clock::now();
    size_t live = 0;
    for (const auto& [key, entry] : store_) {
        if (!isExpired(entry, now)) {
            ++live;
        }
    }
    return live;
}

size_t KvStoreHandler::usedMemory() const {
    const std::shared_lock<std::shared_mutex> lock(mutex_);
    return used_memory_;
}

size_t KvStoreHandler::maxMemory() const {
    return max_memory_bytes_;
}

const std::string& KvStoreHandler::evictionPolicy() const {
    return eviction_policy_;
}

uint64_t KvStoreHandler::dirtyCount() const {
    return dirty_.load(std::memory_order_relaxed);
}

void KvStoreHandler::clearDirtyCount() {
    dirty_.store(0, std::memory_order_relaxed);
}

std::vector<KvRecord> KvStoreHandler::exportAll() const {
    const std::shared_lock<std::shared_mutex> lock(mutex_);
    const auto now = Clock::now();

    std::vector<KvRecord> records;
    records.reserve(store_.size());

    for (const auto& [key, entry] : store_) {
        if (isExpired(entry, now)) {
            continue;  // never persist a key that is already dead
        }
        KvRecord record;
        record.key = key;
        record.value = entry.value;
        record.has_expiry = entry.has_expiry;
        record.expiry_unix_ms = entry.has_expiry ? toUnixMillis(entry.expires_at) : 0;
        records.push_back(std::move(record));
    }
    return records;
}

bool KvStoreHandler::importRecord(const KvRecord& record) {
    const auto system_now = std::chrono::system_clock::now();
    const int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                               system_now.time_since_epoch())
                               .count();

    RedisEntry entry;
    entry.value = record.value;
    entry.last_accessed = Clock::now();

    if (record.has_expiry) {
        if (record.expiry_unix_ms <= now_ms) {
            return false;  // expired while we were down
        }
        entry.has_expiry = true;
        // Restore as a steady_clock deadline the same distance into the future.
        entry.expires_at = Clock::now() + std::chrono::milliseconds(record.expiry_unix_ms - now_ms);
    }

    const std::unique_lock<std::shared_mutex> lock(mutex_);
    const size_t cost = entryCost(record.key, record.value);
    auto it = store_.find(record.key);
    if (it != store_.end()) {
        const size_t old_cost = entryCost(it->first, it->second.value);
        used_memory_ = used_memory_ >= old_cost ? used_memory_ - old_cost : 0;
        it->second = std::move(entry);
    } else {
        store_.emplace(record.key, std::move(entry));
    }
    used_memory_ += cost;
    evictIfNeededLocked();
    return true;
}

size_t KvStoreHandler::runExpiryCycle() {
    const std::unique_lock<std::shared_mutex> lock(mutex_);
    if (store_.empty()) {
        return 0;
    }

    // Sampling an unordered_map "randomly" without an O(n) walk: start at a
    // random bucket and sweep forward until we have enough keys.
    const size_t bucket_count = store_.bucket_count();
    const size_t start_bucket = bucket_count > 0 ? rng_() % bucket_count : 0;
    const auto now = Clock::now();

    std::vector<std::string> expired;
    size_t sampled = 0;

    for (size_t offset = 0; offset < bucket_count && sampled < EXPIRY_SAMPLE_SIZE; ++offset) {
        const size_t bucket = (start_bucket + offset) % bucket_count;
        for (auto it = store_.begin(bucket);
             it != store_.end(bucket) && sampled < EXPIRY_SAMPLE_SIZE; ++it) {
            ++sampled;
            if (isExpired(it->second, now)) {
                expired.push_back(it->first);
            }
        }
    }

    for (const std::string& key : expired) {
        auto it = store_.find(key);
        if (it != store_.end()) {
            eraseLocked(it);
        }
    }

    return expired.size();
}

void KvStoreHandler::startActiveExpiry() {
    {
        const std::lock_guard<std::mutex> guard(expiry_mutex_);
        if (!expiry_stop_) {
            return;  // already running
        }
        expiry_stop_ = false;
    }
    expiry_thread_ = std::thread(&KvStoreHandler::activeExpiryLoop, this);
}

void KvStoreHandler::stopActiveExpiry() {
    {
        const std::lock_guard<std::mutex> guard(expiry_mutex_);
        if (expiry_stop_) {
            return;
        }
        expiry_stop_ = true;
    }
    expiry_cv_.notify_all();
    if (expiry_thread_.joinable()) {
        expiry_thread_.join();
    }
}

void KvStoreHandler::activeExpiryLoop() {
    for (;;) {
        {
            std::unique_lock<std::mutex> guard(expiry_mutex_);
            // Waiting on the condition variable means shutdown is immediate
            // instead of costing up to one full sleep interval.
            expiry_cv_.wait_for(guard, EXPIRY_INTERVAL, [this] { return expiry_stop_; });
            if (expiry_stop_) {
                return;
            }
        }

        // Keep sweeping while a round still finds a lot of dead keys, but cap
        // the burst so a huge expired batch cannot starve client threads.
        static constexpr int MAX_ROUNDS_PER_TICK = 16;
        for (int round = 0; round < MAX_ROUNDS_PER_TICK; ++round) {
            const size_t collected = runExpiryCycle();
            const auto threshold =
                static_cast<size_t>(EXPIRY_SAMPLE_SIZE * EXPIRY_REPEAT_THRESHOLD);
            if (collected <= threshold) {
                break;
            }
        }
    }
}
