// ListStoreHandler.hpp - the list keyspace, kept separate from the string
// keyspace so each handler stays independently testable.
//
// Thread safety: every public member function is thread-safe. A single
// std::mutex guards the map; list operations are short and always mutate at
// one end, so there is nothing to gain from a reader/writer split here.
#pragma once

#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

class ListStoreHandler {
public:
    ListStoreHandler() = default;

    ListStoreHandler(const ListStoreHandler&) = delete;
    ListStoreHandler& operator=(const ListStoreHandler&) = delete;

    /// LPUSH key element [element ...] - push to the front, returns new length.
    size_t lpush(const std::string& key, const std::vector<std::string>& elements);

    /// RPUSH key element [element ...] - push to the back, returns new length.
    size_t rpush(const std::string& key, const std::vector<std::string>& elements);

    /// LPOP key - pop from the front; nullopt when the list is missing or empty.
    std::optional<std::string> lpop(const std::string& key);

    /// RPOP key - pop from the back; nullopt when the list is missing or empty.
    std::optional<std::string> rpop(const std::string& key);

    /// LLEN key - list length, 0 when the key does not exist.
    size_t llen(const std::string& key) const;

    /// LRANGE key start stop - inclusive range, negative indices count from the end.
    std::vector<std::string> lrange(const std::string& key, int64_t start, int64_t stop) const;

    /// True when the key holds a list.
    bool exists(const std::string& key) const;

    /// Remove the list at key; true when something was removed.
    bool del(const std::string& key);

    /// Number of list keys.
    size_t size() const;

    /// Every list key, for the KEYS command.
    std::vector<std::string> keys() const;

    /// Drop every list (part of FLUSHALL).
    void clear();

private:
    /// Shared implementation of LPUSH/RPUSH; front selects the insertion end.
    size_t push(const std::string& key, const std::vector<std::string>& elements, bool front);

    /// Shared implementation of LPOP/RPOP; front selects the removal end.
    std::optional<std::string> pop(const std::string& key, bool front);

    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::deque<std::string>> store_;
};
