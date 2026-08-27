// RdbReader.hpp - load a snapshot written by RdbWriter back into the store.
//
// Keys whose absolute expiry timestamp has already passed are counted and
// dropped rather than loaded, so a long downtime cannot resurrect dead keys.
//
// Thread safety: load() is called once from main() before any other thread
// touches the store, and takes the store's own locks while inserting.
#pragma once

#include <cstddef>
#include <optional>
#include <string>

class KvStoreHandler;

class RdbReader {
public:
    /// Reads path into kv; the store must outlive the reader.
    RdbReader(KvStoreHandler& kv, std::string path);

    /// Load the snapshot: keys restored, or nullopt when absent/unreadable/corrupt.
    std::optional<size_t> load();

    /// Keys skipped during the last load because their expiry had passed.
    size_t skippedExpired() const;

    /// Snapshot file path.
    const std::string& path() const;

    /// Sanity ceiling on a single key or value length, guards against corruption.
    static constexpr size_t MAX_FIELD_BYTES = 64u * 1024 * 1024;

private:
    KvStoreHandler& kv_;
    const std::string path_;
    size_t skipped_expired_ = 0;
};
