// RdbWriter.hpp - snapshot the string keyspace to a binary file on disk.
//
// File format (custom, simplified RDB):
//   [MAGIC "MINIREDIS\n"][VERSION uint8 = 1]
//   per key: [KEY_LEN u32 LE][KEY][VALUE_LEN u32 LE][VALUE]
//            [HAS_EXPIRY u8][EXPIRY_MS i64 LE, unix ms, 0 when no expiry]
//   [EOF "EOF\n"]
//
// Thread safety: save() and saveInBackground() are thread-safe; a background
// save in flight causes further background saves to be refused rather than
// queued, exactly like the real BGSAVE. start/stopAutoSave() are called from
// main() only.
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "Config.hpp"  // SaveRule

class KvStoreHandler;

class RdbWriter {
public:
    /// Snapshots kv into path; the store must outlive the writer.
    RdbWriter(KvStoreHandler& kv, std::string path);

    /// Stops the auto-save thread if it is still running.
    ~RdbWriter();

    RdbWriter(const RdbWriter&) = delete;
    RdbWriter& operator=(const RdbWriter&) = delete;

    /// Write a snapshot synchronously (SAVE, and the shutdown snapshot).
    bool save();

    /// Fork off a detached thread to snapshot (BGSAVE); false when one is running.
    bool saveInBackground();

    /// True while a background save is in flight.
    bool isSaveInProgress() const;

    /// Start the thread that honours the `save <seconds> <changes>` rules.
    void startAutoSave(const std::vector<SaveRule>& rules);

    /// Stop and join the auto-save thread (idempotent).
    void stopAutoSave();

    /// Unix milliseconds of the last successful save, 0 when never saved.
    int64_t lastSaveUnixMs() const;

    /// Keys written by the last successful save.
    size_t lastSaveKeyCount() const;

    /// Snapshot file path.
    const std::string& path() const;

    static constexpr const char* MAGIC = "MINIREDIS\n";
    static constexpr uint8_t VERSION = 1;
    static constexpr const char* EOF_MARKER = "EOF\n";

private:
    /// Body of the auto-save thread.
    void autoSaveLoop(std::vector<SaveRule> rules);

    KvStoreHandler& kv_;
    const std::string path_;

    std::mutex save_mutex_;  // serialises writers touching the same file
    std::atomic<bool> save_in_progress_{false};
    std::atomic<int64_t> last_save_unix_ms_{0};
    std::atomic<size_t> last_save_keys_{0};

    std::thread auto_save_thread_;
    std::mutex auto_save_mutex_;
    std::condition_variable auto_save_cv_;
    bool auto_save_stop_ = true;  // guarded by auto_save_mutex_
};
