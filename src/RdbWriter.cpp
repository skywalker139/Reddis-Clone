#include "RdbWriter.hpp"

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <utility>

#include "KvStoreHandler.hpp"

namespace {

/// Append a little-endian unsigned integer of the given width.
template <typename T>
void appendLittleEndian(std::string& out, T value, size_t width) {
    for (size_t byte = 0; byte < width; ++byte) {
        out.push_back(static_cast<char>((static_cast<uint64_t>(value) >> (8 * byte)) & 0xFF));
    }
}

/// Current wall clock in unix milliseconds.
int64_t nowUnixMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace

RdbWriter::RdbWriter(KvStoreHandler& kv, std::string path) : kv_(kv), path_(std::move(path)) {}

RdbWriter::~RdbWriter() {
    stopAutoSave();
    // A detached BGSAVE thread still holds a reference to *this, so wait for it
    // (bounded, so a wedged filesystem cannot hang shutdown forever).
    for (int waited_ms = 0; isSaveInProgress() && waited_ms < 30000; waited_ms += 10) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

const std::string& RdbWriter::path() const {
    return path_;
}

bool RdbWriter::isSaveInProgress() const {
    return save_in_progress_.load(std::memory_order_relaxed);
}

int64_t RdbWriter::lastSaveUnixMs() const {
    return last_save_unix_ms_.load(std::memory_order_relaxed);
}

size_t RdbWriter::lastSaveKeyCount() const {
    return last_save_keys_.load(std::memory_order_relaxed);
}

bool RdbWriter::save() {
    // Serialise writers: two concurrent saves to the same path would interleave.
    const std::lock_guard<std::mutex> guard(save_mutex_);

    const std::vector<KvRecord> records = kv_.exportAll();

    std::string payload;
    payload.reserve(records.size() * 64 + 16);
    payload.append(MAGIC);
    payload.push_back(static_cast<char>(VERSION));

    for (const KvRecord& record : records) {
        appendLittleEndian(payload, static_cast<uint32_t>(record.key.size()), 4);
        payload.append(record.key);
        appendLittleEndian(payload, static_cast<uint32_t>(record.value.size()), 4);
        payload.append(record.value);
        payload.push_back(static_cast<char>(record.has_expiry ? 1 : 0));
        appendLittleEndian(payload, static_cast<uint64_t>(record.expiry_unix_ms), 8);
    }
    payload.append(EOF_MARKER);

    // Write to a temporary file and rename: a crash mid-write leaves the old
    // snapshot intact instead of a truncated one, because rename(2) is atomic.
    const std::string temp_path = path_ + ".tmp";
    {
        std::ofstream file(temp_path, std::ios::binary | std::ios::trunc);
        if (!file.is_open()) {
            logMessage(LogLevel::Warning, "Could not open '" + temp_path + "' for writing");
            return false;
        }
        file.write(payload.data(), static_cast<std::streamsize>(payload.size()));
        file.flush();
        if (!file.good()) {
            logMessage(LogLevel::Warning, "Write to '" + temp_path + "' failed");
            return false;
        }
    }

    if (std::rename(temp_path.c_str(), path_.c_str()) != 0) {
        logMessage(LogLevel::Warning, std::string("rename() of the snapshot failed: ") +
                                          std::strerror(errno));
        std::remove(temp_path.c_str());
        return false;
    }

    last_save_unix_ms_.store(nowUnixMs(), std::memory_order_relaxed);
    last_save_keys_.store(records.size(), std::memory_order_relaxed);
    kv_.clearDirtyCount();

    logMessage(LogLevel::Notice, "DB saved on disk: " + std::to_string(records.size()) +
                                     " keys -> " + path_);
    return true;
}

bool RdbWriter::saveInBackground() {
    bool expected = false;
    // Refuse rather than queue, exactly like BGSAVE against a running save.
    if (!save_in_progress_.compare_exchange_strong(expected, true)) {
        return false;
    }

    std::thread worker([this] {
        save();
        save_in_progress_.store(false, std::memory_order_relaxed);
    });
    // Detached on purpose: BGSAVE must not block the client that asked for it,
    // and the writer outlives every client (it is owned by main()).
    worker.detach();
    return true;
}

void RdbWriter::startAutoSave(const std::vector<SaveRule>& rules) {
    if (rules.empty()) {
        logMessage(LogLevel::Notice, "No save rules configured, periodic snapshots are off");
        return;
    }
    {
        const std::lock_guard<std::mutex> guard(auto_save_mutex_);
        if (!auto_save_stop_) {
            return;  // already running
        }
        auto_save_stop_ = false;
    }
    auto_save_thread_ = std::thread(&RdbWriter::autoSaveLoop, this, rules);
}

void RdbWriter::stopAutoSave() {
    {
        const std::lock_guard<std::mutex> guard(auto_save_mutex_);
        if (auto_save_stop_) {
            return;
        }
        auto_save_stop_ = true;
    }
    auto_save_cv_.notify_all();
    if (auto_save_thread_.joinable()) {
        auto_save_thread_.join();
    }
}

void RdbWriter::autoSaveLoop(std::vector<SaveRule> rules) {
    using Clock = std::chrono::steady_clock;
    auto last_save = Clock::now();

    for (;;) {
        {
            std::unique_lock<std::mutex> guard(auto_save_mutex_);
            auto_save_cv_.wait_for(guard, std::chrono::seconds(1),
                                   [this] { return auto_save_stop_; });
            if (auto_save_stop_) {
                return;
            }
        }

        // A rule fires when both its clock and its change threshold are met.
        // Several rules are OR-ed: "save 900 1" plus "save 300 10" means a
        // quiet database is snapshotted every 15 minutes, a busy one every 5.
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::seconds>(Clock::now() - last_save).count();
        const uint64_t changes = kv_.dirtyCount();

        for (const SaveRule& rule : rules) {
            if (elapsed >= rule.seconds && changes >= static_cast<uint64_t>(rule.changes) &&
                changes > 0) {
                logMessage(LogLevel::Notice, std::to_string(changes) + " changes in " +
                                                 std::to_string(elapsed) +
                                                 " seconds, saving snapshot");
                save();
                last_save = Clock::now();
                break;
            }
        }
    }
}
