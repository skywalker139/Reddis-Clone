// Config.hpp - `redis.conf` style configuration parser.
//
// Config is a process-wide singleton: it is loaded exactly once from main()
// before any worker thread exists, and is read-only from that point on.
// Thread safety: load() is NOT thread-safe and must be called before the
// server starts; every getter is const and safe to call from any thread.
#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <utility>
#include <vector>

/// One `save <seconds> <changes>` directive from the config file.
struct SaveRule {
    int seconds = 0;
    int changes = 0;
};

/// Log verbosity, mapped from the `loglevel` directive.
enum class LogLevel { Debug, Notice, Warning };

/// Timestamped, thread-safe log line; suppressed when below the configured level.
void logMessage(LogLevel level, const std::string& message);

class Config {
public:
    /// Access the process-wide configuration instance.
    static Config& instance();

    /// Parse a redis.conf style file; unknown directives are warned about and skipped.
    void load(const std::string& path);

    /// TCP port the server listens on (default 6379).
    int getPort() const;

    /// Memory ceiling for the key-value store in bytes; 0 means unlimited.
    size_t getMaxMemoryBytes() const;

    /// Eviction policy name: "allkeys-lru" or "noeviction".
    std::string getEvictionPolicy() const;

    /// True when at least one `save` rule is configured (periodic snapshots on).
    bool isSaveEnabled() const;

    /// All configured `save <seconds> <changes>` rules, in file order.
    const std::vector<SaveRule>& getSaveRules() const;

    /// Configured log verbosity.
    LogLevel getLogLevel() const;

    /// RDB snapshot file name (default "dump.rdb").
    std::string getDbFilename() const;

    /// Path the configuration was loaded from, empty when defaults are in use.
    std::string getConfigPath() const;

    /// Raw directive value as written in the file, for the CONFIG GET command.
    std::optional<std::string> getRaw(const std::string& key) const;

    /// Every raw directive as (key, value) pairs, for CONFIG GET *.
    std::vector<std::pair<std::string, std::string>> getAllRaw() const;

    /// Human readable form of maxmemory, e.g. "100MB" or "unlimited".
    std::string describeMaxMemory() const;

    Config(const Config&) = delete;
    Config& operator=(const Config&) = delete;

private:
    Config() = default;

    /// Apply a single `key value...` directive parsed from the file.
    void applyDirective(const std::string& key,
                        const std::vector<std::string>& args,
                        const std::string& raw_value,
                        int line_number);

    int port_ = 6379;
    size_t max_memory_bytes_ = 0;  // 0 == unlimited
    std::string eviction_policy_ = "noeviction";
    std::vector<SaveRule> save_rules_;
    LogLevel log_level_ = LogLevel::Notice;
    std::string db_filename_ = "dump.rdb";
    std::string config_path_;
    std::vector<std::pair<std::string, std::string>> raw_directives_;
};
