#include "Config.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>

namespace {

/// Lowercase a copy of the input - directives are case-insensitive.
std::string toLower(std::string text) {
    std::transform(text.begin(), text.end(), text.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return text;
}

/// Trim ASCII whitespace from both ends.
std::string trim(const std::string& text) {
    const auto begin = text.find_first_not_of(" \t\r\n");
    if (begin == std::string::npos) {
        return {};
    }
    const auto end = text.find_last_not_of(" \t\r\n");
    return text.substr(begin, end - begin + 1);
}

/// Split on runs of whitespace.
std::vector<std::string> tokenize(const std::string& line) {
    std::vector<std::string> tokens;
    std::istringstream stream(line);
    std::string token;
    while (stream >> token) {
        tokens.push_back(token);
    }
    return tokens;
}

/// Parse "100mb", "512kb", "1gb" or a plain byte count; false when malformed.
bool parseMemory(const std::string& text, size_t& out) {
    const std::string lowered = toLower(trim(text));
    if (lowered.empty()) {
        return false;
    }

    size_t digits = 0;
    while (digits < lowered.size() && std::isdigit(static_cast<unsigned char>(lowered[digits]))) {
        ++digits;
    }
    if (digits == 0) {
        return false;
    }

    const std::string suffix = lowered.substr(digits);
    size_t multiplier = 1;
    if (suffix.empty() || suffix == "b") {
        multiplier = 1;
    } else if (suffix == "k") {
        multiplier = 1000;
    } else if (suffix == "kb") {
        multiplier = 1024;
    } else if (suffix == "m") {
        multiplier = 1000ull * 1000;
    } else if (suffix == "mb") {
        multiplier = 1024ull * 1024;
    } else if (suffix == "g") {
        multiplier = 1000ull * 1000 * 1000;
    } else if (suffix == "gb") {
        multiplier = 1024ull * 1024 * 1024;
    } else {
        return false;
    }

    const unsigned long long amount = std::strtoull(lowered.substr(0, digits).c_str(), nullptr, 10);
    out = static_cast<size_t>(amount) * multiplier;
    return true;
}

/// Parse a decimal integer that must consume the whole token.
bool parseInt(const std::string& text, int& out) {
    if (text.empty()) {
        return false;
    }
    char* end = nullptr;
    const long value = std::strtol(text.c_str(), &end, 10);
    if (end == nullptr || *end != '\0') {
        return false;
    }
    out = static_cast<int>(value);
    return true;
}

/// Serialise a level for log line prefixes.
const char* levelName(LogLevel level) {
    switch (level) {
        case LogLevel::Debug:   return "debug";
        case LogLevel::Notice:  return "notice";
        case LogLevel::Warning: return "warning";
    }
    return "notice";
}

/// Serialises writes to stdout so interleaved threads produce whole lines.
std::mutex& logMutex() {
    static std::mutex mutex;
    return mutex;
}

}  // namespace

void logMessage(LogLevel level, const std::string& message) {
    // The configured level acts as a floor: `loglevel warning` hides notices.
    if (static_cast<int>(level) < static_cast<int>(Config::instance().getLogLevel())) {
        return;
    }

    const auto now = std::chrono::system_clock::now();
    const auto seconds = std::chrono::system_clock::to_time_t(now);
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                            now.time_since_epoch()) % std::chrono::seconds(1);

    std::tm broken{};
    ::localtime_r(&seconds, &broken);

    char stamp[32];
    std::snprintf(stamp, sizeof(stamp), "%02d %02d:%02d:%02d.%03d",
                  broken.tm_mday, broken.tm_hour, broken.tm_min, broken.tm_sec,
                  static_cast<int>(millis.count()));

    const std::lock_guard<std::mutex> guard(logMutex());
    std::cout << stamp << " [" << levelName(level) << "] " << message << '\n' << std::flush;
}

Config& Config::instance() {
    // Function-local static: initialised on first use, thread-safe in C++11 and up.
    static Config config;
    return config;
}

void Config::load(const std::string& path) {
    std::ifstream file(path);
    if (!file.is_open()) {
        logMessage(LogLevel::Warning,
                   "Config file '" + path + "' not found, continuing with defaults");
        return;
    }

    config_path_ = path;
    std::string line;
    int line_number = 0;

    while (std::getline(file, line)) {
        ++line_number;
        const std::string trimmed = trim(line);
        if (trimmed.empty() || trimmed[0] == '#') {
            continue;
        }

        std::vector<std::string> tokens = tokenize(trimmed);
        if (tokens.size() < 2) {
            logMessage(LogLevel::Warning, "Config line " + std::to_string(line_number) +
                                              ": directive '" + tokens.front() + "' has no value");
            continue;
        }

        const std::string key = toLower(tokens.front());
        const std::vector<std::string> args(tokens.begin() + 1, tokens.end());

        std::string raw_value;
        for (size_t i = 0; i < args.size(); ++i) {
            if (i > 0) {
                raw_value += ' ';
            }
            raw_value += args[i];
        }

        applyDirective(key, args, raw_value, line_number);
    }
}

void Config::applyDirective(const std::string& key,
                            const std::vector<std::string>& args,
                            const std::string& raw_value,
                            int line_number) {
    bool recognised = true;

    if (key == "port") {
        int port = 0;
        if (parseInt(args.front(), port) && port > 0 && port <= 65535) {
            port_ = port;
        } else {
            logMessage(LogLevel::Warning, "Config line " + std::to_string(line_number) +
                                              ": invalid port '" + args.front() + "'");
        }
    } else if (key == "maxmemory") {
        size_t bytes = 0;
        if (parseMemory(args.front(), bytes)) {
            max_memory_bytes_ = bytes;
        } else {
            logMessage(LogLevel::Warning, "Config line " + std::to_string(line_number) +
                                              ": invalid maxmemory '" + args.front() + "'");
        }
    } else if (key == "maxmemory-policy") {
        const std::string policy = toLower(args.front());
        if (policy == "allkeys-lru" || policy == "noeviction") {
            eviction_policy_ = policy;
        } else {
            logMessage(LogLevel::Warning, "Config line " + std::to_string(line_number) +
                                              ": unsupported maxmemory-policy '" + policy +
                                              "', keeping '" + eviction_policy_ + "'");
        }
    } else if (key == "save") {
        int seconds = 0;
        int changes = 0;
        if (args.size() >= 2 && parseInt(args[0], seconds) && parseInt(args[1], changes) &&
            seconds > 0 && changes >= 0) {
            save_rules_.push_back(SaveRule{seconds, changes});
        } else if (args.size() == 1 && args.front() == "\"\"") {
            save_rules_.clear();  // `save ""` disables snapshots, as in real Redis
        } else {
            logMessage(LogLevel::Warning,
                       "Config line " + std::to_string(line_number) + ": invalid save rule");
        }
    } else if (key == "loglevel") {
        const std::string level = toLower(args.front());
        if (level == "debug") {
            log_level_ = LogLevel::Debug;
        } else if (level == "notice") {
            log_level_ = LogLevel::Notice;
        } else if (level == "warning") {
            log_level_ = LogLevel::Warning;
        } else {
            logMessage(LogLevel::Warning, "Config line " + std::to_string(line_number) +
                                              ": unknown loglevel '" + level + "'");
        }
    } else if (key == "dbfilename") {
        db_filename_ = args.front();
    } else {
        recognised = false;
        logMessage(LogLevel::Warning, "Config line " + std::to_string(line_number) +
                                          ": unknown directive '" + key + "', ignored");
    }

    if (recognised) {
        // `save` may legitimately appear several times, so append rather than replace.
        if (key == "save") {
            for (auto& entry : raw_directives_) {
                if (entry.first == "save") {
                    entry.second += " " + raw_value;
                    return;
                }
            }
        }
        raw_directives_.emplace_back(key, raw_value);
    }
}

int Config::getPort() const {
    return port_;
}

size_t Config::getMaxMemoryBytes() const {
    return max_memory_bytes_;
}

std::string Config::getEvictionPolicy() const {
    return eviction_policy_;
}

bool Config::isSaveEnabled() const {
    return !save_rules_.empty();
}

const std::vector<SaveRule>& Config::getSaveRules() const {
    return save_rules_;
}

LogLevel Config::getLogLevel() const {
    return log_level_;
}

std::string Config::getDbFilename() const {
    return db_filename_;
}

std::string Config::getConfigPath() const {
    return config_path_;
}

std::optional<std::string> Config::getRaw(const std::string& key) const {
    const std::string wanted = toLower(key);
    for (const auto& [name, value] : raw_directives_) {
        if (name == wanted) {
            return value;
        }
    }
    return std::nullopt;
}

std::vector<std::pair<std::string, std::string>> Config::getAllRaw() const {
    return raw_directives_;
}

std::string Config::describeMaxMemory() const {
    if (max_memory_bytes_ == 0) {
        return "unlimited";
    }
    constexpr size_t KB = 1024;
    constexpr size_t MB = KB * 1024;
    constexpr size_t GB = MB * 1024;

    std::ostringstream out;
    if (max_memory_bytes_ >= GB && max_memory_bytes_ % GB == 0) {
        out << max_memory_bytes_ / GB << "GB";
    } else if (max_memory_bytes_ >= MB && max_memory_bytes_ % MB == 0) {
        out << max_memory_bytes_ / MB << "MB";
    } else if (max_memory_bytes_ >= KB && max_memory_bytes_ % KB == 0) {
        out << max_memory_bytes_ / KB << "KB";
    } else {
        out << max_memory_bytes_ << "B";
    }
    return out.str();
}
