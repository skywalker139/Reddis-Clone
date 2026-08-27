#include "RdbReader.hpp"

#include <cstdint>
#include <cstring>
#include <fstream>
#include <utility>
#include <vector>

#include "Config.hpp"
#include "KvStoreHandler.hpp"
#include "RdbWriter.hpp"

namespace {

/// Decode a little-endian unsigned integer of the given width.
uint64_t readLittleEndian(const unsigned char* bytes, size_t width) {
    uint64_t value = 0;
    for (size_t byte = 0; byte < width; ++byte) {
        value |= static_cast<uint64_t>(bytes[byte]) << (8 * byte);
    }
    return value;
}

}  // namespace

RdbReader::RdbReader(KvStoreHandler& kv, std::string path) : kv_(kv), path_(std::move(path)) {}

const std::string& RdbReader::path() const {
    return path_;
}

size_t RdbReader::skippedExpired() const {
    return skipped_expired_;
}

std::optional<size_t> RdbReader::load() {
    skipped_expired_ = 0;

    std::ifstream file(path_, std::ios::binary);
    if (!file.is_open()) {
        return std::nullopt;  // no snapshot yet: a normal first start
    }

    const std::string magic(RdbWriter::MAGIC);
    std::vector<char> header(magic.size());
    file.read(header.data(), static_cast<std::streamsize>(header.size()));
    if (file.gcount() != static_cast<std::streamsize>(magic.size()) ||
        std::memcmp(header.data(), magic.data(), magic.size()) != 0) {
        logMessage(LogLevel::Warning, "'" + path_ + "' is not a MiniRedis snapshot, ignoring it");
        return std::nullopt;
    }

    char version = 0;
    file.read(&version, 1);
    if (file.gcount() != 1 || static_cast<uint8_t>(version) != RdbWriter::VERSION) {
        logMessage(LogLevel::Warning, "Unsupported RDB version " +
                                          std::to_string(static_cast<int>(version)) +
                                          " in '" + path_ + "', ignoring it");
        return std::nullopt;
    }

    size_t loaded = 0;

    for (;;) {
        unsigned char length_bytes[4] = {0, 0, 0, 0};
        file.read(reinterpret_cast<char*>(length_bytes), 4);
        if (file.gcount() == 0) {
            break;  // clean end of file, even without the marker
        }
        if (file.gcount() != 4) {
            logMessage(LogLevel::Warning, "Truncated record in '" + path_ + "'");
            break;
        }

        // The EOF marker occupies the slot where a key length would be. It is
        // checked first; "EOF\n" as a length would be a ~172MB key, which the
        // MAX_FIELD_BYTES ceiling rejects anyway.
        if (std::memcmp(length_bytes, RdbWriter::EOF_MARKER, 4) == 0) {
            break;
        }

        const uint64_t key_length = readLittleEndian(length_bytes, 4);
        if (key_length > MAX_FIELD_BYTES) {
            logMessage(LogLevel::Warning, "Implausible key length in '" + path_ + "', stopping");
            break;
        }

        std::string key(static_cast<size_t>(key_length), '\0');
        file.read(key.data(), static_cast<std::streamsize>(key_length));
        if (file.gcount() != static_cast<std::streamsize>(key_length)) {
            logMessage(LogLevel::Warning, "Truncated key in '" + path_ + "'");
            break;
        }

        unsigned char value_length_bytes[4] = {0, 0, 0, 0};
        file.read(reinterpret_cast<char*>(value_length_bytes), 4);
        if (file.gcount() != 4) {
            logMessage(LogLevel::Warning, "Truncated value length in '" + path_ + "'");
            break;
        }
        const uint64_t value_length = readLittleEndian(value_length_bytes, 4);
        if (value_length > MAX_FIELD_BYTES) {
            logMessage(LogLevel::Warning, "Implausible value length in '" + path_ + "', stopping");
            break;
        }

        std::string value(static_cast<size_t>(value_length), '\0');
        file.read(value.data(), static_cast<std::streamsize>(value_length));
        if (file.gcount() != static_cast<std::streamsize>(value_length)) {
            logMessage(LogLevel::Warning, "Truncated value in '" + path_ + "'");
            break;
        }

        char has_expiry = 0;
        file.read(&has_expiry, 1);
        if (file.gcount() != 1) {
            logMessage(LogLevel::Warning, "Truncated expiry flag in '" + path_ + "'");
            break;
        }

        unsigned char expiry_bytes[8] = {0};
        file.read(reinterpret_cast<char*>(expiry_bytes), 8);
        if (file.gcount() != 8) {
            logMessage(LogLevel::Warning, "Truncated expiry stamp in '" + path_ + "'");
            break;
        }

        KvRecord record;
        record.key = std::move(key);
        record.value = std::move(value);
        record.has_expiry = has_expiry != 0;
        record.expiry_unix_ms = static_cast<int64_t>(readLittleEndian(expiry_bytes, 8));

        // Skip keys whose deadline passed while the server was down.
        if (kv_.importRecord(record)) {
            ++loaded;
        } else {
            ++skipped_expired_;
        }
    }

    logMessage(LogLevel::Notice, "Loaded " + std::to_string(loaded) + " keys from '" + path_ +
                                     "' (" + std::to_string(skipped_expired_) +
                                     " expired keys skipped)");
    return loaded;
}
