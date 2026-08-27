#include "Handler.hpp"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <sstream>
#include <unistd.h>

#include "Config.hpp"
#include "KvStoreHandler.hpp"
#include "ListStoreHandler.hpp"
#include "RdbWriter.hpp"

#ifndef MINIREDIS_VERSION
#define MINIREDIS_VERSION "1.0.0"
#endif

namespace {

/// Lowercase a copy - command names arrive in whatever case the client used.
std::string toLower(std::string text) {
    std::transform(text.begin(), text.end(), text.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return text;
}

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

/// `-ERR wrong number of arguments for 'get' command`
std::string wrongArity(const std::string& command) {
    return Handler::error("wrong number of arguments for '" + command + "' command");
}

/// Redis' canonical integer parse failure message.
std::string notAnInteger() {
    return Handler::error("value is not an integer or out of range");
}

/// Redis' canonical cross-type access failure message.
std::string wrongType() {
    return Handler::error("WRONGTYPE Operation against a key holding the wrong kind of value");
}

/// Glob match limited to what CONFIG GET needs (`*`, `?` and literals).
bool simpleGlob(const std::string& pattern, const std::string& text) {
    if (pattern == "*") {
        return true;
    }
    size_t p = 0;
    size_t t = 0;
    size_t star = std::string::npos;
    size_t backtrack = 0;

    while (t < text.size()) {
        if (p < pattern.size() && (pattern[p] == '?' || pattern[p] == text[t])) {
            ++p;
            ++t;
        } else if (p < pattern.size() && pattern[p] == '*') {
            star = p++;
            backtrack = t;
        } else if (star != std::string::npos) {
            p = star + 1;
            t = ++backtrack;
        } else {
            return false;
        }
    }
    while (p < pattern.size() && pattern[p] == '*') {
        ++p;
    }
    return p == pattern.size();
}

}  // namespace

// ---------------------------------------------------------------------------
// RespParser
// ---------------------------------------------------------------------------

void RespParser::feed(const char* data, size_t length) {
    buffer_.append(data, length);
}

bool RespParser::hasProtocolError() const {
    return !error_.empty();
}

const std::string& RespParser::protocolError() const {
    return error_;
}

void RespParser::compact() {
    // Only pay for the memmove once a meaningful prefix has been consumed.
    if (cursor_ == 0) {
        return;
    }
    if (cursor_ == buffer_.size()) {
        buffer_.clear();
        cursor_ = 0;
    } else if (cursor_ >= 64 * 1024) {
        buffer_.erase(0, cursor_);
        cursor_ = 0;
    }
}

bool RespParser::readLine(size_t& pos, std::string& line) const {
    const size_t newline = buffer_.find('\n', pos);
    if (newline == std::string::npos) {
        return false;  // partial read: wait for more bytes
    }
    size_t end = newline;
    if (end > pos && buffer_[end - 1] == '\r') {
        --end;
    }
    line.assign(buffer_, pos, end - pos);
    pos = newline + 1;
    return true;
}

bool RespParser::splitInline(const std::string& line, std::vector<std::string>& out) const {
    std::string token;
    bool in_token = false;
    bool in_quotes = false;

    for (size_t i = 0; i < line.size(); ++i) {
        const char c = line[i];
        if (in_quotes) {
            if (c == '\\' && i + 1 < line.size()) {
                token.push_back(line[++i]);
            } else if (c == '"') {
                in_quotes = false;
            } else {
                token.push_back(c);
            }
            continue;
        }
        if (std::isspace(static_cast<unsigned char>(c))) {
            if (in_token) {
                out.push_back(token);
                token.clear();
                in_token = false;
            }
            continue;
        }
        if (c == '"') {
            in_quotes = true;
            in_token = true;
            continue;
        }
        token.push_back(c);
        in_token = true;
    }

    if (in_quotes) {
        return false;  // unbalanced quotes
    }
    if (in_token) {
        out.push_back(token);
    }
    return true;
}

bool RespParser::next(std::vector<std::string>& out) {
    if (hasProtocolError()) {
        return false;
    }

    out.clear();
    size_t pos = cursor_;

    // Tolerate stray CRLFs between commands.
    while (pos < buffer_.size() && (buffer_[pos] == '\r' || buffer_[pos] == '\n')) {
        ++pos;
    }
    if (pos >= buffer_.size()) {
        cursor_ = pos;
        compact();
        return false;
    }

    if (buffer_[pos] != '*') {
        // Inline command, e.g. what `telnet` or `nc` sends: "SET foo bar\r\n".
        std::string line;
        if (!readLine(pos, line)) {
            return false;
        }
        if (!splitInline(line, out)) {
            error_ = "unbalanced quotes in request";
            return false;
        }
        cursor_ = pos;
        compact();
        return true;
    }

    // RESP array: *N\r\n followed by N bulk strings.
    std::string header;
    if (!readLine(pos, header)) {
        return false;
    }

    int64_t element_count = 0;
    if (!parseInt64(header.substr(1), element_count)) {
        error_ = "invalid multibulk length";
        return false;
    }
    if (element_count > MAX_MULTIBULK_LENGTH) {
        error_ = "invalid multibulk length";
        return false;
    }
    if (element_count <= 0) {
        // *0 (empty pipeline slot) and *-1 (null array): consume and report an
        // empty command, which the server loop simply skips.
        cursor_ = pos;
        compact();
        return true;
    }

    std::vector<std::string> parsed;
    parsed.reserve(static_cast<size_t>(element_count));

    for (int64_t i = 0; i < element_count; ++i) {
        std::string bulk_header;
        if (!readLine(pos, bulk_header)) {
            return false;  // incomplete: cursor_ untouched, retry after more bytes
        }
        if (bulk_header.empty() || bulk_header[0] != '$') {
            error_ = "expected '$', got something else";
            return false;
        }

        int64_t bulk_length = 0;
        if (!parseInt64(bulk_header.substr(1), bulk_length) || bulk_length < 0 ||
            bulk_length > MAX_BULK_LENGTH) {
            error_ = "invalid bulk length";
            return false;
        }

        const size_t needed = static_cast<size_t>(bulk_length) + 2;  // payload + CRLF
        if (buffer_.size() - pos < needed) {
            return false;  // partial read
        }
        parsed.emplace_back(buffer_, pos, static_cast<size_t>(bulk_length));
        pos += needed;
    }

    out = std::move(parsed);
    cursor_ = pos;
    compact();
    return true;
}

// ---------------------------------------------------------------------------
// RESP encoders
// ---------------------------------------------------------------------------

std::string Handler::simpleString(const std::string& value) {
    return "+" + value + "\r\n";
}

std::string Handler::error(const std::string& message) {
    // Callers pass either a bare message ("syntax error"), which gets the
    // default "ERR" code, or one that already opens with its own SHOUTED code
    // ("WRONGTYPE ...", "OOM ..."), which is passed through untouched.
    const size_t first_space = message.find(' ');
    if (first_space != std::string::npos && first_space > 1) {
        const std::string first_word = message.substr(0, first_space);
        const bool is_code = std::all_of(first_word.begin(), first_word.end(), [](char c) {
            return std::isupper(static_cast<unsigned char>(c)) != 0;
        });
        if (is_code) {
            return "-" + message + "\r\n";
        }
    }
    return "-ERR " + message + "\r\n";
}

std::string Handler::integer(int64_t value) {
    return ":" + std::to_string(value) + "\r\n";
}

std::string Handler::bulkString(const std::string& value) {
    return "$" + std::to_string(value.size()) + "\r\n" + value + "\r\n";
}

std::string Handler::nullBulk() {
    return "$-1\r\n";
}

std::string Handler::array(const std::vector<std::string>& values) {
    std::string out = "*" + std::to_string(values.size()) + "\r\n";
    for (const std::string& value : values) {
        out += bulkString(value);
    }
    return out;
}

// ---------------------------------------------------------------------------
// Handler
// ---------------------------------------------------------------------------

Handler::Handler() : start_time_(std::chrono::steady_clock::now()) {}

void Handler::setClientCountProvider(std::function<int()> provider) {
    client_count_provider_ = std::move(provider);
}

void Handler::setRdbWriter(RdbWriter* writer) {
    rdb_writer_ = writer;
}

bool Handler::isQuitCommand(const std::vector<std::string>& cmd) {
    return !cmd.empty() && toLower(cmd.front()) == "quit";
}

std::string Handler::configGet(const std::string& pattern) const {
    std::vector<std::string> flat;
    for (const auto& [key, value] : Config::instance().getAllRaw()) {
        if (simpleGlob(pattern, key)) {
            flat.push_back(key);
            flat.push_back(value);
        }
    }
    return array(flat);
}

std::string Handler::buildInfo(KvStoreHandler& kv, ListStoreHandler& list) const {
    const Config& config = Config::instance();
    const auto uptime = std::chrono::duration_cast<std::chrono::seconds>(
                            std::chrono::steady_clock::now() - start_time_)
                            .count();

    const uint64_t hits = kv.hits.load(std::memory_order_relaxed);
    const uint64_t misses = kv.misses.load(std::memory_order_relaxed);
    const int clients = client_count_provider_ ? client_count_provider_() : 0;

    std::ostringstream out;
    out << "# Server\r\n"
        << "redis_version:" << MINIREDIS_VERSION << "\r\n"
        << "miniredis_version:" << MINIREDIS_VERSION << "\r\n"
        << "process_id:" << static_cast<long>(::getpid()) << "\r\n"
        << "tcp_port:" << config.getPort() << "\r\n"
        << "uptime_in_seconds:" << uptime << "\r\n"
        << "config_file:" << config.getConfigPath() << "\r\n"
        << "\r\n# Clients\r\n"
        << "connected_clients:" << clients << "\r\n"
        << "\r\n# Memory\r\n"
        << "used_memory:" << kv.usedMemory() << "\r\n"
        << "maxmemory:" << kv.maxMemory() << "\r\n"
        << "maxmemory_policy:" << kv.evictionPolicy() << "\r\n"
        << "\r\n# Persistence\r\n"
        << "rdb_changes_since_last_save:" << kv.dirtyCount() << "\r\n"
        << "rdb_bgsave_in_progress:" << (rdb_writer_ && rdb_writer_->isSaveInProgress() ? 1 : 0)
        << "\r\n"
        << "rdb_last_save_time:"
        << (rdb_writer_ ? rdb_writer_->lastSaveUnixMs() / 1000 : 0) << "\r\n"
        << "\r\n# Stats\r\n"
        << "total_commands_processed:" << kv.total_commands.load(std::memory_order_relaxed)
        << "\r\n"
        << "keyspace_hits:" << hits << "\r\n"
        << "keyspace_misses:" << misses << "\r\n"
        << "evicted_keys:" << kv.evictions.load(std::memory_order_relaxed) << "\r\n"
        << "\r\n# Keyspace\r\n"
        << "db0:keys=" << (kv.size() + list.size()) << ",strings=" << kv.size()
        << ",lists=" << list.size() << "\r\n";

    return bulkString(out.str());
}

std::string Handler::handle(const std::vector<std::string>& cmd,
                            KvStoreHandler& kv,
                            ListStoreHandler& list) {
    if (cmd.empty()) {
        return {};
    }

    kv.total_commands.fetch_add(1, std::memory_order_relaxed);
    const std::string name = toLower(cmd.front());
    const size_t argc = cmd.size();

    // --- Connection / introspection -----------------------------------------
    if (name == "ping") {
        if (argc == 1) {
            return simpleString("PONG");
        }
        if (argc == 2) {
            return bulkString(cmd[1]);
        }
        return wrongArity("ping");
    }

    if (name == "echo") {
        if (argc != 2) {
            return wrongArity("echo");
        }
        return bulkString(cmd[1]);
    }

    if (name == "quit") {
        return simpleString("OK");  // the server loop closes the socket after this
    }

    if (name == "select") {
        // Single database only; accept index 0 so redis-cli's SELECT works.
        if (argc != 2) {
            return wrongArity("select");
        }
        int64_t index = 0;
        if (!parseInt64(cmd[1], index)) {
            return notAnInteger();
        }
        if (index != 0) {
            return error("DB index is out of range");
        }
        return simpleString("OK");
    }

    if (name == "command") {
        // redis-cli sends COMMAND DOCS on connect; an empty array is a valid answer.
        return array({});
    }

    if (name == "client") {
        // CLIENT SETINFO/SETNAME chatter from modern clients: acknowledge it.
        if (argc >= 2 && toLower(cmd[1]) == "getname") {
            return nullBulk();
        }
        return simpleString("OK");
    }

    if (name == "config") {
        if (argc >= 3 && toLower(cmd[1]) == "get") {
            return configGet(cmd[2]);
        }
        if (argc >= 2 && toLower(cmd[1]) == "set") {
            return error("CONFIG SET is not supported by MiniRedis");
        }
        return error("unknown CONFIG subcommand");
    }

    if (name == "info") {
        return buildInfo(kv, list);
    }

    if (name == "dbsize") {
        return integer(static_cast<int64_t>(kv.size() + list.size()));
    }

    if (name == "type") {
        if (argc != 2) {
            return wrongArity("type");
        }
        if (kv.exists(cmd[1])) {
            return simpleString("string");
        }
        if (list.exists(cmd[1])) {
            return simpleString("list");
        }
        return simpleString("none");
    }

    // --- Persistence ---------------------------------------------------------
    if (name == "save") {
        if (rdb_writer_ == nullptr) {
            return error("persistence is not configured");
        }
        return rdb_writer_->save() ? simpleString("OK") : error("failed to write the RDB file");
    }

    if (name == "bgsave") {
        if (rdb_writer_ == nullptr) {
            return error("persistence is not configured");
        }
        if (!rdb_writer_->saveInBackground()) {
            return error("Background save already in progress");
        }
        return simpleString("Background saving started");
    }

    // --- String commands -----------------------------------------------------
    if (name == "set") {
        if (argc < 3) {
            return wrongArity("set");
        }

        std::optional<std::chrono::milliseconds> ttl;
        for (size_t i = 3; i < argc; ++i) {
            const std::string option = toLower(cmd[i]);
            if ((option == "ex" || option == "px") && i + 1 < argc) {
                int64_t amount = 0;
                if (!parseInt64(cmd[i + 1], amount)) {
                    return notAnInteger();
                }
                if (amount <= 0) {
                    return error("invalid expire time in 'set' command");
                }
                ttl = option == "ex" ? std::chrono::milliseconds(amount * 1000)
                                     : std::chrono::milliseconds(amount);
                ++i;
                continue;
            }
            return error("syntax error");
        }

        // SET replaces a key of any type, so a same-named list has to go.
        list.del(cmd[1]);
        if (kv.set(cmd[1], cmd[2], ttl) == WriteStatus::OutOfMemory) {
            return error("OOM command not allowed when used memory > 'maxmemory'");
        }
        return simpleString("OK");
    }

    if (name == "get") {
        if (argc != 2) {
            return wrongArity("get");
        }
        if (list.exists(cmd[1])) {
            return wrongType();
        }
        const std::optional<std::string> value = kv.get(cmd[1]);
        return value ? bulkString(*value) : nullBulk();
    }

    if (name == "del") {
        if (argc < 2) {
            return wrongArity("del");
        }
        const std::vector<std::string> keys(cmd.begin() + 1, cmd.end());
        size_t removed = kv.del(keys);
        for (const std::string& key : keys) {
            if (list.del(key)) {
                ++removed;
            }
        }
        return integer(static_cast<int64_t>(removed));
    }

    if (name == "exists") {
        if (argc < 2) {
            return wrongArity("exists");
        }
        int64_t found = 0;
        for (size_t i = 1; i < argc; ++i) {
            if (kv.exists(cmd[i]) || list.exists(cmd[i])) {
                ++found;
            }
        }
        return integer(found);
    }

    if (name == "incr" || name == "decr" || name == "incrby") {
        const bool by = name == "incrby";
        if ((by && argc != 3) || (!by && argc != 2)) {
            return wrongArity(name);
        }
        if (list.exists(cmd[1])) {
            return wrongType();
        }

        int64_t delta = name == "decr" ? -1 : 1;
        if (by && !parseInt64(cmd[2], delta)) {
            return notAnInteger();
        }

        int64_t result = 0;
        switch (kv.incrBy(cmd[1], delta, result)) {
            case NumericStatus::Ok:
                return integer(result);
            case NumericStatus::NotAnInteger:
                return notAnInteger();
            case NumericStatus::Overflow:
                return error("increment or decrement would overflow");
        }
        return error("unexpected numeric status");
    }

    if (name == "keys") {
        if (argc != 2) {
            return wrongArity("keys");
        }
        std::vector<std::string> matched = kv.keys(cmd[1]);
        for (const std::string& key : list.keys()) {
            if (cmd[1] == "*" || simpleGlob(cmd[1], key)) {
                matched.push_back(key);
            }
        }
        return array(matched);
    }

    if (name == "ttl") {
        if (argc != 2) {
            return wrongArity("ttl");
        }
        const int64_t remaining = kv.ttl(cmd[1]);
        // Lists carry no expiry in MiniRedis, so an existing list reports -1.
        if (remaining == -2 && list.exists(cmd[1])) {
            return integer(-1);
        }
        return integer(remaining);
    }

    if (name == "persist") {
        if (argc != 2) {
            return wrongArity("persist");
        }
        return integer(kv.persist(cmd[1]) ? 1 : 0);
    }

    if (name == "flushall") {
        kv.flushAll();
        list.clear();
        return simpleString("OK");
    }

    // --- List commands -------------------------------------------------------
    if (name == "lpush" || name == "rpush") {
        if (argc < 3) {
            return wrongArity(name);
        }
        if (kv.exists(cmd[1])) {
            return wrongType();
        }
        const std::vector<std::string> elements(cmd.begin() + 2, cmd.end());
        const size_t length =
            name == "lpush" ? list.lpush(cmd[1], elements) : list.rpush(cmd[1], elements);
        return integer(static_cast<int64_t>(length));
    }

    if (name == "lpop" || name == "rpop") {
        if (argc != 2) {
            return wrongArity(name);
        }
        if (kv.exists(cmd[1])) {
            return wrongType();
        }
        const std::optional<std::string> value =
            name == "lpop" ? list.lpop(cmd[1]) : list.rpop(cmd[1]);
        return value ? bulkString(*value) : nullBulk();
    }

    if (name == "llen") {
        if (argc != 2) {
            return wrongArity("llen");
        }
        if (kv.exists(cmd[1])) {
            return wrongType();
        }
        return integer(static_cast<int64_t>(list.llen(cmd[1])));
    }

    if (name == "lrange") {
        if (argc != 4) {
            return wrongArity("lrange");
        }
        if (kv.exists(cmd[1])) {
            return wrongType();
        }
        int64_t start = 0;
        int64_t stop = 0;
        if (!parseInt64(cmd[2], start) || !parseInt64(cmd[3], stop)) {
            return notAnInteger();
        }
        return array(list.lrange(cmd[1], start, stop));
    }

    return error("unknown command");
}
