// Handler.hpp - RESP protocol parser (RespParser) and command router (Handler).
//
// Thread safety: RespParser is per-connection state and must NOT be shared -
// each client thread owns one. Handler holds no per-connection state, so a
// single instance is shared by every client thread; its injected dependencies
// are wired once before the accept loop starts and only read afterwards.
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

class KvStoreHandler;
class ListStoreHandler;
class RdbWriter;

/// Incremental RESP reader: bytes go in, whole commands come out.
/// Handles `*N` arrays of `$N` bulk strings, inline commands, and partial reads
/// (a command that has not fully arrived stays buffered until it has).
class RespParser {
public:
    /// Append freshly received bytes to the parse buffer.
    void feed(const char* data, size_t length);

    /// Pop the next complete command; false when more bytes are needed.
    bool next(std::vector<std::string>& out);

    /// True once a malformed frame was seen - the connection must be closed.
    bool hasProtocolError() const;

    /// Description of the protocol violation, for the `-ERR Protocol error` reply.
    const std::string& protocolError() const;

    /// Largest bulk string accepted, mirroring the real Redis 512MB limit.
    static constexpr int64_t MAX_BULK_LENGTH = 512LL * 1024 * 1024;
    /// Largest multibulk element count accepted.
    static constexpr int64_t MAX_MULTIBULK_LENGTH = 1024 * 1024;

private:
    /// Read one CRLF terminated line starting at pos; false when incomplete.
    bool readLine(size_t& pos, std::string& line) const;

    /// Split an inline command on whitespace, honouring double quotes.
    bool splitInline(const std::string& line, std::vector<std::string>& out) const;

    /// Discard already-parsed bytes from the front of the buffer.
    void compact();

    std::string buffer_;
    size_t cursor_ = 0;
    std::string error_;
};

/// Routes a parsed command to the right store and returns a RESP reply.
class Handler {
public:
    Handler();

    /// Provide the live client count reported by INFO (injected by Server).
    void setClientCountProvider(std::function<int()> provider);

    /// Provide the writer used by BGSAVE/SAVE; without it those commands error.
    void setRdbWriter(RdbWriter* writer);

    /// Execute one command and return its RESP-encoded reply.
    std::string handle(const std::vector<std::string>& cmd,
                       KvStoreHandler& kv,
                       ListStoreHandler& list);

    /// True when the command asks the server to close the connection (QUIT).
    static bool isQuitCommand(const std::vector<std::string>& cmd);

    // --- RESP encoders -------------------------------------------------------
    /// `+str\r\n`
    static std::string simpleString(const std::string& value);
    /// `-ERR message\r\n`
    static std::string error(const std::string& message);
    /// `:42\r\n`
    static std::string integer(int64_t value);
    /// `$3\r\nfoo\r\n`
    static std::string bulkString(const std::string& value);
    /// `$-1\r\n`
    static std::string nullBulk();
    /// `*N\r\n` followed by each element as a bulk string.
    static std::string array(const std::vector<std::string>& values);

private:
    /// INFO payload: server, clients, memory, stats and keyspace sections.
    std::string buildInfo(KvStoreHandler& kv, ListStoreHandler& list) const;

    /// CONFIG GET reply for one glob pattern over the loaded directives.
    std::string configGet(const std::string& pattern) const;

    std::function<int()> client_count_provider_;
    RdbWriter* rdb_writer_ = nullptr;  // not owned; lifetime outlives the server
    std::chrono::steady_clock::time_point start_time_;
};
