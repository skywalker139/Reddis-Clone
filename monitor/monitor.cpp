// monitor.cpp - optional ncurses dashboard for a running MiniRedis server.
//
// This is the source behind the optional `monitor` CMake target (the one that
// links ncurses). It is a plain RESP client: it opens one connection, polls
// INFO twice a second, and renders the counters plus a derived ops/sec rate.
// Press q to quit.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <string>
#include <vector>

// ncurses.h comes LAST on purpose. It defines erase(), refresh(), timeout(),
// getch() and friends as function-like macros, which collide with member
// functions of the standard library (std::string::erase being the obvious
// casualty) if any C++ header is parsed after it.
#include <ncurses.h>

namespace {

constexpr const char* DEFAULT_HOST = "127.0.0.1";
constexpr int DEFAULT_PORT = 6379;
constexpr int POLL_INTERVAL_MS = 500;

/// Open a TCP connection to the server, or -1 on failure.
int connectTo(const std::string& host, int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }
    int nodelay = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = ::htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &address.sin_addr) != 1) {
        ::close(fd);
        return -1;
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

/// Send INFO and return the payload of the bulk string reply.
bool fetchInfo(int fd, std::string& payload) {
    static const std::string request = "*1\r\n$4\r\nINFO\r\n";
    size_t sent = 0;
    while (sent < request.size()) {
        const ssize_t written =
            ::send(fd, request.data() + sent, request.size() - sent, MSG_NOSIGNAL);
        if (written <= 0) {
            if (written < 0 && errno == EINTR) {
                continue;
            }
            return false;
        }
        sent += static_cast<size_t>(written);
    }

    // Read the "$<len>\r\n" header, then exactly len bytes plus the trailing CRLF.
    std::string buffer;
    char chunk[8192];
    long long expected = -1;
    size_t header_end = std::string::npos;

    for (;;) {
        if (expected < 0) {
            header_end = buffer.find("\r\n");
            if (header_end != std::string::npos) {
                if (buffer.empty() || buffer[0] != '$') {
                    return false;
                }
                expected = std::strtoll(buffer.c_str() + 1, nullptr, 10);
                if (expected < 0) {
                    return false;
                }
            }
        }
        if (expected >= 0 &&
            buffer.size() >= header_end + 2 + static_cast<size_t>(expected)) {
            payload = buffer.substr(header_end + 2, static_cast<size_t>(expected));
            return true;
        }

        const ssize_t received = ::recv(fd, chunk, sizeof(chunk), 0);
        if (received == 0) {
            return false;
        }
        if (received < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        buffer.append(chunk, static_cast<size_t>(received));
    }
}

/// Split an INFO payload into its field:value pairs, ignoring section headers.
std::map<std::string, std::string> parseInfo(const std::string& payload) {
    std::map<std::string, std::string> fields;
    size_t start = 0;

    while (start < payload.size()) {
        size_t end = payload.find('\n', start);
        if (end == std::string::npos) {
            end = payload.size();
        }
        std::string line = payload.substr(start, end - start);
        start = end + 1;

        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        if (line.empty() || line[0] == '#') {
            continue;
        }
        const size_t colon = line.find(':');
        if (colon != std::string::npos) {
            fields[line.substr(0, colon)] = line.substr(colon + 1);
        }
    }
    return fields;
}

/// Field lookup with a default, so a missing counter renders as "-".
std::string field(const std::map<std::string, std::string>& fields,
                  const std::string& name,
                  const std::string& fallback = "-") {
    const auto it = fields.find(name);
    return it == fields.end() ? fallback : it->second;
}

/// Numeric field lookup, 0 when absent or unparseable.
uint64_t numericField(const std::map<std::string, std::string>& fields, const std::string& name) {
    const auto it = fields.find(name);
    return it == fields.end() ? 0 : std::strtoull(it->second.c_str(), nullptr, 10);
}

/// Pull the key count out of the "db0:keys=5,strings=3,lists=2" INFO line.
std::string keyCount(const std::map<std::string, std::string>& fields) {
    const auto it = fields.find("db0");
    if (it == fields.end()) {
        return "0";
    }
    const size_t equals = it->second.find('=');
    if (equals == std::string::npos) {
        return "0";
    }
    const size_t comma = it->second.find(',', equals);
    return it->second.substr(equals + 1, comma == std::string::npos ? std::string::npos
                                                                   : comma - equals - 1);
}

/// Render bytes as B/KB/MB.
std::string humanBytes(uint64_t bytes) {
    char text[64];
    if (bytes >= 1024ull * 1024) {
        std::snprintf(text, sizeof(text), "%.2f MB",
                      static_cast<double>(bytes) / (1024.0 * 1024.0));
    } else if (bytes >= 1024) {
        std::snprintf(text, sizeof(text), "%.2f KB", static_cast<double>(bytes) / 1024.0);
    } else {
        std::snprintf(text, sizeof(text), "%llu B", static_cast<unsigned long long>(bytes));
    }
    return text;
}

/// Draw one "label: value" row.
void drawRow(int row, const char* label, const std::string& value) {
    mvprintw(row, 2, "%-26s %s", label, value.c_str());
}

}  // namespace

int main(int argc, char** argv) {
    std::string host = DEFAULT_HOST;
    int port = DEFAULT_PORT;

    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];
        if (argument == "--host" && i + 1 < argc) {
            host = argv[++i];
        } else if (argument == "--port" && i + 1 < argc) {
            port = std::atoi(argv[++i]);
        } else {
            std::cout << "Usage: " << argv[0] << " [--host H] [--port P]\n";
            return argument == "--help" ? EXIT_SUCCESS : EXIT_FAILURE;
        }
    }

    ::signal(SIGPIPE, SIG_IGN);

    ::initscr();
    ::noecho();
    ::curs_set(0);
    ::timeout(POLL_INTERVAL_MS);  // getch() doubles as the poll timer
    if (::has_colors()) {
        ::start_color();
        ::use_default_colors();
        ::init_pair(1, COLOR_CYAN, -1);
        ::init_pair(2, COLOR_GREEN, -1);
        ::init_pair(3, COLOR_RED, -1);
    }

    int fd = connectTo(host, port);
    uint64_t previous_commands = 0;
    bool have_previous = false;
    double ops_per_second = 0.0;
    auto previous_sample = std::chrono::steady_clock::now();

    for (;;) {
        std::string payload;
        const bool connected = fd >= 0 && fetchInfo(fd, payload);
        if (!connected && fd >= 0) {
            ::close(fd);
            fd = -1;
        }

        ::erase();
        if (::has_colors()) {
            ::attron(COLOR_PAIR(1) | A_BOLD);
        }
        mvprintw(0, 2, "MiniRedis Monitor - %s:%d", host.c_str(), port);
        if (::has_colors()) {
            ::attroff(COLOR_PAIR(1) | A_BOLD);
        }
        mvprintw(1, 2, "----------------------------------------------");

        if (!connected) {
            if (::has_colors()) {
                ::attron(COLOR_PAIR(3));
            }
            mvprintw(3, 2, "disconnected - retrying every %dms", POLL_INTERVAL_MS);
            if (::has_colors()) {
                ::attroff(COLOR_PAIR(3));
            }
            have_previous = false;
        } else {
            const auto fields = parseInfo(payload);
            const uint64_t commands = numericField(fields, "total_commands_processed");
            const uint64_t hits = numericField(fields, "keyspace_hits");
            const uint64_t misses = numericField(fields, "keyspace_misses");
            const uint64_t lookups = hits + misses;

            const auto now = std::chrono::steady_clock::now();
            const double elapsed = std::chrono::duration<double>(now - previous_sample).count();
            if (have_previous && elapsed > 0.0 && commands >= previous_commands) {
                ops_per_second = static_cast<double>(commands - previous_commands) / elapsed;
            }
            previous_commands = commands;
            previous_sample = now;
            have_previous = true;

            char rate[64];
            std::snprintf(rate, sizeof(rate), "%.0f ops/sec", ops_per_second);
            char hit_rate[64];
            std::snprintf(hit_rate, sizeof(hit_rate), "%.1f%%",
                          lookups > 0 ? 100.0 * static_cast<double>(hits) /
                                            static_cast<double>(lookups)
                                      : 0.0);

            int row = 3;
            drawRow(row++, "version", field(fields, "redis_version"));
            drawRow(row++, "pid", field(fields, "process_id"));
            drawRow(row++, "uptime (s)", field(fields, "uptime_in_seconds"));
            drawRow(row++, "connected clients", field(fields, "connected_clients"));
            ++row;
            drawRow(row++, "keys", keyCount(fields));
            drawRow(row++, "used memory", humanBytes(numericField(fields, "used_memory")));
            drawRow(row++, "max memory",
                    numericField(fields, "maxmemory") == 0
                        ? "unlimited"
                        : humanBytes(numericField(fields, "maxmemory")));
            drawRow(row++, "policy", field(fields, "maxmemory_policy"));
            ++row;
            drawRow(row++, "commands processed", field(fields, "total_commands_processed"));
            drawRow(row++, "throughput", rate);
            drawRow(row++, "keyspace hits", field(fields, "keyspace_hits"));
            drawRow(row++, "keyspace misses", field(fields, "keyspace_misses"));
            drawRow(row++, "hit rate", hit_rate);
            drawRow(row++, "evicted keys", field(fields, "evicted_keys"));
            ++row;
            drawRow(row++, "changes since save", field(fields, "rdb_changes_since_last_save"));
            drawRow(row++, "bgsave in progress", field(fields, "rdb_bgsave_in_progress"));

            mvprintw(row + 1, 2, "press q to quit");
        }
        ::refresh();

        const int key = ::getch();
        if (key == 'q' || key == 'Q') {
            break;
        }
        if (fd < 0) {
            fd = connectTo(host, port);
        }
    }

    if (fd >= 0) {
        ::close(fd);
    }
    ::endwin();
    return EXIT_SUCCESS;
}
