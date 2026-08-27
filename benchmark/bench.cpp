// bench.cpp - standalone throughput benchmark for MiniRedis.
//
// Speaks RESP over a raw POSIX socket, exactly like a real client, and reports
// ops/sec for SET and GET. Commands are pipelined in batches: a batch is
// written without waiting for any reply, then its replies are drained. Sending
// all 100k commands before reading anything would deadlock as soon as the
// kernel socket buffers fill in both directions, so the batch depth is the
// knob that keeps the pipeline full without risking that.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

namespace {

constexpr const char* DEFAULT_HOST = "127.0.0.1";
constexpr int DEFAULT_PORT = 6379;
constexpr size_t DEFAULT_OPERATIONS = 100000;
constexpr size_t DEFAULT_PIPELINE_DEPTH = 1000;

/// Encode a command as a RESP array of bulk strings.
std::string encodeCommand(const std::vector<std::string>& parts) {
    std::string out = "*" + std::to_string(parts.size()) + "\r\n";
    for (const std::string& part : parts) {
        out += "$" + std::to_string(part.size()) + "\r\n" + part + "\r\n";
    }
    return out;
}

/// Group an integer with thousands separators: 142857 -> "142,857".
std::string withSeparators(uint64_t value) {
    std::string digits = std::to_string(value);
    std::string out;
    int since_comma = 0;
    for (auto it = digits.rbegin(); it != digits.rend(); ++it) {
        if (since_comma == 3) {
            out.push_back(',');
            since_comma = 0;
        }
        out.push_back(*it);
        ++since_comma;
    }
    return std::string(out.rbegin(), out.rend());
}

/// Streaming RESP reply counter: tolerates replies split across recv() chunks.
class ReplyCounter {
public:
    /// Consume a chunk of bytes and return how many complete replies it closed.
    size_t consume(const char* data, size_t length) {
        buffer_.append(data, length);
        size_t completed = 0;

        for (;;) {
            if (pending_bulk_bytes_ > 0) {
                const size_t available = buffer_.size() - cursor_;
                if (available < pending_bulk_bytes_) {
                    break;
                }
                cursor_ += pending_bulk_bytes_;
                pending_bulk_bytes_ = 0;
                ++completed;
                continue;
            }

            const size_t newline = buffer_.find('\n', cursor_);
            if (newline == std::string::npos) {
                break;
            }

            const char type = buffer_[cursor_];
            const std::string line = buffer_.substr(cursor_ + 1, newline - cursor_ - 1);
            cursor_ = newline + 1;

            if (type == '$') {
                const long long bulk_length = std::strtoll(line.c_str(), nullptr, 10);
                if (bulk_length < 0) {
                    ++completed;  // null bulk is a whole reply on its own
                } else {
                    pending_bulk_bytes_ = static_cast<size_t>(bulk_length) + 2;  // + CRLF
                }
            } else {
                // +simple, -error, :integer - one line, one reply.
                if (type == '-') {
                    ++errors_;
                    if (first_error_.empty()) {
                        first_error_ = line;
                    }
                }
                ++completed;
            }
        }

        if (cursor_ > 0) {
            buffer_.erase(0, cursor_);
            cursor_ = 0;
        }
        return completed;
    }

    size_t errorCount() const { return errors_; }
    const std::string& firstError() const { return first_error_; }

private:
    std::string buffer_;
    size_t cursor_ = 0;
    size_t pending_bulk_bytes_ = 0;
    size_t errors_ = 0;
    std::string first_error_;
};

/// Open a TCP connection to the server, or -1 on failure.
int connectTo(const std::string& host, int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        std::cerr << "socket() failed: " << std::strerror(errno) << '\n';
        return -1;
    }

    int nodelay = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = ::htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &address.sin_addr) != 1) {
        std::cerr << "Invalid host address: " << host << '\n';
        ::close(fd);
        return -1;
    }

    if (::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        std::cerr << "Could not connect to " << host << ':' << port << ": "
                  << std::strerror(errno) << '\n';
        ::close(fd);
        return -1;
    }
    return fd;
}

/// Write the whole buffer, retrying on partial writes.
bool sendAll(int fd, const std::string& payload) {
    size_t sent = 0;
    while (sent < payload.size()) {
        const ssize_t written =
            ::send(fd, payload.data() + sent, payload.size() - sent, MSG_NOSIGNAL);
        if (written > 0) {
            sent += static_cast<size_t>(written);
            continue;
        }
        if (written < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

/// Result of one phase of the benchmark.
struct PhaseResult {
    bool ok = false;
    double seconds = 0.0;
    size_t operations = 0;
    size_t errors = 0;
    std::string first_error;
};

/// Run `operations` pipelined commands built by make_command(i).
template <typename MakeCommand>
PhaseResult runPhase(int fd, size_t operations, size_t depth, MakeCommand make_command) {
    PhaseResult result;
    result.operations = operations;

    ReplyCounter counter;
    std::vector<char> read_buffer(256 * 1024);

    const auto started = std::chrono::steady_clock::now();

    size_t issued = 0;
    while (issued < operations) {
        const size_t batch = std::min(depth, operations - issued);

        std::string payload;
        payload.reserve(batch * 48);
        for (size_t i = 0; i < batch; ++i) {
            payload += encodeCommand(make_command(issued + i));
        }
        if (!sendAll(fd, payload)) {
            std::cerr << "send() failed: " << std::strerror(errno) << '\n';
            return result;
        }

        size_t drained = 0;
        while (drained < batch) {
            const ssize_t received = ::recv(fd, read_buffer.data(), read_buffer.size(), 0);
            if (received == 0) {
                std::cerr << "Server closed the connection\n";
                return result;
            }
            if (received < 0) {
                if (errno == EINTR) {
                    continue;
                }
                std::cerr << "recv() failed: " << std::strerror(errno) << '\n';
                return result;
            }
            drained += counter.consume(read_buffer.data(), static_cast<size_t>(received));
        }
        issued += batch;
    }

    const auto finished = std::chrono::steady_clock::now();
    result.seconds = std::chrono::duration<double>(finished - started).count();
    result.errors = counter.errorCount();
    result.first_error = counter.firstError();
    result.ok = true;
    return result;
}

/// Print one result line: "SET: 142,857 ops/sec  (100000 ops in 0.700s)".
void printPhase(const std::string& label, const PhaseResult& result) {
    if (!result.ok) {
        std::cout << label << ": failed\n";
        return;
    }
    const double per_second =
        result.seconds > 0.0 ? static_cast<double>(result.operations) / result.seconds : 0.0;

    std::ostringstream line;
    line << label << ": " << withSeparators(static_cast<uint64_t>(per_second)) << " ops/sec  ("
         << result.operations << " ops in " << std::fixed << std::setprecision(3)
         << result.seconds << "s)";
    std::cout << line.str() << '\n';

    if (result.errors > 0) {
        std::cout << "      " << result.errors << " error replies, first: " << result.first_error
                  << '\n';
    }
}

}  // namespace

int main(int argc, char** argv) {
    std::string host = DEFAULT_HOST;
    int port = DEFAULT_PORT;
    size_t operations = DEFAULT_OPERATIONS;
    size_t depth = DEFAULT_PIPELINE_DEPTH;

    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];
        if (argument == "--host" && i + 1 < argc) {
            host = argv[++i];
        } else if (argument == "--port" && i + 1 < argc) {
            port = std::atoi(argv[++i]);
        } else if (argument == "--ops" && i + 1 < argc) {
            operations = static_cast<size_t>(std::atoll(argv[++i]));
        } else if (argument == "--pipeline" && i + 1 < argc) {
            depth = static_cast<size_t>(std::atoll(argv[++i]));
        } else {
            std::cout << "Usage: " << argv[0]
                      << " [--host H] [--port P] [--ops N] [--pipeline D]\n";
            return argument == "--help" ? EXIT_SUCCESS : EXIT_FAILURE;
        }
    }

    if (operations == 0 || depth == 0) {
        std::cerr << "--ops and --pipeline must both be greater than zero\n";
        return EXIT_FAILURE;
    }

    ::signal(SIGPIPE, SIG_IGN);

    const int fd = connectTo(host, port);
    if (fd < 0) {
        return EXIT_FAILURE;
    }

    std::cout << "MiniRedis Benchmark\n"
              << "===================\n";

    // Warm up and prove the connection actually speaks RESP before timing.
    {
        const PhaseResult ping =
            runPhase(fd, 1, 1, [](size_t) { return std::vector<std::string>{"PING"}; });
        if (!ping.ok) {
            ::close(fd);
            return EXIT_FAILURE;
        }
    }

    const PhaseResult set_result = runPhase(fd, operations, depth, [](size_t index) {
        return std::vector<std::string>{"SET", "bench:key:" + std::to_string(index),
                                        "value:" + std::to_string(index)};
    });
    printPhase("SET", set_result);

    const PhaseResult get_result = runPhase(fd, operations, depth, [](size_t index) {
        return std::vector<std::string>{"GET", "bench:key:" + std::to_string(index)};
    });
    printPhase("GET", get_result);

    std::cout << "\nhost=" << host << ":" << port << "  pipeline depth=" << depth << '\n';

    ::close(fd);
    return (set_result.ok && get_result.ok) ? EXIT_SUCCESS : EXIT_FAILURE;
}
