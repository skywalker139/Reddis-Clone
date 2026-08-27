// Server.hpp - the POSIX socket accept loop and per-client read loop.
//
// Thread safety: run() must be called from one thread only (it owns the accept
// loop and the signal handlers). stop() and getConnectedClients() are safe to
// call from any thread, including from inside a signal handler for stop().
#pragma once

#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

class Config;
class Handler;
class KvStoreHandler;
class ListStoreHandler;
class RdbWriter;

class Server {
public:
    /// Dependencies are injected; the Server owns none of them.
    Server(Config& config, KvStoreHandler& kv, ListStoreHandler& list);

    /// Closes any socket still open and joins outstanding client threads.
    ~Server();

    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    /// Bind, listen and serve until stop() or SIGINT/SIGTERM arrives.
    void run();

    /// Ask the accept loop to unwind; safe from a signal handler.
    void stop();

    /// Number of clients currently connected.
    int getConnectedClients() const;

    /// Forward the RDB writer to the router so BGSAVE/SAVE work.
    void setRdbWriter(RdbWriter* writer);

private:
    /// Create, configure, bind and listen on the TCP socket; false on failure.
    bool openListenSocket();

    /// Install SIGINT/SIGTERM handlers that poke the shutdown pipe.
    void installSignalHandlers();

    /// Read/execute/reply loop for one connected client; runs on its own thread.
    void handleClient(int client_fd);

    /// Join threads whose clients have already disconnected.
    void reapFinishedClients();

    /// Unblock and join every client thread.
    void shutdownAllClients();

    Config& config_;
    KvStoreHandler& kv_;
    ListStoreHandler& list_;
    std::unique_ptr<Handler> handler_;

    int listen_fd_ = -1;
    int shutdown_pipe_[2] = {-1, -1};

    std::atomic<int> connected_clients_{0};
    std::atomic<bool> running_{false};

    std::mutex clients_mutex_;
    std::unordered_map<int, std::thread> client_threads_;  // client fd -> thread
    std::vector<int> finished_clients_;                    // fds pending join

    /// Per-client receive buffer size.
    static constexpr size_t READ_BUFFER_BYTES = 64 * 1024;
};
