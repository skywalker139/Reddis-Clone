// Each client runs in its own std::thread. For a production system,
// a thread pool or async I/O (epoll) would be used. The thread-per-client
// model is simpler and sufficient for this implementation.

#include "Server.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <string>
#include <utility>
#include <vector>

#include "Config.hpp"
#include "Handler.hpp"
#include "KvStoreHandler.hpp"
#include "ListStoreHandler.hpp"

namespace {

/// Write end of the running server's shutdown pipe, published for the signal
/// handler. A raw fd in a file-static atomic is the only state a POSIX signal
/// handler can safely touch - write() is async-signal-safe, everything the
/// Server would otherwise need (mutexes, allocation, logging) is not.
std::atomic<int> g_shutdown_write_fd{-1};

/// Async-signal-safe handler: poke the pipe so the accept loop wakes up.
void onTerminationSignal(int /*signal_number*/) {
    const int fd = g_shutdown_write_fd.load(std::memory_order_relaxed);
    if (fd >= 0) {
        const char token = 'x';
        const ssize_t written = ::write(fd, &token, 1);
        (void)written;  // nothing useful to do on failure inside a handler
    }
}

/// send() until the whole reply is out, or the peer goes away.
bool sendAll(int fd, const char* data, size_t length) {
    size_t sent = 0;
    while (sent < length) {
        // MSG_NOSIGNAL: a disconnected peer becomes EPIPE instead of a signal.
        const ssize_t written = ::send(fd, data + sent, length - sent, MSG_NOSIGNAL);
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

}  // namespace

Server::Server(Config& config, KvStoreHandler& kv, ListStoreHandler& list)
    : config_(config), kv_(kv), list_(list), handler_(std::make_unique<Handler>()) {
    handler_->setClientCountProvider([this] { return getConnectedClients(); });
}

Server::~Server() {
    shutdownAllClients();
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
    for (int& fd : shutdown_pipe_) {
        if (fd >= 0) {
            ::close(fd);
            fd = -1;
        }
    }
}

void Server::setRdbWriter(RdbWriter* writer) {
    handler_->setRdbWriter(writer);
}

int Server::getConnectedClients() const {
    return connected_clients_.load(std::memory_order_relaxed);
}

bool Server::openListenSocket() {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        logMessage(LogLevel::Warning, std::string("socket() failed: ") + std::strerror(errno));
        return false;
    }

    // SO_REUSEADDR so a restart does not trip over the previous socket's
    // lingering TIME_WAIT state.
    int enable = 1;
    if (::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable)) < 0) {
        logMessage(LogLevel::Warning, std::string("setsockopt() failed: ") + std::strerror(errno));
        return false;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = ::htonl(INADDR_ANY);
    address.sin_port = ::htons(static_cast<uint16_t>(config_.getPort()));

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        logMessage(LogLevel::Warning, "Could not bind to port " +
                                          std::to_string(config_.getPort()) + ": " +
                                          std::strerror(errno));
        return false;
    }

    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        logMessage(LogLevel::Warning, std::string("listen() failed: ") + std::strerror(errno));
        return false;
    }
    return true;
}

void Server::installSignalHandlers() {
    g_shutdown_write_fd.store(shutdown_pipe_[1], std::memory_order_relaxed);

    struct sigaction action{};
    action.sa_handler = onTerminationSignal;
    ::sigemptyset(&action.sa_mask);
    action.sa_flags = 0;  // no SA_RESTART: accept()/select() should return EINTR

    ::sigaction(SIGINT, &action, nullptr);
    ::sigaction(SIGTERM, &action, nullptr);

    // A client that vanishes mid-reply must not take the process down.
    struct sigaction ignore{};
    ignore.sa_handler = SIG_IGN;
    ::sigaction(SIGPIPE, &ignore, nullptr);
}

void Server::run() {
    if (::pipe(shutdown_pipe_) < 0) {
        logMessage(LogLevel::Warning, std::string("pipe() failed: ") + std::strerror(errno));
        return;
    }
    if (!openListenSocket()) {
        return;
    }

    installSignalHandlers();
    running_.store(true, std::memory_order_relaxed);

    logMessage(LogLevel::Notice, "Ready to accept connections on port " +
                                     std::to_string(config_.getPort()));

    while (running_.load(std::memory_order_relaxed)) {
        fd_set read_set;
        FD_ZERO(&read_set);
        FD_SET(listen_fd_, &read_set);
        FD_SET(shutdown_pipe_[0], &read_set);
        const int max_fd = std::max(listen_fd_, shutdown_pipe_[0]);

        // select() over the listener plus the shutdown pipe: one blocking call
        // that both new connections and SIGINT can wake.
        const int ready = ::select(max_fd + 1, &read_set, nullptr, nullptr, nullptr);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            logMessage(LogLevel::Warning, std::string("select() failed: ") + std::strerror(errno));
            break;
        }

        if (FD_ISSET(shutdown_pipe_[0], &read_set)) {
            char drain[64];
            const ssize_t drained = ::read(shutdown_pipe_[0], drain, sizeof(drain));
            (void)drained;
            logMessage(LogLevel::Notice, "Received shutdown signal, closing listener");
            break;
        }

        if (!FD_ISSET(listen_fd_, &read_set)) {
            continue;
        }

        sockaddr_in peer{};
        socklen_t peer_length = sizeof(peer);
        const int client_fd =
            ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&peer), &peer_length);
        if (client_fd < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == ECONNABORTED) {
                continue;
            }
            logMessage(LogLevel::Warning, std::string("accept() failed: ") + std::strerror(errno));
            continue;
        }

        // Nagle would batch small replies and add latency to request/response
        // traffic, which is exactly the wrong trade for a cache protocol.
        int nodelay = 1;
        ::setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

        char peer_text[INET_ADDRSTRLEN] = {0};
        ::inet_ntop(AF_INET, &peer.sin_addr, peer_text, sizeof(peer_text));
        logMessage(LogLevel::Debug, std::string("Accepted connection from ") + peer_text + ":" +
                                        std::to_string(::ntohs(peer.sin_port)));

        reapFinishedClients();
        {
            const std::lock_guard<std::mutex> guard(clients_mutex_);
            client_threads_.emplace(client_fd,
                                    std::thread(&Server::handleClient, this, client_fd));
        }
        connected_clients_.fetch_add(1, std::memory_order_relaxed);
    }

    running_.store(false, std::memory_order_relaxed);
    g_shutdown_write_fd.store(-1, std::memory_order_relaxed);

    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
    shutdownAllClients();
    logMessage(LogLevel::Notice, "Listener closed, all client threads joined");
}

void Server::stop() {
    running_.store(false, std::memory_order_relaxed);
    const int fd = shutdown_pipe_[1];
    if (fd >= 0) {
        const char token = 'x';
        const ssize_t written = ::write(fd, &token, 1);
        (void)written;
    }
}

void Server::handleClient(int client_fd) {
    RespParser parser;
    std::vector<char> buffer(READ_BUFFER_BYTES);
    std::vector<std::string> command;

    while (running_.load(std::memory_order_relaxed)) {
        const ssize_t received = ::recv(client_fd, buffer.data(), buffer.size(), 0);
        if (received == 0) {
            break;  // orderly disconnect
        }
        if (received < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;  // reset, timeout or shutdown() from stop()
        }

        parser.feed(buffer.data(), static_cast<size_t>(received));

        // One recv() can carry many pipelined commands: drain them all and
        // answer with a single send() so the round trip is paid for once.
        std::string reply;
        bool close_after_reply = false;
        while (parser.next(command)) {
            if (command.empty()) {
                continue;
            }
            reply += handler_->handle(command, kv_, list_);
            if (Handler::isQuitCommand(command)) {
                close_after_reply = true;
                break;
            }
        }

        if (parser.hasProtocolError()) {
            reply += Handler::error("Protocol error: " + parser.protocolError());
            close_after_reply = true;
        }

        if (!reply.empty() && !sendAll(client_fd, reply.data(), reply.size())) {
            break;
        }
        if (close_after_reply) {
            break;
        }
    }

    ::close(client_fd);
    connected_clients_.fetch_sub(1, std::memory_order_relaxed);
    logMessage(LogLevel::Debug, "Client disconnected");

    // Hand our own fd back so the accept loop (or shutdown) can join us. The
    // thread cannot join itself, hence the queue.
    const std::lock_guard<std::mutex> guard(clients_mutex_);
    finished_clients_.push_back(client_fd);
}

void Server::reapFinishedClients() {
    std::vector<std::thread> to_join;
    {
        const std::lock_guard<std::mutex> guard(clients_mutex_);
        for (const int fd : finished_clients_) {
            const auto it = client_threads_.find(fd);
            if (it != client_threads_.end()) {
                to_join.push_back(std::move(it->second));
                client_threads_.erase(it);
            }
        }
        finished_clients_.clear();
    }
    // Join outside the lock: a finishing client thread needs clients_mutex_ to
    // enqueue itself, and holding it here would deadlock against that.
    for (std::thread& thread : to_join) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}

void Server::shutdownAllClients() {
    // Half-close every client socket so any thread parked in recv() returns 0.
    {
        const std::lock_guard<std::mutex> guard(clients_mutex_);
        for (const auto& [fd, thread] : client_threads_) {
            (void)thread;
            ::shutdown(fd, SHUT_RDWR);
        }
    }

    std::vector<std::thread> to_join;
    {
        const std::lock_guard<std::mutex> guard(clients_mutex_);
        for (auto& [fd, thread] : client_threads_) {
            (void)fd;
            to_join.push_back(std::move(thread));
        }
        client_threads_.clear();
        finished_clients_.clear();
    }
    for (std::thread& thread : to_join) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}
