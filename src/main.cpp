#include <signal.h>
#include <unistd.h>

#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

#include "Config.hpp"
#include "Handler.hpp"
#include "KvStoreHandler.hpp"
#include "ListStoreHandler.hpp"
#include "RdbReader.hpp"
#include "RdbWriter.hpp"
#include "Server.hpp"

#ifndef MINIREDIS_VERSION
#define MINIREDIS_VERSION "1.0.0"
#endif

namespace {

constexpr const char* DEFAULT_CONFIG_PATH = "redis.conf";

/// Print the startup banner: ASCII art plus the effective runtime settings.
void printBanner(const Config& config) {
    std::cout << '\n'
              << "███╗   ███╗██╗███╗   ██╗██╗    ██████╗ ███████╗██████╗ ██╗███████╗\n"
              << "████╗ ████║██║████╗  ██║██║    ██╔══██╗██╔════╝██╔══██╗██║██╔════╝\n"
              << "██╔████╔██║██║██╔██╗ ██║██║    ██████╔╝█████╗  ██║  ██║██║███████╗\n"
              << "██║╚██╔╝██║██║██║╚██╗██║██║    ██╔══██╗██╔══╝  ██║  ██║██║╚════██║\n"
              << "██║ ╚═╝ ██║██║██║ ╚████║██║    ██║  ██║███████╗██████╔╝██║███████║\n"
              << "╚═╝     ╚═╝╚═╝╚═╝  ╚═══╝╚═╝    ╚═╝  ╚═╝╚══════╝╚═════╝ ╚═╝╚══════╝\n"
              << '\n'
              << "MiniRedis v" << MINIREDIS_VERSION << " - C++ Redis Clone\n"
              << "Port: " << config.getPort() << " | PID: " << static_cast<long>(::getpid())
              << " | Policy: " << config.getEvictionPolicy()
              << " | Max Memory: " << config.describeMaxMemory() << '\n'
              << '\n'
              << std::flush;
}

/// Usage text for --help.
void printUsage(const char* program) {
    std::cout << "Usage: " << program << " [options]\n"
              << "  --config <path>   Configuration file to load (default: "
              << DEFAULT_CONFIG_PATH << ")\n"
              << "  --version         Print the version and exit\n"
              << "  --help            Print this help and exit\n";
}

}  // namespace

int main(int argc, char** argv) {
    // 1. Load configuration -------------------------------------------------
    std::string config_path = DEFAULT_CONFIG_PATH;

    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];
        if (argument == "--config" && i + 1 < argc) {
            config_path = argv[++i];
        } else if (argument == "--help" || argument == "-h") {
            printUsage(argv[0]);
            return EXIT_SUCCESS;
        } else if (argument == "--version") {
            std::cout << "MiniRedis v" << MINIREDIS_VERSION << '\n';
            return EXIT_SUCCESS;
        } else {
            std::cerr << "Unknown argument: " << argument << "\n\n";
            printUsage(argv[0]);
            return EXIT_FAILURE;
        }
    }

    Config& config = Config::instance();
    config.load(config_path);

    // A client that disconnects mid-reply must not kill the process; the
    // Server installs this too, but doing it first covers the startup window.
    ::signal(SIGPIPE, SIG_IGN);

    // 2. Startup banner -----------------------------------------------------
    printBanner(config);

    // 3. Build the stores and reload the last snapshot ----------------------
    KvStoreHandler kv(config.getMaxMemoryBytes(), config.getEvictionPolicy());
    ListStoreHandler list;

    RdbReader reader(kv, config.getDbFilename());
    if (!reader.load().has_value()) {
        logMessage(LogLevel::Notice,
                   "No usable snapshot at '" + config.getDbFilename() + "', starting empty");
    }

    // 4. Background threads: active expiry, then periodic snapshots ---------
    kv.startActiveExpiry();
    logMessage(LogLevel::Notice, "Active expiry thread started (100ms cycle, 20 key samples)");

    RdbWriter writer(kv, config.getDbFilename());
    if (config.isSaveEnabled()) {
        writer.startAutoSave(config.getSaveRules());
        logMessage(LogLevel::Notice,
                   "Periodic snapshots enabled (" + std::to_string(config.getSaveRules().size()) +
                       " save rules)");
    }

    // 5. Serve until SIGINT/SIGTERM ----------------------------------------
    Server server(config, kv, list);
    server.setRdbWriter(&writer);
    server.run();

    // 6. Orderly shutdown: stop the threads, then snapshot one last time ---
    logMessage(LogLevel::Notice, "Shutting down");
    writer.stopAutoSave();
    kv.stopActiveExpiry();

    if (writer.save()) {
        logMessage(LogLevel::Notice, "Final snapshot written, exiting cleanly");
    } else {
        logMessage(LogLevel::Warning, "Final snapshot failed, exiting anyway");
    }

    return EXIT_SUCCESS;
}
