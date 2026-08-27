cmake_minimum_required(VERSION 3.13)

project(mini-redis
        VERSION 1.0.0
        DESCRIPTION "MiniRedis - a Redis clone in modern C++17"
        LANGUAGES CXX)

# ---------------------------------------------------------------------------
# Language level
# ---------------------------------------------------------------------------
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Emit compile_commands.json so clangd / VS Code resolve include/ correctly.
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ---------------------------------------------------------------------------
# Build types: `cmake -DCMAKE_BUILD_TYPE=Release` / `Debug`
# Release is the default so a bare `cmake ..` produces optimised binaries
# (the benchmark numbers are meaningless otherwise).
# ---------------------------------------------------------------------------
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING "Build type" FORCE)
endif()
set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS Debug Release RelWithDebInfo)

set(CMAKE_CXX_FLAGS_RELEASE "-O2 -DNDEBUG")
set(CMAKE_CXX_FLAGS_DEBUG   "-O0 -g3")

option(MINIREDIS_WERROR   "Treat warnings as errors" OFF)
option(MINIREDIS_SANITIZE "Build with ASan + UBSan (Debug diagnostics)" OFF)

add_library(miniredis_flags INTERFACE)
target_compile_options(miniredis_flags INTERFACE -Wall -Wextra -Wpedantic)
if(MINIREDIS_WERROR)
    target_compile_options(miniredis_flags INTERFACE -Werror)
endif()
if(MINIREDIS_SANITIZE)
    target_compile_options(miniredis_flags INTERFACE -fsanitize=address,undefined -fno-omit-frame-pointer)
    target_link_options(miniredis_flags INTERFACE -fsanitize=address,undefined)
endif()

# ---------------------------------------------------------------------------
# Threads (pthread)
# ---------------------------------------------------------------------------
set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# Main target: mini-redis, built from every translation unit in src/
# CONFIGURE_DEPENDS re-globs when files are added, so the spec's
# "all src/*.cpp" stays true without editing this file.
# ---------------------------------------------------------------------------
file(GLOB MINIREDIS_SOURCES CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp")

add_executable(mini-redis ${MINIREDIS_SOURCES})
target_include_directories(mini-redis PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(mini-redis PRIVATE miniredis_flags Threads::Threads)
target_compile_definitions(mini-redis PRIVATE MINIREDIS_VERSION="${PROJECT_VERSION}")

# ---------------------------------------------------------------------------
# Benchmark target: `cmake --build . --target benchmark` -> ./benchmark/benchmark
# ---------------------------------------------------------------------------
add_executable(benchmark "${CMAKE_CURRENT_SOURCE_DIR}/benchmark/bench.cpp")
target_include_directories(benchmark PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(benchmark PRIVATE miniredis_flags Threads::Threads)
set_target_properties(benchmark PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/benchmark")

# ---------------------------------------------------------------------------
# Optional target: monitor (ncurses live dashboard).
# Only configured when ncurses development headers are present, so the project
# still builds on machines without them.
# ---------------------------------------------------------------------------
find_package(Curses QUIET)
if(CURSES_FOUND)
    add_executable(monitor "${CMAKE_CURRENT_SOURCE_DIR}/monitor/monitor.cpp")
    target_include_directories(monitor PRIVATE
            "${CMAKE_CURRENT_SOURCE_DIR}/include" ${CURSES_INCLUDE_DIRS})
    target_link_libraries(monitor PRIVATE miniredis_flags Threads::Threads ${CURSES_LIBRARIES})
    set_target_properties(monitor PROPERTIES
            RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/monitor")
    message(STATUS "ncurses found - optional target 'monitor' enabled")
else()
    message(STATUS "ncurses not found - optional target 'monitor' skipped")
endif()

# ---------------------------------------------------------------------------
# Copy redis.conf next to the binary so `./mini-redis` works from the build dir
# ---------------------------------------------------------------------------
configure_file("${CMAKE_CURRENT_SOURCE_DIR}/redis.conf"
               "${CMAKE_BINARY_DIR}/redis.conf" COPYONLY)

message(STATUS "MiniRedis ${PROJECT_VERSION} | build type: ${CMAKE_BUILD_TYPE}")
