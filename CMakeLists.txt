# ==============================================================================
# CMakeLists.txt — Chronos: Low-Latency Packet Processing Engine
# ==============================================================================
#
# BUILD INSTRUCTIONS (Linux only — requires GCC 11+ or Clang 14+):
#
#   mkdir -p build && cd build
#   cmake .. -DCMAKE_BUILD_TYPE=Release
#   make -j$(nproc)
#   sudo ./chronos_engine          # sudo for SCHED_FIFO + thread pinning
#
# COMPILER FLAGS RATIONALE
#   -O3              : Maximum optimization — enables auto-vectorisation,
#                      loop unrolling, and aggressive inlining.
#   -march=native    : Generate instructions for the host CPU's exact ISA
#                      (e.g., AVX-512, POPCNT, LZCNT).  Non-portable but
#                      critical for single-machine HFT systems.
#   -flto            : Link-Time Optimization — allows the compiler to
#                      inline across translation unit boundaries, which is
#                      important for the hot path (push/pop calls).
#   -pthread         : Link pthreads (required for thread affinity APIs).
#   -fno-exceptions  : Disable C++ exception overhead on the hot path.
#                      Our hot-path code uses error codes / noexcept.
#   -fno-rtti        : Disable run-time type information (dynamic_cast etc.)
#                      — not used in HFT code.
#   -DNDEBUG         : Disable assert() — no runtime checks on hot path.
#   -Wall / -Wextra  : Catch likely bugs at compile time.
#   -Wpedantic       : Enforce strict C++20 conformance.
# ==============================================================================

cmake_minimum_required(VERSION 3.20)
project(ChronosEngine
    VERSION     1.0.0
    DESCRIPTION "Low-Latency UDP Packet Processing Engine — HFT Ticker Plant"
    LANGUAGES   CXX
)

# ---------------------------------------------------------------------------
# Require C++20 for concepts, std::optional, [[likely]]/[[unlikely]], etc.
# ---------------------------------------------------------------------------
set(CMAKE_CXX_STANDARD          20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS        OFF)   # Use -std=c++20, not -std=gnu++20

# ---------------------------------------------------------------------------
# Compiler options — applied only to our targets, not to dependencies.
# ---------------------------------------------------------------------------
set(CHRONOS_COMPILE_OPTIONS
    -O3
    -march=native
    -flto
    -fno-exceptions
    -fno-rtti
    -DNDEBUG
    -Wall
    -Wextra
    -Wpedantic
    -Wno-unused-parameter       # Suppress warnings in placeholder args
)

# ---------------------------------------------------------------------------
# Platform guard — this project is Linux-only (POSIX sockets, pthreads).
# ---------------------------------------------------------------------------
if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR
        "Chronos Engine requires Linux (POSIX sockets + pthread_setaffinity_np)."
    )
endif()

# ---------------------------------------------------------------------------
# Find pthreads — required for thread affinity and SCHED_FIFO.
# ---------------------------------------------------------------------------
set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# chronos_engine — the main executable.
# ---------------------------------------------------------------------------
add_executable(chronos_engine
    src/main.cpp
    # All other modules are header-only (.hpp), included via include/.
    # If you later split Processor.cpp / UDPReceiver.cpp out of the headers,
    # add them here:
    # src/UDPReceiver.cpp
    # src/Processor.cpp
)

target_include_directories(chronos_engine
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_options(chronos_engine
    PRIVATE
        ${CHRONOS_COMPILE_OPTIONS}
)

target_link_options(chronos_engine
    PRIVATE
        -flto           # Must also be passed to linker for LTO to work.
)

target_link_libraries(chronos_engine
    PRIVATE
        Threads::Threads    # -lpthread
        rt                  # -lrt for clock_gettime on older glibc
)

# ---------------------------------------------------------------------------
# Installation (optional — useful for packaging).
# ---------------------------------------------------------------------------
install(TARGETS chronos_engine
    RUNTIME DESTINATION bin
)

# ---------------------------------------------------------------------------
# Print a helpful summary after configuration.
# ---------------------------------------------------------------------------
message(STATUS "")
message(STATUS "╔══════════════════════════════════════════════╗")
message(STATUS "║     Chronos Engine — Build Configuration     ║")
message(STATUS "╠══════════════════════════════════════════════╣")
message(STATUS "║  Build type   : ${CMAKE_BUILD_TYPE}")
message(STATUS "║  C++ standard : ${CMAKE_CXX_STANDARD}")
message(STATUS "║  Compiler     : ${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
message(STATUS "║  System       : ${CMAKE_SYSTEM_NAME} ${CMAKE_SYSTEM_PROCESSOR}")
message(STATUS "╚══════════════════════════════════════════════╝")
message(STATUS "")
message(STATUS "  To build:  cd build && cmake .. && make -j\$(nproc)")
message(STATUS "  To run:    sudo ./chronos_engine")
message(STATUS "")
