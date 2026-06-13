cmake_minimum_required(VERSION 3.20)
project(ChronosEngine
    VERSION     2.0.0
    DESCRIPTION "Low-Latency UDP Packet Processing Engine — HFT Ticker Plant v2"
    LANGUAGES   CXX
)

set(CMAKE_CXX_STANDARD          20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS        OFF)

# ---------------------------------------------------------------------------
# Platform guard — Linux only (POSIX sockets, pthreads, pthread_setaffinity_np)
# ---------------------------------------------------------------------------
if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR
        "Chronos Engine requires Linux (POSIX sockets + pthread_setaffinity_np)."
    )
endif()

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# Compiler flags — shared by both targets.
# -O3              max optimisation (vectorise, unroll, inline aggressively)
# -march=native    target host CPU ISA (AVX2, LZCNT, POPCNT, etc.)
# -flto            link-time optimisation — inlines across TUs (push/pop paths)
# -fno-exceptions  no C++ exception tables — saves ~5% binary size, eliminates
#                  hidden stack-unwind overhead on the hot path.
# -fno-rtti        no RTTI — dynamic_cast / typeid not used.
# -DNDEBUG         disables assert() on the hot path.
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
    -Wno-unused-parameter
)

set(CHRONOS_LINK_OPTIONS
    -flto
)

# ---------------------------------------------------------------------------
# Target 1: chronos_engine — the main trading engine
# ---------------------------------------------------------------------------
add_executable(chronos_engine
    src/main.cpp
)

target_include_directories(chronos_engine PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_options(chronos_engine PRIVATE ${CHRONOS_COMPILE_OPTIONS})
target_link_options(chronos_engine    PRIVATE ${CHRONOS_LINK_OPTIONS})
target_link_libraries(chronos_engine  PRIVATE Threads::Threads rt)

# ---------------------------------------------------------------------------
# Target 2: generate_pcap — standalone market data PCAP generator tool.
#
# This tool generates a standard pcap file with 8 embedded market scenarios
# (flash crash, trending, block trade, mean reversion, liquidity stress, etc.)
# designed to exercise all 5 strategies in the StrategyEngine.
#
# The generator does NOT use -fno-exceptions because it is not on the hot path.
# It uses <random> (for GBM simulation) which benefits from exceptions for
# normal_distribution parameter validation.
#
# Usage (from build directory):
#   ./generate_pcap                        # outputs market_data_test.pcap
#   ./generate_pcap custom_name.pcap       # custom output path
# ---------------------------------------------------------------------------
add_executable(generate_pcap
    tools/generate_market_pcap.cpp
)

target_include_directories(generate_pcap PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# Note: generate_pcap intentionally uses a different flag set.
# It keeps exceptions and does not use -march=native for portability
# (you might want to run it on a different machine than the trading engine).
target_compile_options(generate_pcap PRIVATE
    -O2
    -Wall
    -Wextra
)

target_link_libraries(generate_pcap PRIVATE Threads::Threads)

# ---------------------------------------------------------------------------
# Installation
# ---------------------------------------------------------------------------
install(TARGETS chronos_engine generate_pcap RUNTIME DESTINATION bin)

# ---------------------------------------------------------------------------
# Summary message
# ---------------------------------------------------------------------------
message(STATUS "")
message(STATUS "╔══════════════════════════════════════════════════════╗")
message(STATUS "║     Chronos Engine v2 — Build Configuration           ║")
message(STATUS "╠══════════════════════════════════════════════════════╣")
message(STATUS "║  Build type   : ${CMAKE_BUILD_TYPE}")
message(STATUS "║  C++ standard : ${CMAKE_CXX_STANDARD}")
message(STATUS "║  Compiler     : ${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
message(STATUS "║  System       : ${CMAKE_SYSTEM_NAME} ${CMAKE_SYSTEM_PROCESSOR}")
message(STATUS "╚══════════════════════════════════════════════════════╝")
message(STATUS "")
message(STATUS "  Build:       cd build && cmake .. && make -j$(nproc)")
message(STATUS "  Generate:    ./generate_pcap")
message(STATUS "  Run (mock):  sudo ./chronos_engine")
message(STATUS "  Run (pcap):  sudo ./chronos_engine --pcap market_data_test.pcap")
message(STATUS "  Realtime:    sudo ./chronos_engine --pcap market_data_test.pcap --realtime")
message(STATUS "")
