// =============================================================================
// main.cpp — Chronos Engine Entry Point
// =============================================================================
//
// PIPELINE ARCHITECTURE
//
//   ┌─────────────────────────────────────────────────────────────────────┐
//   │  Core 0 (Thread: MockSender)                                        │
//   │  sendto() 1,000,000 UDP packets → loopback (127.0.0.1:9999)        │
//   └──────────────────────────────┬──────────────────────────────────────┘
//                                  │ UDP datagrams (kernel socket buffer)
//   ┌──────────────────────────────▼──────────────────────────────────────┐
//   │  Core 1 (Thread: UDPReceiver / Producer)                            │
//   │  recvfrom() → PacketRingBuffer (SPSC, 65 536 slots, lock-free)      │
//   └──────────────────────────────┬──────────────────────────────────────┘
//                                  │ std::atomic push/pop (acquire/release)
//   ┌──────────────────────────────▼──────────────────────────────────────┐
//   │  Core 2 (Thread: Processor / Consumer)                              │
//   │  pop() → EWMA price, total volume per symbol, latency telemetry     │
//   └─────────────────────────────────────────────────────────────────────┘
//
// STARTUP SEQUENCE
//   1. Allocate the ring buffer on the heap at startup (one-time allocation).
//   2. Construct UDPReceiver and Processor (they hold references to ring).
//   3. Start Producer thread → pin to core 1 → set SCHED_FIFO.
//   4. Start Consumer thread → pin to core 2 → set SCHED_FIFO.
//   5. Wait briefly for threads to reach steady state.
//   6. Start Sender thread → pin to core 0.
//   7. Join sender (it terminates after sending all packets).
//   8. Poll Processor until all packets are processed (or timeout).
//   9. Stop Producer and Consumer threads.
//  10. Print latency report and per-symbol stats.
//
// LATENCY MEASUREMENT METHODOLOGY
//   Wall-clock time is measured with CLOCK_MONOTONIC_RAW:
//     • t_start  = timestamp of the first packet's sendto() call (in the
//                  packet's .timestamp field)
//     • t_end    = CLOCK_MONOTONIC_RAW taken immediately after the Processor
//                  confirms it has consumed all N packets
//   Average latency per packet = (t_end - t_start) / N
//   This is a conservative (high-side) estimate of per-packet latency because
//   it includes the full pipeline from sendto() to Consumer processing.
//
//   Per-packet latency (as reported by Processor) is more accurate:
//   it's computed per-packet as (consumer_receive_ns - pkt.timestamp).
// =============================================================================

#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <chrono>
#include <atomic>
#include <csignal>

// All headers are in include/ — resolved by CMakeLists.txt include_directories.
#include "types.hpp"
#include "RingBuffer.hpp"
#include "UDPReceiver.hpp"
#include "Processor.hpp"
#include "MockSender.hpp"
#include "os_utils.hpp"

// ---------------------------------------------------------------------------
// Configuration constants
// ---------------------------------------------------------------------------
static constexpr uint16_t  UDP_PORT       = 9999;
static constexpr uint64_t  TOTAL_PACKETS  = 1'000'000;
static constexpr int       CORE_SENDER    = 0;
static constexpr int       CORE_PRODUCER  = 1;
static constexpr int       CORE_CONSUMER  = 2;

// Global running flag — used to shut down on SIGINT (Ctrl-C).
static std::atomic<bool> g_running{true};

void signalHandler(int /*sig*/)
{
    g_running.store(false, std::memory_order_release);
}

// ---------------------------------------------------------------------------
// printBanner — ASCII art header.
// ---------------------------------------------------------------------------
static void printBanner()
{
    std::fprintf(stdout, "\n");
    std::fprintf(stdout, "╔══════════════════════════════════════════════════════╗\n");
    std::fprintf(stdout, "║       CHRONOS — Low-Latency Packet Processing         ║\n");
    std::fprintf(stdout, "║       HFT Ticker Plant Simulation  v1.0               ║\n");
    std::fprintf(stdout, "╚══════════════════════════════════════════════════════╝\n");
    std::fprintf(stdout, "\n");
    std::fprintf(stdout, "  Config:\n");
    std::fprintf(stdout, "    UDP port       : %u\n",   UDP_PORT);
    std::fprintf(stdout, "    Total packets  : %lu\n",  TOTAL_PACKETS);
    std::fprintf(stdout, "    Ring capacity  : %zu slots\n", RING_BUFFER_CAPACITY);
    std::fprintf(stdout, "    Packet size    : %zu bytes\n", sizeof(Packet));
    std::fprintf(stdout, "    Core layout    : Sender→%d  Producer→%d  Consumer→%d\n",
        CORE_SENDER, CORE_PRODUCER, CORE_CONSUMER);
    std::fprintf(stdout, "\n");
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------
int main()
{
    printBanner();
    std::signal(SIGINT, signalHandler);

    // -----------------------------------------------------------------------
    // Step 1: Allocate the ring buffer.
    // This is the ONLY heap allocation in the entire application.
    // After this point, no new/malloc is called on the hot path.
    // unique_ptr ensures the buffer is destroyed cleanly on exit.
    // -----------------------------------------------------------------------
    std::fprintf(stdout, "[main] Allocating ring buffer (%zu slots × %zu bytes = %zu KB)...\n",
        RING_BUFFER_CAPACITY, sizeof(Packet),
        RING_BUFFER_CAPACITY * sizeof(Packet) / 1024);

    // Aligned allocation using aligned_alloc to satisfy the alignas(64) on the
    // ring buffer's internal array.
    auto* raw = static_cast<PacketRingBuffer*>(
        std::aligned_alloc(64, sizeof(PacketRingBuffer))
    );
    if (!raw)
    {
        std::fprintf(stderr, "[main] FATAL: aligned_alloc failed.\n");
        return EXIT_FAILURE;
    }
    // Placement-new to call the constructor on the aligned memory.
    new(raw) PacketRingBuffer{};
    std::unique_ptr<PacketRingBuffer, void(*)(PacketRingBuffer*)> ring(
        raw,
        [](PacketRingBuffer* p) {
            p->~PacketRingBuffer();
            std::free(p);  // This free() is at shutdown, not on the hot path.
        }
    );

    // Hint kernel to back the ring buffer with huge pages.
    os_utils::hintHugePages(raw, sizeof(PacketRingBuffer));

    // -----------------------------------------------------------------------
    // Step 2: Construct the UDPReceiver (Producer) and Processor (Consumer).
    // Both hold references to ring — no copying.
    // -----------------------------------------------------------------------
    UDPReceiver receiver(*ring, UDP_PORT);
    Processor   processor(*ring);

    // -----------------------------------------------------------------------
    // Step 3 & 4: Start Producer and Consumer threads.
    // -----------------------------------------------------------------------
    std::fprintf(stdout, "[main] Starting Producer thread (core %d)...\n", CORE_PRODUCER);
    std::thread producer_thread([&receiver] { receiver.run(); });
    os_utils::pinThreadToCore(producer_thread, CORE_PRODUCER);
    os_utils::setRealtimeScheduler(producer_thread, 80);

    std::fprintf(stdout, "[main] Starting Consumer thread (core %d)...\n", CORE_CONSUMER);
    std::thread consumer_thread([&processor] { processor.run(); });
    os_utils::pinThreadToCore(consumer_thread, CORE_CONSUMER);
    os_utils::setRealtimeScheduler(consumer_thread, 80);

    // -----------------------------------------------------------------------
    // Step 5: Brief warm-up — let threads reach steady state before blasting.
    // -----------------------------------------------------------------------
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // -----------------------------------------------------------------------
    // Step 6: Start MockSender on core 0.
    // -----------------------------------------------------------------------
    std::fprintf(stdout, "[main] Starting MockSender thread (core %d)...\n", CORE_SENDER);

    // wall-clock start time (used for total throughput calculation).
    const uint64_t t_wall_start_ns = os_utils::nanosecondNow();

    MockSender sender("127.0.0.1", UDP_PORT, TOTAL_PACKETS);
    std::thread sender_thread([&sender] { sender.run(); });
    os_utils::pinThreadToCore(sender_thread, CORE_SENDER);

    // -----------------------------------------------------------------------
    // Step 7: Wait for sender to finish.
    // -----------------------------------------------------------------------
    sender_thread.join();
    std::fprintf(stdout, "[main] MockSender finished. Waiting for pipeline drain...\n");

    // -----------------------------------------------------------------------
    // Step 8: Poll until all sent packets are processed (or 10 s timeout).
    // We compare packetsProcessed() against packetsSent() because some packets
    // may be in the ring buffer or still in-flight.
    // -----------------------------------------------------------------------
    const uint64_t sent = sender.packetsSent();
    auto drain_start = std::chrono::steady_clock::now();
    constexpr auto DRAIN_TIMEOUT = std::chrono::seconds(10);

    while (true)
    {
        uint64_t processed = processor.packetsProcessed();
        if (processed >= sent)
        {
            std::fprintf(stdout,
                "[main] All %lu packets processed.\n", processed);
            break;
        }

        auto elapsed = std::chrono::steady_clock::now() - drain_start;
        if (elapsed > DRAIN_TIMEOUT)
        {
            std::fprintf(stderr,
                "[main] TIMEOUT: only %lu/%lu packets processed.\n",
                processed, sent);
            break;
        }

        // Print progress every 100 ms.
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        std::fprintf(stdout, "[main] Progress: %lu / %lu processed...\r",
            processed, sent);
        std::fflush(stdout);
    }

    // -----------------------------------------------------------------------
    // Step 9: Graceful shutdown — signal threads to stop, then join.
    // -----------------------------------------------------------------------
    const uint64_t t_wall_end_ns = os_utils::nanosecondNow();

    receiver.stop();
    processor.stop();

    producer_thread.join();
    consumer_thread.join();

    // -----------------------------------------------------------------------
    // Step 10: Results.
    // -----------------------------------------------------------------------
    const double wall_time_ms =
        static_cast<double>(t_wall_end_ns - t_wall_start_ns) / 1'000'000.0;

    const uint64_t processed = processor.packetsProcessed();
    const double   throughput =
        (wall_time_ms > 0.0) ? (processed / (wall_time_ms / 1000.0)) : 0.0;

    std::fprintf(stdout, "\n");
    std::fprintf(stdout, "╔══════════════════════════════════════════════════════╗\n");
    std::fprintf(stdout, "║                    BENCHMARK RESULTS                  ║\n");
    std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
    std::fprintf(stdout, "║  Packets sent           : %-28lu ║\n", sent);
    std::fprintf(stdout, "║  Packets received       : %-28lu ║\n", receiver.packetsReceived());
    std::fprintf(stdout, "║  Packets dropped (ring) : %-28lu ║\n", receiver.packetsDropped());
    std::fprintf(stdout, "║  Packets processed      : %-28lu ║\n", processed);
    std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
    std::fprintf(stdout, "║  Wall-clock time        : %-24.3f ms  ║\n", wall_time_ms);
    std::fprintf(stdout, "║  Throughput             : %-21.0f pkt/s  ║\n", throughput);
    std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
    std::fprintf(stdout, "║  Avg end-to-end latency : %-24.3f µs  ║\n", processor.avgLatencyUs());
    std::fprintf(stdout, "║  Min end-to-end latency : %-24.3f µs  ║\n", processor.minLatencyUs());
    std::fprintf(stdout, "║  Max end-to-end latency : %-24.3f µs  ║\n", processor.maxLatencyUs());
    std::fprintf(stdout, "╚══════════════════════════════════════════════════════╝\n");

    processor.printSymbolStats();

    return EXIT_SUCCESS;
}
