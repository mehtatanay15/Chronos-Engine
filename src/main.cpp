// =============================================================================
// main.cpp — Chronos Engine v2 Entry Point
// =============================================================================
//
// v2 PIPELINE
//
//   ┌─────────────────────────────────────────────────────────────────────┐
//   │  Core 0  MockSender (default) OR PcapReplayer (--pcap <file>)       │
//   └──────────────────────────────┬──────────────────────────────────────┘
//                                  │ UDP datagrams
//   ┌──────────────────────────────▼──────────────────────────────────────┐
//   │  Core 1  UDPReceiver → PacketRingBuffer (SPSC, 65 536 slots)        │
//   └──────────────────────────────┬──────────────────────────────────────┘
//                                  │ atomic acquire/release
//   ┌──────────────────────────────▼──────────────────────────────────────┐
//   │  Core 2  Processor (EWMA + OrderBook + StrategyEngine)              │
//   │           → SignalRingBuffer (SPSC, 4 096 slots)                    │
//   └──────────────────────────────┬──────────────────────────────────────┘
//                                  │ atomic acquire/release
//   ┌──────────────────────────────▼──────────────────────────────────────┐
//   │  Core 3  OrderWriter → signals.csv                                  │
//   └─────────────────────────────────────────────────────────────────────┘
//
// COMMAND LINE
//   ./chronos_engine                          — MockSender mode (1M packets)
//   ./chronos_engine --pcap <file.pcap>       — PCAP replay, fast mode
//   ./chronos_engine --pcap <file.pcap> --realtime  — PCAP replay, real timing
// =============================================================================

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <chrono>
#include <atomic>
#include <csignal>
#include <string>

#include "types.hpp"
#include "RingBuffer.hpp"
#include "UDPReceiver.hpp"
#include "Processor.hpp"
#include "MockSender.hpp"
#include "PcapReplayer.hpp"
#include "OrderWriter.hpp"
#include "os_utils.hpp"

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------
static constexpr uint16_t  UDP_PORT       = 9999;
static constexpr uint64_t  TOTAL_PACKETS  = 1'000'000;  // MockSender mode
static constexpr int       CORE_SENDER    = 0;
static constexpr int       CORE_PRODUCER  = 1;
static constexpr int       CORE_CONSUMER  = 2;
static constexpr int       CORE_WRITER    = 3;

static std::atomic<bool> g_running{true};

void signalHandler(int /*sig*/)
{
    g_running.store(false, std::memory_order_release);
}

// ---------------------------------------------------------------------------
// Banner
// ---------------------------------------------------------------------------
static void printBanner(bool pcap_mode, const char* pcap_path, bool realtime)
{
    std::fprintf(stdout, "\n");
    std::fprintf(stdout, "╔══════════════════════════════════════════════════════╗\n");
    std::fprintf(stdout, "║    CHRONOS — Low-Latency Packet Processing Engine     ║\n");
    std::fprintf(stdout, "║    HFT Ticker Plant Simulation  v2.0                  ║\n");
    std::fprintf(stdout, "╚══════════════════════════════════════════════════════╝\n");
    std::fprintf(stdout, "\n");
    std::fprintf(stdout, "  Mode           : %s\n",
        pcap_mode ? (realtime ? "PCAP Replay (realtime)" : "PCAP Replay (fast)") : "MockSender (synthetic)");
    if (pcap_mode)
        std::fprintf(stdout, "  PCAP file      : %s\n", pcap_path);
    else
        std::fprintf(stdout, "  Total packets  : %lu\n", TOTAL_PACKETS);
    std::fprintf(stdout, "  UDP port       : %u\n",   UDP_PORT);
    std::fprintf(stdout, "  Ring capacity  : %zu slots (packets)\n", RING_BUFFER_CAPACITY);
    std::fprintf(stdout, "  Signal ring    : %zu slots\n", SIGNAL_RING_CAPACITY);
    std::fprintf(stdout, "  Packet size    : %zu bytes\n", sizeof(Packet));
    std::fprintf(stdout, "  Core layout    : Sender→%d  Producer→%d  Consumer→%d  Writer→%d\n",
        CORE_SENDER, CORE_PRODUCER, CORE_CONSUMER, CORE_WRITER);
    std::fprintf(stdout, "\n");
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------
int main(int argc, char* argv[])
{
    std::signal(SIGINT, signalHandler);

    // --- Parse command line --------------------------------------------------
    bool        pcap_mode   = false;
    bool        realtime    = false;
    const char* pcap_path   = nullptr;

    for (int i = 1; i < argc; ++i)
    {
        if (std::strcmp(argv[i], "--pcap") == 0 && i + 1 < argc)
        {
            pcap_mode = true;
            pcap_path = argv[++i];
        }
        else if (std::strcmp(argv[i], "--realtime") == 0)
        {
            realtime = true;
        }
    }

    printBanner(pcap_mode, pcap_path, realtime);

    // -----------------------------------------------------------------------
    // Step 1: Allocate ring buffers.
    // Packet ring: 65 536 slots × 64 bytes = 4 MB
    // Signal ring:  4 096 slots × 64 bytes = 256 KB
    // Both are aligned to 64-byte cache line boundaries.
    // -----------------------------------------------------------------------
    std::fprintf(stdout, "[main] Allocating ring buffers...\n");

    auto* pkt_raw = static_cast<PacketRingBuffer*>(
        std::aligned_alloc(64, sizeof(PacketRingBuffer)));
    if (!pkt_raw) { std::fprintf(stderr, "[main] FATAL: OOM.\n"); return EXIT_FAILURE; }
    new(pkt_raw) PacketRingBuffer{};

    auto* sig_raw = static_cast<SignalRingBuffer*>(
        std::aligned_alloc(64, sizeof(SignalRingBuffer)));
    if (!sig_raw) { std::fprintf(stderr, "[main] FATAL: OOM.\n"); return EXIT_FAILURE; }
    new(sig_raw) SignalRingBuffer{};

    // Hint kernel to use huge pages for the packet ring (4 MB → 2 huge pages).
    os_utils::hintHugePages(pkt_raw, sizeof(PacketRingBuffer));

    // RAII cleanup at program exit.
    struct RingDeleter
    {
        PacketRingBuffer* pr;
        SignalRingBuffer* sr;
        ~RingDeleter()
        {
            pr->~PacketRingBuffer(); std::free(pr);
            sr->~SignalRingBuffer(); std::free(sr);
        }
    } ring_guard{ pkt_raw, sig_raw };

    // -----------------------------------------------------------------------
    // Step 2: Construct components.
    // -----------------------------------------------------------------------
    UDPReceiver receiver(*pkt_raw, UDP_PORT);
    Processor   processor(*pkt_raw, *sig_raw);
    OrderWriter writer(*sig_raw, "signals.csv");

    // -----------------------------------------------------------------------
    // Step 3-4: Start Producer (Core 1) and Consumer (Core 2) threads.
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
    // Step 4b: Start OrderWriter (Core 3).
    // -----------------------------------------------------------------------
    std::fprintf(stdout, "[main] Starting OrderWriter thread (core %d)...\n", CORE_WRITER);
    std::thread writer_thread([&writer] { writer.run(); });
    os_utils::pinThreadToCore(writer_thread, CORE_WRITER);

    // -----------------------------------------------------------------------
    // Step 5: Warm-up delay.
    // -----------------------------------------------------------------------
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // -----------------------------------------------------------------------
    // Step 6: Start Sender (Core 0) — either MockSender or PcapReplayer.
    // -----------------------------------------------------------------------
    const uint64_t t_wall_start_ns = os_utils::nanosecondNow();

    uint64_t      sent         = 0;
    std::thread   sender_thread;

    if (pcap_mode)
    {
        std::fprintf(stdout,
            "[main] Starting PcapReplayer (core %d): %s ...\n",
            CORE_SENDER, pcap_path);

        auto* replayer = new PcapReplayer(pcap_path, "127.0.0.1", UDP_PORT, realtime);
        sender_thread = std::thread([replayer] {
            replayer->run();
        });
        os_utils::pinThreadToCore(sender_thread, CORE_SENDER);
        sender_thread.join();

        sent = replayer->packetsReplayed();
        std::fprintf(stdout,
            "[main] PcapReplayer finished. Replayed: %lu, Skipped: %lu\n",
            replayer->packetsReplayed(), replayer->packetsSkipped());
        delete replayer;
    }
    else
    {
        std::fprintf(stdout,
            "[main] Starting MockSender (core %d): %lu packets...\n",
            CORE_SENDER, TOTAL_PACKETS);

        MockSender mock_sender("127.0.0.1", UDP_PORT, TOTAL_PACKETS);
        sender_thread = std::thread([&mock_sender] { mock_sender.run(); });
        os_utils::pinThreadToCore(sender_thread, CORE_SENDER);
        sender_thread.join();

        sent = mock_sender.packetsSent();
    }

    // -----------------------------------------------------------------------
    // Step 7: Drain — wait for Processor to consume all packets.
    // -----------------------------------------------------------------------
    std::fprintf(stdout, "[main] Sender done. Waiting for pipeline drain...\n");
    auto drain_start = std::chrono::steady_clock::now();
    constexpr auto DRAIN_TIMEOUT = std::chrono::seconds(15);

    while (true)
    {
        uint64_t processed = processor.packetsProcessed();
        if (processed >= sent) { std::fprintf(stdout, "\n[main] All %lu packets processed.\n", processed); break; }
        if (std::chrono::steady_clock::now() - drain_start > DRAIN_TIMEOUT)
        {
            std::fprintf(stderr, "\n[main] TIMEOUT: %lu/%lu processed.\n", processed, sent);
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        std::fprintf(stdout, "[main] Progress: %lu / %lu...  \r", processed, sent);
        std::fflush(stdout);
    }

    // -----------------------------------------------------------------------
    // Step 8: Shutdown.
    // -----------------------------------------------------------------------
    const uint64_t t_wall_end_ns = os_utils::nanosecondNow();

    receiver.stop();
    processor.stop();
    writer.stop();

    producer_thread.join();
    consumer_thread.join();
    writer_thread.join();

    // -----------------------------------------------------------------------
    // Step 9: Results.
    // -----------------------------------------------------------------------
    const double wall_ms    = static_cast<double>(t_wall_end_ns - t_wall_start_ns) / 1e6;
    const uint64_t processed = processor.packetsProcessed();
    const double throughput  = (wall_ms > 0.0) ? (processed / (wall_ms / 1000.0)) : 0.0;

    std::fprintf(stdout, "\n");
    std::fprintf(stdout, "╔══════════════════════════════════════════════════════╗\n");
    std::fprintf(stdout, "║                    BENCHMARK RESULTS                  ║\n");
    std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
    std::fprintf(stdout, "║  Packets sent           : %-28lu ║\n", sent);
    std::fprintf(stdout, "║  Packets received       : %-28lu ║\n", receiver.packetsReceived());
    std::fprintf(stdout, "║  Packets dropped (ring) : %-28lu ║\n", receiver.packetsDropped());
    std::fprintf(stdout, "║  Packets processed      : %-28lu ║\n", processed);
    std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
    std::fprintf(stdout, "║  Wall-clock time        : %-24.3f ms  ║\n", wall_ms);
    std::fprintf(stdout, "║  Throughput             : %-21.0f pkt/s  ║\n", throughput);
    std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
    std::fprintf(stdout, "║  Avg end-to-end latency : %-24.3f µs  ║\n", processor.avgLatencyUs());
    std::fprintf(stdout, "║  Min end-to-end latency : %-24.3f µs  ║\n", processor.minLatencyUs());
    std::fprintf(stdout, "║  Max end-to-end latency : %-24.3f µs  ║\n", processor.maxLatencyUs());
    std::fprintf(stdout, "╚══════════════════════════════════════════════════════╝\n");

    writer.printSummary();
    processor.printSymbolStats();

    std::fprintf(stdout, "\nSignals written to: signals.csv\n");
    std::fprintf(stdout, "Run: head -20 signals.csv  to see the first signals.\n\n");

    return EXIT_SUCCESS;
}
