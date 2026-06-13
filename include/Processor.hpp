// =============================================================================
// Processor.hpp — Lock-Free Consumer Thread & Per-Symbol Statistics Engine
// =============================================================================
//
// ROLE IN THE PIPELINE
//   The Processor owns the "Consumer" side of the SPSC ring buffer.  It:
//     1. Aggressively polls (busy-waits) the ring buffer for new packets.
//     2. Dispatches each packet to a per-symbol statistics accumulator.
//     3. Maintains EWMA price and total volume per symbol in a fixed-size array.
//
// SYMBOL MAPPING STRATEGY
//   Rather than a std::unordered_map (which involves heap allocation and hash
//   collision chains), we use a fixed array of MAX_SYMBOLS slots and a simple
//   linear-probe lookup keyed on the 8-byte symbol string.
//
//   The lookup is O(MAX_SYMBOLS) worst-case but O(1) in the common case when
//   symbols are consistently hashed to the same slot.  For a universe of ~100
//   symbols this is vastly faster than a hash table due to cache locality.
//
//   Alternative: for a known, compile-time-fixed symbol universe you would
//   precompute a perfect hash at startup.  This implementation uses a simple
//   FNV-1a hash + open addressing which is sufficient for a demo.
//
// BUSY POLLING vs. BLOCKING WAIT
//   The Consumer spins on ring_.pop() rather than blocking on a condvar.
//   Why? A condvar wake-up has ~1-5 µs OS overhead.  At 1 M packets/sec that
//   overhead would dominate processing time.  Spinning burns a dedicated CPU
//   core but achieves sub-microsecond wake latency.
//
// LATENCY TRACKING
//   Each Packet carries a sender-side timestamp (nanoseconds).  The Processor
//   reads CLOCK_MONOTONIC_RAW on arrival and computes the end-to-end latency.
//   The running min/max/sum are maintained lock-free in atomics so the main
//   thread can query them safely at any time.
// =============================================================================

#pragma once

#include <atomic>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <limits>

#include "types.hpp"
#include "RingBuffer.hpp"
#include "os_utils.hpp"

// Maximum number of distinct symbols the engine tracks simultaneously.
// 256 covers all common equity + futures symbols on a single exchange.
static constexpr std::size_t MAX_SYMBOLS = 256;

// ---------------------------------------------------------------------------
// FNV-1a 32-bit hash — fast, branch-free, good distribution for short strings.
// Used to map an 8-byte symbol to a slot index.
// ---------------------------------------------------------------------------
[[nodiscard]] inline uint32_t fnv1a_symbol(const char* sym, std::size_t len = 8) noexcept
{
    uint32_t hash = 2166136261u;  // FNV offset basis
    for (std::size_t i = 0; i < len && sym[i] != '\0'; ++i)
    {
        hash ^= static_cast<uint8_t>(sym[i]);
        hash *= 16777619u;         // FNV prime
    }
    return hash;
}

// ---------------------------------------------------------------------------
// SymbolTable — open-addressing hash map backed by a fixed-size array.
// No heap allocation.  All slots pre-allocated at construction time.
// ---------------------------------------------------------------------------
class SymbolTable
{
public:
    static constexpr std::size_t CAPACITY = MAX_SYMBOLS;

    SymbolTable() noexcept
    {
        // Zero-initialise all slots.
        for (auto& s : slots_)
        {
            std::memset(s.symbol, 0, 8);
            s.occupied = false;
        }
    }

    // Lookup or insert a symbol.  Returns a reference to its SymbolStats.
    // Guaranteed to succeed if fewer than CAPACITY distinct symbols are used.
    [[nodiscard]] SymbolStats& getOrCreate(const char* sym) noexcept
    {
        uint32_t    hash  = fnv1a_symbol(sym);
        std::size_t start = hash & (CAPACITY - 1);  // power-of-two mod
        std::size_t idx   = start;

        while (true)
        {
            Slot& slot = slots_[idx];
            if (!slot.occupied)
            {
                // Empty slot — insert.
                std::memcpy(slot.symbol, sym, 8);
                slot.occupied = true;
                ++count_;
                return slot.stats;
            }
            if (std::memcmp(slot.symbol, sym, 8) == 0)
            {
                // Found existing symbol.
                return slot.stats;
            }
            // Collision — linear probe.
            idx = (idx + 1) & (CAPACITY - 1);
            if (idx == start) [[unlikely]]
            {
                // Table is full — this should never happen with MAX_SYMBOLS=256
                // and a well-designed symbol universe.  Log and reuse idx 0.
                std::fprintf(stderr, "[SymbolTable] FATAL: symbol table full!\n");
                return slots_[0].stats;
            }
        }
    }

    std::size_t count() const noexcept { return count_; }

    // Dump all symbol statistics to stdout (called after the run loop).
    void printAll() const noexcept
    {
        std::fprintf(stdout, "\n%-10s %12s %15s %12s\n",
            "Symbol", "Ticks", "EWMA Price", "Total Volume");
        std::fprintf(stdout, "%s\n", std::string(55, '-').c_str());

        for (const auto& slot : slots_)
        {
            if (!slot.occupied) continue;
            char sym[9]{};
            std::memcpy(sym, slot.symbol, 8);
            std::fprintf(stdout, "%-10s %12lu %15.4f %12lu\n",
                sym,
                slot.stats.tick_count,
                slot.stats.ewma_price,
                slot.stats.total_volume);
        }
    }

private:
    struct alignas(64) Slot
    {
        char        symbol[8];
        bool        occupied;
        char        _pad[7];        // explicit padding before stats
        SymbolStats stats;
    };

    std::array<Slot, CAPACITY> slots_{};
    std::size_t                count_{0};
};

// =============================================================================
// Processor — Consumer thread entry point.
// =============================================================================
class Processor
{
public:
    explicit Processor(PacketRingBuffer& ring)
        : ring_(ring)
        , running_(false)
        , packets_processed_(0)
        , total_latency_ns_(0)
        , min_latency_ns_(std::numeric_limits<uint64_t>::max())
        , max_latency_ns_(0)
    {}

    // Non-copyable.
    Processor(const Processor&)            = delete;
    Processor& operator=(const Processor&) = delete;

    // -----------------------------------------------------------------------
    // run() — the Consumer thread's main loop.
    //
    // Loop logic:
    //   1. Call ring_.pop() — returns std::optional<Packet>.
    //   2. If empty, spin with __builtin_ia32_pause() (x86 PAUSE).
    //   3. On success:
    //      a. Compute end-to-end latency (now_ns - pkt.timestamp).
    //      b. Update per-symbol stats via the SymbolTable.
    //      c. Accumulate latency telemetry.
    // -----------------------------------------------------------------------
    void run() noexcept
    {
        running_.store(true, std::memory_order_relaxed);
        std::fprintf(stdout, "[Processor] Consumer loop started.\n");

        while (running_.load(std::memory_order_relaxed))
        {
            auto opt = ring_.pop();

            if (!opt.has_value()) [[unlikely]]
            {
                // Ring empty — yield the CPU hint and re-poll.
                __builtin_ia32_pause();
                continue;
            }

            const Packet& pkt = *opt;

            // ----------------------------------------------------------------
            // Latency measurement.
            // We use CLOCK_MONOTONIC_RAW to match what the sender used.
            // This gives us the full end-to-end pipeline latency:
            //   Network stack → recvfrom → ring buffer → here.
            // For inter-machine latency measurement you'd use PTP timestamps.
            // ----------------------------------------------------------------
            const uint64_t now_ns     = os_utils::nanosecondNow();
            const uint64_t latency_ns = (now_ns > pkt.timestamp)
                                         ? (now_ns - pkt.timestamp)
                                         : 0;

            // Update running statistics — all reads/writes are Consumer-local;
            // no synchronisation needed except for the atomic totals.
            total_latency_ns_.fetch_add(latency_ns, std::memory_order_relaxed);

            // Branchless min/max update.
            uint64_t cur_min = min_latency_ns_.load(std::memory_order_relaxed);
            while (latency_ns < cur_min &&
                   !min_latency_ns_.compare_exchange_weak(
                       cur_min, latency_ns,
                       std::memory_order_relaxed,
                       std::memory_order_relaxed))
            {}

            uint64_t cur_max = max_latency_ns_.load(std::memory_order_relaxed);
            while (latency_ns > cur_max &&
                   !max_latency_ns_.compare_exchange_weak(
                       cur_max, latency_ns,
                       std::memory_order_relaxed,
                       std::memory_order_relaxed))
            {}

            // ----------------------------------------------------------------
            // Dispatch to per-symbol statistics.
            // getOrCreate is O(1) amortised for a small symbol universe.
            // ----------------------------------------------------------------
            SymbolStats& stats = table_.getOrCreate(pkt.symbol);
            stats.update(pkt);

            ++packets_processed_;
        }

        std::fprintf(stdout,
            "[Processor] Exiting. Processed: %lu packets.\n",
            packets_processed_.load());
    }

    void stop() noexcept
    {
        running_.store(false, std::memory_order_release);
    }

    // -----------------------------------------------------------------------
    // Statistics accessors (safe to call from main thread after stop()).
    // -----------------------------------------------------------------------
    uint64_t packetsProcessed() const noexcept
    {
        return packets_processed_.load(std::memory_order_acquire);
    }

    // Average latency in microseconds (nanoseconds / 1000).
    double avgLatencyUs() const noexcept
    {
        uint64_t count = packets_processed_.load(std::memory_order_acquire);
        if (count == 0) return 0.0;
        return static_cast<double>(
            total_latency_ns_.load(std::memory_order_acquire)
        ) / static_cast<double>(count) / 1000.0;
    }

    double minLatencyUs() const noexcept
    {
        uint64_t v = min_latency_ns_.load(std::memory_order_acquire);
        return (v == std::numeric_limits<uint64_t>::max()) ? 0.0
            : static_cast<double>(v) / 1000.0;
    }

    double maxLatencyUs() const noexcept
    {
        return static_cast<double>(
            max_latency_ns_.load(std::memory_order_acquire)
        ) / 1000.0;
    }

    void printSymbolStats() const noexcept
    {
        table_.printAll();
    }

private:
    PacketRingBuffer& ring_;

    // Consumer-local (no cache-line sharing needed — only Consumer writes).
    SymbolTable table_;

    std::atomic<bool>     running_;
    std::atomic<uint64_t> packets_processed_;

    // Latency telemetry — written by Consumer, read by main reporting thread.
    // Placed on separate cache lines from each other to prevent spurious
    // invalidations on the Consumer's core when the reporter thread reads them.
    alignas(64) std::atomic<uint64_t> total_latency_ns_;
    alignas(64) std::atomic<uint64_t> min_latency_ns_;
    alignas(64) std::atomic<uint64_t> max_latency_ns_;
};
