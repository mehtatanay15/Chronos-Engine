// =============================================================================
// Processor.hpp — Lock-Free Consumer Thread & Per-Symbol Processing Engine
// =============================================================================
//
// v2 changes:
//   • SymbolTable::Slot now also holds an OrderBook per symbol.
//   • SymbolTable exposes getOrCreateFull() which returns both the stats and
//     the order book reference (avoids double hash lookup per packet).
//   • Processor now owns a StrategyEngine and calls evaluate() after each tick.
//   • Constructor takes a SignalRingBuffer& for the strategy signals.
// =============================================================================

#pragma once

#include <atomic>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <limits>
#include <string>

#include "types.hpp"
#include "RingBuffer.hpp"
#include "os_utils.hpp"
#include "OrderBook.hpp"
#include "StrategyEngine.hpp"

// Maximum number of distinct symbols the engine tracks simultaneously.
static constexpr std::size_t MAX_SYMBOLS = 256;

// ---------------------------------------------------------------------------
// FNV-1a 32-bit hash — fast, branch-free, good distribution for short strings.
// ---------------------------------------------------------------------------
[[nodiscard]] inline uint32_t fnv1a_symbol(const char* sym, std::size_t len = 8) noexcept
{
    uint32_t hash = 2166136261u;
    for (std::size_t i = 0; i < len && sym[i] != '\0'; ++i)
    {
        hash ^= static_cast<uint8_t>(sym[i]);
        hash *= 16777619u;
    }
    return hash;
}

// ---------------------------------------------------------------------------
// SymbolTable — open-addressing hash map backed by a fixed-size array.
// Each slot now holds SymbolStats AND an OrderBook so both are updated in
// a single lookup per packet.
// ---------------------------------------------------------------------------
class SymbolTable
{
public:
    static constexpr std::size_t CAPACITY = MAX_SYMBOLS;

    SymbolTable() noexcept
    {
        for (auto& s : slots_)
        {
            std::memset(s.symbol, 0, 8);
            s.occupied = false;
        }
    }

    // Packed return: references to both stats and order book for one symbol.
    // Returned by value (two pointers) — the compiler keeps them in registers.
    struct SlotRefs { SymbolStats& stats; OrderBook& book; };

    [[nodiscard]] SlotRefs getOrCreateFull(const char* sym) noexcept
    {
        uint32_t    hash  = fnv1a_symbol(sym);
        std::size_t start = hash & (CAPACITY - 1);
        std::size_t idx   = start;

        while (true)
        {
            Slot& slot = slots_[idx];
            if (!slot.occupied)
            {
                std::memcpy(slot.symbol, sym, 8);
                slot.occupied = true;
                ++count_;
                return { slot.stats, slot.book };
            }
            if (std::memcmp(slot.symbol, sym, 8) == 0)
                return { slot.stats, slot.book };

            idx = (idx + 1) & (CAPACITY - 1);
            if (idx == start) [[unlikely]]
            {
                std::fprintf(stderr, "[SymbolTable] FATAL: symbol table full!\n");
                return { slots_[0].stats, slots_[0].book };
            }
        }
    }

    std::size_t count() const noexcept { return count_; }

    void printAll() const noexcept
    {
        std::fprintf(stdout, "\n%-10s %12s %15s %12s %12s %12s\n",
            "Symbol", "Ticks", "EWMA Price", "Total Vol", "Spread %", "Imbalance");
        std::fprintf(stdout, "%s\n", std::string(80, '-').c_str());

        for (const auto& slot : slots_)
        {
            if (!slot.occupied) continue;
            char sym[9]{};
            std::memcpy(sym, slot.symbol, 8);
            std::fprintf(stdout, "%-10s %12lu %15.4f %12lu %11.4f%% %12.4f\n",
                sym,
                slot.stats.tick_count,
                slot.stats.ewma_price,
                slot.stats.total_volume,
                slot.book.isInitialized() ? slot.book.spreadPct() : 0.0,
                slot.book.isInitialized() ? slot.book.imbalance() : 0.0);
        }
    }

private:
    // Each Slot holds the symbol key, its running stats, and its order book.
    // Not cache-line aligned to a single line (the book is too large for that)
    // but the struct is sized so that the stats field is the first member
    // touched on every tick — which keeps it warm in L1.
    struct Slot
    {
        char        symbol[8];
        bool        occupied;
        char        _pad[7];
        SymbolStats stats;   // updated every tick
        OrderBook   book;    // updated every tick (synthesised from trade data)
    };

    std::array<Slot, CAPACITY> slots_{};
    std::size_t                count_{0};
};

// =============================================================================
// Processor — Consumer thread entry point (v2).
// =============================================================================
class Processor
{
public:
    // v2 constructor: takes both the packet ring and the signal ring.
    Processor(PacketRingBuffer& ring, SignalRingBuffer& sig_ring)
        : ring_(ring)
        , running_(false)
        , packets_processed_(0)
        , total_latency_ns_(0)
        , min_latency_ns_(std::numeric_limits<uint64_t>::max())
        , max_latency_ns_(0)
        , strategy_(sig_ring)
    {}

    Processor(const Processor&)            = delete;
    Processor& operator=(const Processor&) = delete;

    // -----------------------------------------------------------------------
    // run() — the Consumer thread's main loop (v2).
    //
    // Per-packet:
    //   1. pop() from PacketRingBuffer.
    //   2. Measure end-to-end latency.
    //   3. Update SymbolStats + OrderBook (single table lookup).
    //   4. Call StrategyEngine::evaluate() — may push a signal.
    // -----------------------------------------------------------------------
    void run() noexcept
    {
        running_.store(true, std::memory_order_relaxed);
        std::fprintf(stdout, "[Processor] Consumer loop started (v2 — with OrderBook + StrategyEngine).\n");

        while (running_.load(std::memory_order_relaxed))
        {
            auto opt = ring_.pop();

            if (!opt.has_value()) [[unlikely]]
            {
                __builtin_ia32_pause();
                continue;
            }

            const Packet& pkt = *opt;

            // ---- Latency measurement ----------------------------------------
            const uint64_t now_ns     = os_utils::nanosecondNow();
            const uint64_t latency_ns = (now_ns > pkt.timestamp)
                                         ? (now_ns - pkt.timestamp) : 0;

            total_latency_ns_.fetch_add(latency_ns, std::memory_order_relaxed);

            uint64_t cur_min = min_latency_ns_.load(std::memory_order_relaxed);
            while (latency_ns < cur_min &&
                   !min_latency_ns_.compare_exchange_weak(cur_min, latency_ns,
                       std::memory_order_relaxed, std::memory_order_relaxed)) {}

            uint64_t cur_max = max_latency_ns_.load(std::memory_order_relaxed);
            while (latency_ns > cur_max &&
                   !max_latency_ns_.compare_exchange_weak(cur_max, latency_ns,
                       std::memory_order_relaxed, std::memory_order_relaxed)) {}

            // ---- Single hash lookup: get stats + book for this symbol -------
            auto [stats, book] = table_.getOrCreateFull(pkt.symbol);

            // ---- Update statistics (EWMA price, total volume) ---------------
            stats.update(pkt);

            // ---- Update synthetic order book --------------------------------
            // The book estimates the current bid-ask spread and depth based on
            // trade price and volume, using the Kyle spread model.
            book.update(pkt.price, pkt.volume);

            // ---- Run all five trading strategies ----------------------------
            // evaluate() is O(1), ~50-80 ns, pushes to SignalRingBuffer if fired.
            strategy_.evaluate(pkt, stats, book);

            ++packets_processed_;
        }

        std::fprintf(stdout,
            "[Processor] Exiting. Processed: %lu packets. Signals emitted: %lu\n",
            packets_processed_.load(), strategy_.signalsEmitted());
    }

    void stop() noexcept
    {
        running_.store(false, std::memory_order_release);
    }

    // ---- Accessors ----------------------------------------------------------
    uint64_t packetsProcessed() const noexcept
    {
        return packets_processed_.load(std::memory_order_acquire);
    }

    double avgLatencyUs() const noexcept
    {
        uint64_t count = packets_processed_.load(std::memory_order_acquire);
        if (count == 0) return 0.0;
        return static_cast<double>(total_latency_ns_.load(std::memory_order_acquire))
               / static_cast<double>(count) / 1000.0;
    }

    double minLatencyUs() const noexcept
    {
        uint64_t v = min_latency_ns_.load(std::memory_order_acquire);
        return (v == std::numeric_limits<uint64_t>::max()) ? 0.0
            : static_cast<double>(v) / 1000.0;
    }

    double maxLatencyUs() const noexcept
    {
        return static_cast<double>(max_latency_ns_.load(std::memory_order_acquire))
               / 1000.0;
    }

    void printSymbolStats() const noexcept { table_.printAll(); }

    // Strategy telemetry for the summary report.
    uint64_t signalsEmitted() const noexcept { return strategy_.signalsEmitted(); }
    uint64_t buySignals()     const noexcept { return strategy_.buyCount(); }
    uint64_t sellSignals()    const noexcept { return strategy_.sellCount(); }
    uint64_t volSpikes()      const noexcept { return strategy_.volSpikeCount(); }
    uint64_t spreadAlerts()   const noexcept { return strategy_.spreadCount(); }
    uint64_t velocityAlerts() const noexcept { return strategy_.velocityCount(); }

private:
    PacketRingBuffer& ring_;
    SymbolTable       table_;
    StrategyEngine    strategy_;   // owns per-symbol strategy state + signal ring ref

    std::atomic<bool>     running_;
    std::atomic<uint64_t> packets_processed_;

    alignas(64) std::atomic<uint64_t> total_latency_ns_;
    alignas(64) std::atomic<uint64_t> min_latency_ns_;
    alignas(64) std::atomic<uint64_t> max_latency_ns_;
};
