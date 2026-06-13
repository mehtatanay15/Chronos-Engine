// =============================================================================
// types.hpp — Core Data Models for Chronos Engine
// =============================================================================
// Design Philosophy:
//   Every byte matters in HFT. The Packet struct is:
//     1. __attribute__((packed)) — eliminates all compiler-inserted padding
//        so the struct is exactly as small as its fields demand.
//     2. alignas(64)            — aligns to a 64-byte cache line boundary.
//        If a Packet spans two cache lines the CPU must issue two cache-line
//        fetches instead of one, doubling memory latency on every read.
//   Keeping the hot-path struct within one cache line is a fundamental
//   optimization in latency-sensitive code.
// =============================================================================

#pragma once

#include <cstdint>
#include <cstring>

// ---------------------------------------------------------------------------
// Packet — represents a single market-tick received off the wire.
//
// Field layout (intentionally ordered largest-to-smallest to minimise natural
// alignment holes even without __attribute__((packed))):
//
//   timestamp  : 8 bytes   — nanoseconds since epoch
//   price      : 8 bytes   — IEEE-754 double
//   volume     : 4 bytes
//   symbol     : 8 bytes   — null-terminated ticker, e.g. "AAPL\0\0\0\0"
//                            8 chars covers most exchange symbols + NUL.
//   ─────────────────────
//   Total raw  : 28 bytes  — fits well within a 64-byte cache line.
// ---------------------------------------------------------------------------
struct alignas(64) Packet
{
    uint64_t timestamp;   // nanoseconds since Unix epoch (CLOCK_REALTIME_COARSE)
    double   price;       // last-trade price
    uint32_t volume;      // number of shares / contracts in this tick
    char     symbol[8];   // null-padded ticker symbol

    // Convenience factory — used by the mock sender and unit tests.
    // No heap allocation; everything is value-constructed.
    static Packet make(const char* sym, double px, uint32_t vol, uint64_t ts) noexcept
    {
        Packet p{};
        p.timestamp = ts;
        p.price     = px;
        p.volume    = vol;
        // strncpy to avoid buffer overflow; remaining bytes stay zero.
        std::strncpy(p.symbol, sym, sizeof(p.symbol));
        return p;
    }
} __attribute__((packed));

// Compile-time guard: ensure the struct still fits in a single cache line.
// If new fields push it past 64 bytes this produces a clear error message.
static_assert(sizeof(Packet) <= 64,
    "Packet exceeds one cache line (64 bytes). Refactor to avoid extra memory latency.");

// ---------------------------------------------------------------------------
// SymbolStats — per-symbol rolling statistics maintained by the Processor.
//
// Also cache-line aligned so that two worker threads cannot accidentally
// share a cache line that holds stats for two different symbols (false sharing).
// ---------------------------------------------------------------------------
struct alignas(64) SymbolStats
{
    double   ewma_price  = 0.0;   // Exponentially Weighted Moving Average price
    uint64_t total_volume = 0;    // cumulative volume seen for this symbol
    uint64_t tick_count   = 0;    // number of ticks processed

    // EWMA smoothing factor α ∈ (0, 1).
    // α = 0.1 → slow-moving average (more weight on history)
    // α = 0.9 → fast-moving average (more weight on recent price)
    // The optimal α depends on the tick frequency; 0.05 is a common HFT default.
    static constexpr double ALPHA = 0.05;

    // Update statistics with a new tick — called exclusively from the Consumer
    // thread so no synchronisation is needed here.
    inline void update(const Packet& pkt) noexcept
    {
        // Welford-style EWMA: avoids the repeated multiply of the full history.
        // On first tick: ewma_price == 0.0, so we seed it with the first price.
        if (tick_count == 0) [[unlikely]]
            ewma_price = pkt.price;
        else
            ewma_price = ALPHA * pkt.price + (1.0 - ALPHA) * ewma_price;

        total_volume += pkt.volume;
        ++tick_count;
    }
};
