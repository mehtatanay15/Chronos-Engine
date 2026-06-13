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
#include <cstddef>

// ---------------------------------------------------------------------------
// MAX_SYMBOLS — maximum number of distinct instruments tracked simultaneously.
// 256 slots uses a power-of-two so the hash mod is a single AND instruction.
// Shared by SymbolTable (Processor.hpp) and StrategyEngine (StrategyEngine.hpp).
// ---------------------------------------------------------------------------
static constexpr std::size_t MAX_SYMBOLS = 256;

// ---------------------------------------------------------------------------
// FNV-1a 32-bit hash — maps an 8-byte symbol string to a slot index.
// Defined here so StrategyEngine.hpp can use it without depending on
// Processor.hpp, which would create a circular include.
// ---------------------------------------------------------------------------
[[nodiscard]] inline uint32_t fnv1a_symbol(const char* sym,
                                            std::size_t len = 8) noexcept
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
        // Copy up to 8 bytes of the symbol name.
        // p{} already zero-initialised symbol[], so null-termination is
        // guaranteed even if sym is exactly 8 chars long.
        // A manual loop avoids -Wstringop-truncation warnings from strncpy
        // and avoids portability issues with std::strnlen.
        for (std::size_t i = 0; i < sizeof(p.symbol) && sym[i] != '\0'; ++i)
        {
            p.symbol[i] = sym[i];
        }
        return p;
    }
} __attribute__((packed));

// Compile-time guard: ensure the struct still fits in a single cache line.
// If new fields push it past 64 bytes this produces a clear error message.
static_assert(sizeof(Packet) <= 64,
    "Packet exceeds one cache line (64 bytes). Refactor to avoid extra memory latency.");

// PKT_WIRE_SIZE — the number of bytes that a Packet occupies in a UDP
// datagram / pcap file payload.
//
// sizeof(Packet) == 64 because alignas(64) forces the compiler to pad the
// struct to a 64-byte multiple (36 bytes of tail padding are added after
// the 28 bytes of actual fields).  Those padding bytes MUST NOT be written
// to disk or sent in a datagram — only the 28 meaningful bytes travel on
// the wire so that generator and replayer agree on the frame size.
//
//   timestamp  8 bytes
//   price      8 bytes
//   volume     4 bytes
//   symbol     8 bytes
//   ──────────────────
//   total     28 bytes
static constexpr uint32_t PKT_WIRE_SIZE = 28;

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

// =============================================================================
// v2 Data Models — Order Book, Strategy Signals
// =============================================================================

// ---------------------------------------------------------------------------
// SignalType — the category of a trading signal emitted by StrategyEngine.
//
// Each type corresponds to a distinct market condition detected by one of the
// strategy rules running inside the Processor thread.
// ---------------------------------------------------------------------------
enum class SignalType : uint8_t
{
    BUY          = 0,  // Bullish: fast EWMA crossed above slow EWMA (golden cross)
                       //  OR price touched lower Bollinger Band (mean-reversion buy)
    SELL         = 1,  // Bearish: fast EWMA crossed below slow EWMA (death cross)
                       //  OR price touched upper Bollinger Band (mean-reversion sell)
    VOLUME_SPIKE = 2,  // Volume burst > 3x rolling average — likely institutional order or news
    SPREAD_WIDE  = 3,  // Bid-ask spread > 5x baseline — low liquidity / market stress
    VELOCITY     = 4,  // Price moved > 0.5% in 8 ticks — possible news event or algo cascade
};

// Human-readable name — used in CSV output and console reporting.
[[nodiscard]] inline const char* signalTypeName(SignalType t) noexcept
{
    switch (t)
    {
        case SignalType::BUY:          return "BUY";
        case SignalType::SELL:         return "SELL";
        case SignalType::VOLUME_SPIKE: return "VOL_SPIKE";
        case SignalType::SPREAD_WIDE:  return "SPREAD_WIDE";
        case SignalType::VELOCITY:     return "VELOCITY";
        default:                       return "UNKNOWN";
    }
}

// ---------------------------------------------------------------------------
// OrderSignal — one trading signal emitted by the StrategyEngine.
//
// Written to the SignalRingBuffer by the Processor thread (Core 2) and
// consumed by the OrderWriter thread (Core 3) which logs it to signals.csv.
//
// Field layout chosen to fit exactly in one 64-byte cache line so that a
// sequential scan of the signal ring never splits a signal across two lines.
// ---------------------------------------------------------------------------
struct alignas(64) OrderSignal
{
    uint64_t   timestamp_ns;    // 8 — CLOCK_MONOTONIC_RAW when signal fired
    double     trigger_price;   // 8 — the price that caused this signal
    double     ewma_price;      // 8 — slow EWMA at signal time (reference)
    double     deviation_pct;   // 8 — % deviation of price from reference
    uint64_t   volume;          // 8 — volume of the triggering tick
    char       symbol[8];       // 8 — null-padded ticker symbol
    SignalType type;            // 1 — which strategy fired
    char       _pad[7];         // 7 — padding → total = 56 bytes < 64 bytes
};

static_assert(sizeof(OrderSignal) <= 64,
    "OrderSignal exceeds one cache line. Remove fields or restructure.");

// ---------------------------------------------------------------------------
// PriceLevel — one resting order level in the synthetic L2 order book.
// ---------------------------------------------------------------------------
struct PriceLevel
{
    double   price    = 0.0;  // price of this level
    uint64_t quantity = 0;    // resting quantity (shares / contracts)
};
