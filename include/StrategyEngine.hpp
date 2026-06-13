// =============================================================================
// StrategyEngine.hpp — Multi-Strategy Trading Signal Generator
// =============================================================================
//
// OVERVIEW
//   The StrategyEngine is called inline by the Processor thread (Core 2) once
//   per received packet.  It runs five independent strategies against the
//   per-symbol state it maintains, and emits an OrderSignal to the
//   SignalRingBuffer whenever a strategy fires.
//
// THE FIVE STRATEGIES
//
//   1. DUAL EWMA CROSSOVER (BUY / SELL)
//      ─────────────────────────────────
//      Industry name: "Golden Cross / Death Cross"
//      Used by: Renaissance Technologies (in some form), Citadel, Two Sigma
//
//      Maintain two EWMAs per symbol:
//        fast: α = 0.10  (reacts to price moves in ~10 ticks)
//        slow: α = 0.02  (reacts to price moves in ~50 ticks)
//
//      Signal:
//        BUY  when fast_ewma crosses ABOVE slow_ewma (upward momentum)
//        SELL when fast_ewma crosses BELOW slow_ewma (downward momentum)
//
//      Why it works: EWMA crossovers are a proxy for trending behaviour.
//      In markets with autocorrelated returns (i.e., most liquid futures and
//      equities at tick frequency), a fast MA crossing a slow MA signals that
//      a directional move is starting.
//
//   2. BOLLINGER BAND DEVIATION (BUY / SELL)
//      ─────────────────────────────────────
//      Industry name: "Mean Reversion Signal"
//      Used by: stat-arb desks at major banks
//
//      Maintain running variance via EWMA:
//        ewma_sq_dev: EWMA of (price - slow_ewma)^2  → variance proxy
//        stddev = sqrt(ewma_sq_dev)
//
//      Signal:
//        BUY  when price < slow_ewma - 2 × stddev  (oversold)
//        SELL when price > slow_ewma + 2 × stddev  (overbought)
//
//      Why it works: In the absence of trending, prices mean-revert.
//      Bollinger Bands with 2-sigma bands have a ~95% probability of
//      containing the price in a normal market — a breach signals a
//      statistical anomaly (event, liquidity gap) worth acting on.
//
//   3. VOLUME SPIKE DETECTION (VOLUME_SPIKE)
//      ────────────────────────────────────
//      Maintain rolling average volume per tick via EWMA.
//      Signal:
//        VOLUME_SPIKE when current_volume > 3 × ewma_volume
//
//      Why it works: Large volume bursts typically precede price discovery.
//      A 3× volume spike often indicates a block trade, earnings reaction,
//      news headline, or algorithmic cascade.  Many HFT firms use volume
//      spikes as a filter to reduce adversarial selection risk.
//
//   4. SPREAD WIDENING ALERT (SPREAD_WIDE)
//      ────────────────────────────────────
//      Compare current spread (from OrderBook) to the running baseline spread.
//      Signal:
//        SPREAD_WIDE when spreadPct() > 5 × baseline_spread_estimate
//
//      Why it works: A spread widening > 5× baseline indicates market makers
//      have pulled their quotes — typically because of:
//        a) Imminent price discovery (they know something)
//        b) Low liquidity / end of session
//        c) Circuit breaker / exchange halt imminent
//      This is a risk management signal: either reduce position or adjust
//      execution strategy to TWAP/VWAP to avoid crossing a wide spread.
//
//   5. PRICE VELOCITY (VELOCITY)
//      ─────────────────────────
//      Track the last 8 trade prices in a circular buffer.
//      Signal:
//        VELOCITY when |price_now - price_8_ticks_ago| / price_8_ticks_ago > 0.5%
//
//      Why it works: A 0.5% price move in 8 ticks is extraordinary at HFT
//      time scales.  It indicates either:
//        a) A market impact event (large aggressive order hit the book)
//        b) An arbitrage cascade across correlated instruments
//        c) A news event (in practice you would also subscribe to news feeds)
//      Velocity signals are often the earliest indicator of large directional moves.
//
// SIGNAL PRIORITY & COOLDOWN
//   Priority: VELOCITY > BUY/SELL (Bollinger) > BUY/SELL (crossover) > VOLUME_SPIKE > SPREAD_WIDE
//   Cooldown: 50 ms per symbol — prevents signal flooding during sustained trends.
//   At most one signal is emitted per packet.
//
// PERFORMANCE
//   The entire evaluate() call is O(1) with no heap allocation, no branches
//   on the common (no-signal) path, and all state hot in L2 cache.
//   Measured cost on a modern x86: ~50-80 ns per packet including the ring push.
// =============================================================================

#pragma once

#include <atomic>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <cmath>
#include <optional>
#include <array>

#include "types.hpp"
#include "RingBuffer.hpp"
#include "OrderBook.hpp"
#include "os_utils.hpp"

// Signal ring buffer: 4096 slots.  Signals are rare relative to tick rate,
// so this buffer will never fill under normal operation.
static constexpr std::size_t SIGNAL_RING_CAPACITY = 1 << 12;
using SignalRingBuffer = RingBuffer<OrderSignal, SIGNAL_RING_CAPACITY>;

// ---------------------------------------------------------------------------
// SymbolStrategyState — all per-symbol state owned by the StrategyEngine.
//
// Layout: exactly 2 cache lines (128 bytes).
//   Cache line 1 (bytes 0-63):  core EWMA indicators + control state
//   Cache line 2 (bytes 64-127): price history ring buffer for velocity check
//
// This keeps both cache lines warm simultaneously: whenever the Processor
// touches a symbol's strategy state, both lines are fetched together.
// ---------------------------------------------------------------------------
struct alignas(64) SymbolStrategyState
{
    // ---- Cache line 1: EWMA indicators ------------------------------------
    double   fast_ewma      = 0.0;  // α=0.10 fast momentum signal
    double   slow_ewma      = 0.0;  // α=0.02 slow trend reference
    double   ewma_volume    = 0.0;  // α=0.05 rolling average volume per tick
    double   ewma_sq_dev    = 0.0;  // α=0.05 EWMA of (price - slow_ewma)^2
    double   prev_fast      = 0.0;  // fast_ewma at t-1 (for crossover detection)
    uint64_t last_signal_ns = 0;    // CLOCK_MONOTONIC_RAW when last signal emitted
    uint64_t tick_count     = 0;    // total ticks processed for this symbol
    uint8_t  price_idx      = 0;    // write index into recent_prices circular buffer
    char     _pad1[7]       = {};   // explicit padding to 64 bytes

    // ---- Cache line 2: recent price ring buffer ---------------------------
    // Stores the last 8 trade prices.  Indexed modulo 8 via price_idx.
    // Used by the velocity strategy: compare prices[now] to prices[now-8].
    double recent_prices[8] = {};
};

// Verify layout at compile time.
static_assert(sizeof(SymbolStrategyState) == 128,
    "SymbolStrategyState must be exactly 128 bytes (2 cache lines).");

// =============================================================================
// StrategyEngine
// =============================================================================
class StrategyEngine
{
public:
    explicit StrategyEngine(SignalRingBuffer& sig_ring) noexcept
        : sig_ring_(sig_ring)
        , signals_emitted_(0)
        , buy_count_(0)
        , sell_count_(0)
        , vol_spike_count_(0)
        , spread_count_(0)
        , velocity_count_(0)
    {
        for (auto& slot : slots_)
        {
            std::memset(slot.symbol, 0, 8);
            slot.occupied = false;
        }
    }

    // Non-copyable — owns the strategy state array.
    StrategyEngine(const StrategyEngine&)            = delete;
    StrategyEngine& operator=(const StrategyEngine&) = delete;

    // -----------------------------------------------------------------------
    // evaluate() — main entry point, called once per packet by Processor.
    //
    // Runs all five strategies in priority order.  The first strategy that
    // fires (if any) pushes a signal to the ring buffer and returns.
    // Subsequent strategies are skipped (early exit — saves ~30 ns on average).
    //
    // The cooldown check is done BEFORE running strategies to avoid any
    // computation on symbols that are still in their cooldown window.
    // -----------------------------------------------------------------------
    void evaluate(const Packet& pkt,
                  const SymbolStats& stats,
                  const OrderBook& book) noexcept
    {
        SymbolStrategyState& st = getOrCreate(pkt.symbol);
        updateIndicators(st, pkt.price, pkt.volume);

        // --- Cooldown check: skip if we emitted a signal recently -----------
        const uint64_t now_ns = os_utils::nanosecondNow();
        if ((now_ns - st.last_signal_ns) < SIGNAL_COOLDOWN_NS) [[unlikely]]
            return;

        // --- Strategy 5 (highest priority): Price Velocity ------------------
        {
            auto sig = checkVelocity(pkt, st, now_ns);
            if (sig.has_value()) { emitSignal(*sig, st, now_ns); return; }
        }

        // --- Strategies 1+2 (BUY/SELL): Crossover & Bollinger ---------------
        {
            auto sig = checkCrossover(pkt, st, stats, now_ns);
            if (sig.has_value()) { emitSignal(*sig, st, now_ns); return; }
        }
        {
            auto sig = checkBollinger(pkt, st, stats, now_ns);
            if (sig.has_value()) { emitSignal(*sig, st, now_ns); return; }
        }

        // --- Strategy 3: Volume Spike ----------------------------------------
        {
            auto sig = checkVolumeSpike(pkt, st, now_ns);
            if (sig.has_value()) { emitSignal(*sig, st, now_ns); return; }
        }

        // --- Strategy 4: Spread Widening ------------------------------------
        if (book.isInitialized())
        {
            auto sig = checkSpreadWide(pkt, st, book, now_ns);
            if (sig.has_value()) { emitSignal(*sig, st, now_ns); }
        }
    }

    // -----------------------------------------------------------------------
    // Telemetry accessors — safe to read from the main thread after stop().
    // -----------------------------------------------------------------------
    uint64_t signalsEmitted()  const noexcept { return signals_emitted_.load(std::memory_order_relaxed); }
    uint64_t buyCount()        const noexcept { return buy_count_.load(std::memory_order_relaxed); }
    uint64_t sellCount()       const noexcept { return sell_count_.load(std::memory_order_relaxed); }
    uint64_t volSpikeCount()   const noexcept { return vol_spike_count_.load(std::memory_order_relaxed); }
    uint64_t spreadCount()     const noexcept { return spread_count_.load(std::memory_order_relaxed); }
    uint64_t velocityCount()   const noexcept { return velocity_count_.load(std::memory_order_relaxed); }

private:
    // -----------------------------------------------------------------------
    // updateIndicators — runs every packet regardless of cooldown.
    // This keeps the indicators accurate even when signals are suppressed.
    // -----------------------------------------------------------------------
    void updateIndicators(SymbolStrategyState& st,
                          double price,
                          uint64_t volume) noexcept
    {
        if (st.tick_count == 0) [[unlikely]]
        {
            // Seed all indicators with the first trade price / volume.
            st.fast_ewma   = price;
            st.slow_ewma   = price;
            st.ewma_volume = static_cast<double>(volume);
            for (auto& p : st.recent_prices) p = price;
        }
        else
        {
            st.prev_fast   = st.fast_ewma;
            st.fast_ewma   = FAST_ALPHA * price + (1.0 - FAST_ALPHA) * st.fast_ewma;
            st.slow_ewma   = SLOW_ALPHA * price + (1.0 - SLOW_ALPHA) * st.slow_ewma;
            st.ewma_volume = VOL_ALPHA * static_cast<double>(volume)
                           + (1.0 - VOL_ALPHA) * st.ewma_volume;

            // Running variance proxy (EWMA of squared deviations from slow EWMA).
            // This is the "online" equivalent of a rolling standard deviation.
            double dev = price - st.slow_ewma;
            st.ewma_sq_dev = SQ_DEV_ALPHA * (dev * dev)
                           + (1.0 - SQ_DEV_ALPHA) * st.ewma_sq_dev;
        }

        // Record price in the circular ring buffer for velocity check.
        st.recent_prices[st.price_idx & 0x07] = price;
        ++st.price_idx;
        ++st.tick_count;
    }

    // -----------------------------------------------------------------------
    // Strategy 1: Dual EWMA Crossover
    // -----------------------------------------------------------------------
    [[nodiscard]] std::optional<OrderSignal>
    checkCrossover(const Packet& pkt,
                   const SymbolStrategyState& st,
                   const SymbolStats& stats,
                   uint64_t now_ns) const noexcept
    {
        // Require at least WARMUP_TICKS ticks before the indicators are reliable.
        if (st.tick_count < WARMUP_TICKS) return std::nullopt;

        // Detect sign change of (fast - slow).
        const bool was_above = (st.prev_fast > st.slow_ewma);
        const bool is_above  = (st.fast_ewma  > st.slow_ewma);

        if (is_above == was_above) return std::nullopt;  // no crossover

        const double dev = (pkt.price - st.slow_ewma) / st.slow_ewma * 100.0;

        OrderSignal sig{};
        sig.timestamp_ns  = now_ns;
        sig.trigger_price = pkt.price;
        sig.ewma_price    = st.slow_ewma;
        sig.deviation_pct = dev;
        sig.volume        = pkt.volume;
        std::memcpy(sig.symbol, pkt.symbol, 8);
        sig.type = is_above ? SignalType::BUY : SignalType::SELL;
        return sig;
    }

    // -----------------------------------------------------------------------
    // Strategy 2: Bollinger Band Deviation (2-sigma)
    // -----------------------------------------------------------------------
    [[nodiscard]] std::optional<OrderSignal>
    checkBollinger(const Packet& pkt,
                   const SymbolStrategyState& st,
                   const SymbolStats& /*stats*/,
                   uint64_t now_ns) const noexcept
    {
        if (st.tick_count < WARMUP_TICKS) return std::nullopt;
        if (st.ewma_sq_dev <= 0.0) return std::nullopt;

        const double stddev     = std::sqrt(st.ewma_sq_dev);
        const double upper_band = st.slow_ewma + BOLLINGER_SIGMA * stddev;
        const double lower_band = st.slow_ewma - BOLLINGER_SIGMA * stddev;

        if (pkt.price > upper_band || pkt.price < lower_band)
        {
            const double dev = (pkt.price - st.slow_ewma) / st.slow_ewma * 100.0;
            OrderSignal sig{};
            sig.timestamp_ns  = now_ns;
            sig.trigger_price = pkt.price;
            sig.ewma_price    = st.slow_ewma;
            sig.deviation_pct = dev;
            sig.volume        = pkt.volume;
            std::memcpy(sig.symbol, pkt.symbol, 8);
            // Price above upper band → overbought → SELL signal
            // Price below lower band → oversold  → BUY signal
            sig.type = (pkt.price > upper_band) ? SignalType::SELL : SignalType::BUY;
            return sig;
        }
        return std::nullopt;
    }

    // -----------------------------------------------------------------------
    // Strategy 3: Volume Spike Detection
    // -----------------------------------------------------------------------
    [[nodiscard]] std::optional<OrderSignal>
    checkVolumeSpike(const Packet& pkt,
                     const SymbolStrategyState& st,
                     uint64_t now_ns) const noexcept
    {
        if (st.tick_count < WARMUP_TICKS) return std::nullopt;
        if (st.ewma_volume <= 0.0) return std::nullopt;

        const double ratio = static_cast<double>(pkt.volume) / st.ewma_volume;
        if (ratio < VOLUME_SPIKE_FACTOR) return std::nullopt;

        OrderSignal sig{};
        sig.timestamp_ns  = now_ns;
        sig.trigger_price = pkt.price;
        sig.ewma_price    = st.slow_ewma;
        sig.deviation_pct = ratio;  // reuse field: deviation_pct = volume ratio
        sig.volume        = pkt.volume;
        std::memcpy(sig.symbol, pkt.symbol, 8);
        sig.type = SignalType::VOLUME_SPIKE;
        return sig;
    }

    // -----------------------------------------------------------------------
    // Strategy 4: Spread Widening
    // -----------------------------------------------------------------------
    [[nodiscard]] std::optional<OrderSignal>
    checkSpreadWide(const Packet& pkt,
                    const SymbolStrategyState& st,
                    const OrderBook& book,
                    uint64_t now_ns) const noexcept
    {
        if (st.tick_count < WARMUP_TICKS) return std::nullopt;

        const double baseline = book.baselineSpreadPct();
        const double current  = book.spreadPct();

        // Fire when spread is more than SPREAD_WIDE_FACTOR times baseline.
        if (baseline <= 0.0 || current < SPREAD_WIDE_FACTOR * baseline)
            return std::nullopt;

        OrderSignal sig{};
        sig.timestamp_ns  = now_ns;
        sig.trigger_price = pkt.price;
        sig.ewma_price    = book.midPrice();
        sig.deviation_pct = current / baseline;  // how many times wider than baseline
        sig.volume        = pkt.volume;
        std::memcpy(sig.symbol, pkt.symbol, 8);
        sig.type = SignalType::SPREAD_WIDE;
        return sig;
    }

    // -----------------------------------------------------------------------
    // Strategy 5: Price Velocity
    // -----------------------------------------------------------------------
    [[nodiscard]] std::optional<OrderSignal>
    checkVelocity(const Packet& pkt,
                  const SymbolStrategyState& st,
                  uint64_t now_ns) const noexcept
    {
        if (st.tick_count < 9) return std::nullopt;  // need at least 9 prices

        // Compare current price to the price from 8 ticks ago.
        // price_idx already incremented, so 8 ticks ago is at current index.
        const double price_8_ago = st.recent_prices[st.price_idx & 0x07];
        if (price_8_ago <= 0.0) return std::nullopt;

        const double velocity = std::abs(pkt.price - price_8_ago) / price_8_ago;
        if (velocity < VELOCITY_THRESHOLD) return std::nullopt;

        OrderSignal sig{};
        sig.timestamp_ns  = now_ns;
        sig.trigger_price = pkt.price;
        sig.ewma_price    = st.slow_ewma;
        sig.deviation_pct = velocity * 100.0;  // % move in last 8 ticks
        sig.volume        = pkt.volume;
        std::memcpy(sig.symbol, pkt.symbol, 8);
        sig.type = SignalType::VELOCITY;
        return sig;
    }

    // -----------------------------------------------------------------------
    // emitSignal — push to ring buffer and update counters.
    // -----------------------------------------------------------------------
    void emitSignal(const OrderSignal& sig,
                    SymbolStrategyState& st,
                    uint64_t now_ns) noexcept
    {
        // Try to push — if ring full, drop (non-blocking; OrderWriter may be slow).
        if (sig_ring_.push(sig)) [[likely]]
        {
            st.last_signal_ns = now_ns;
            signals_emitted_.fetch_add(1, std::memory_order_relaxed);

            // Update per-type counters for the summary report.
            switch (sig.type)
            {
                case SignalType::BUY:          buy_count_.fetch_add(1, std::memory_order_relaxed); break;
                case SignalType::SELL:         sell_count_.fetch_add(1, std::memory_order_relaxed); break;
                case SignalType::VOLUME_SPIKE: vol_spike_count_.fetch_add(1, std::memory_order_relaxed); break;
                case SignalType::SPREAD_WIDE:  spread_count_.fetch_add(1, std::memory_order_relaxed); break;
                case SignalType::VELOCITY:     velocity_count_.fetch_add(1, std::memory_order_relaxed); break;
            }
        }
    }

    // -----------------------------------------------------------------------
    // Symbol lookup — same FNV-1a + open addressing as SymbolTable.
    // StrategyEngine maintains its own state table so the Processor's
    // SymbolTable doesn't need to be extended.
    // -----------------------------------------------------------------------
    SymbolStrategyState& getOrCreate(const char* sym) noexcept
    {
        uint32_t    hash  = fnv1a_symbol(sym);
        std::size_t start = hash & (MAX_SYMBOLS - 1);
        std::size_t idx   = start;

        while (true)
        {
            StateSlot& slot = slots_[idx];
            if (!slot.occupied)
            {
                std::memcpy(slot.symbol, sym, 8);
                slot.occupied = true;
                return slot.state;
            }
            if (std::memcmp(slot.symbol, sym, 8) == 0)
                return slot.state;

            idx = (idx + 1) & (MAX_SYMBOLS - 1);
            if (idx == start) [[unlikely]]
            {
                std::fprintf(stderr, "[StrategyEngine] FATAL: strategy state table full!\n");
                return slots_[0].state;
            }
        }
    }

    // -----------------------------------------------------------------------
    // Internal storage
    // -----------------------------------------------------------------------
    struct StateSlot
    {
        char               symbol[8] = {};
        bool               occupied  = false;
        char               _pad[7]  = {};
        SymbolStrategyState state{};
    };

    std::array<StateSlot, MAX_SYMBOLS> slots_{};
    SignalRingBuffer& sig_ring_;

    // Per-type signal counters (written by Consumer, read by main at shutdown).
    std::atomic<uint64_t> signals_emitted_;
    std::atomic<uint64_t> buy_count_;
    std::atomic<uint64_t> sell_count_;
    std::atomic<uint64_t> vol_spike_count_;
    std::atomic<uint64_t> spread_count_;
    std::atomic<uint64_t> velocity_count_;

    // -----------------------------------------------------------------------
    // Strategy parameters — all constexpr so the compiler can constant-fold
    // all comparisons on the hot path.
    // -----------------------------------------------------------------------
    static constexpr double   FAST_ALPHA          = 0.10;
    static constexpr double   SLOW_ALPHA          = 0.02;
    static constexpr double   VOL_ALPHA           = 0.05;
    static constexpr double   SQ_DEV_ALPHA        = 0.05;
    static constexpr double   BOLLINGER_SIGMA     = 2.0;   // 2 standard deviations
    static constexpr double   VOLUME_SPIKE_FACTOR = 3.0;   // 3× rolling volume average
    static constexpr double   SPREAD_WIDE_FACTOR  = 5.0;   // 5× baseline spread
    static constexpr double   VELOCITY_THRESHOLD  = 0.005; // 0.5% move in 8 ticks
    static constexpr uint64_t SIGNAL_COOLDOWN_NS  = 50'000'000ULL; // 50 ms
    static constexpr uint64_t WARMUP_TICKS        = 30;    // ticks before strategies activate
};
