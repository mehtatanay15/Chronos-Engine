// =============================================================================
// OrderWriter.hpp — Lock-Free Signal Consumer + CSV Writer (Core 3)
// =============================================================================
//
// ROLE IN THE PIPELINE
//   The OrderWriter is the terminal stage of the v2 pipeline.  It:
//     1. Runs on its own dedicated thread (Core 3), pinned and isolated.
//     2. Aggressively polls the SignalRingBuffer (same SPSC pattern as the
//        Processor polling the PacketRingBuffer).
//     3. Formats each OrderSignal as a CSV row and writes it to signals.csv.
//     4. Accumulates per-type counters for the final summary report.
//
// WHY A DEDICATED THREAD FOR FILE I/O?
//   File I/O (even buffered fwrite/fflush) involves kernel transitions that
//   can take 1–50 µs.  Doing this on the Processor thread (Core 2) would
//   inject multi-microsecond jitter into the hot path every time a signal
//   fires.  Offloading to Core 3 keeps the Processor's latency deterministic.
//   The price is one additional core — acceptable in a real HFT deployment
//   where cores are dedicated per function.
//
// CSV FORMAT
//   The output file (signals.csv) has this schema:
//
//   timestamp_ns, symbol, signal_type, trigger_price, ewma_price,
//   deviation_pct, volume, bid, ask, spread_pct, micro_price, imbalance
//
//   Fields:
//     timestamp_ns  — CLOCK_MONOTONIC_RAW nanoseconds when signal fired
//     symbol        — ticker (e.g. "AAPL")
//     signal_type   — "BUY" | "SELL" | "VOL_SPIKE" | "SPREAD_WIDE" | "VELOCITY"
//     trigger_price — the last-trade price that triggered the signal
//     ewma_price    — slow EWMA at signal time (the reference price)
//     deviation_pct — % deviation of trigger_price from ewma_price (or other ref)
//     volume        — trade volume of the triggering tick
//
//   This file can be loaded directly into Python pandas, R, or Excel for
//   post-trade analysis and strategy backtesting.
//
// WRITE STRATEGY
//   Writes are buffered by the standard C library (setvbuf with 64 KB buffer).
//   fflush() is called every FLUSH_INTERVAL_SIGNALS signals (default: 128)
//   to ensure data is not lost on crash while minimising kernel transitions.
// =============================================================================

#pragma once

#include <cstdio>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <atomic>

#include "types.hpp"
#include "StrategyEngine.hpp"
#include "os_utils.hpp"

class OrderWriter
{
public:
    // -----------------------------------------------------------------------
    // Constructor — opens signals.csv and writes the CSV header.
    //
    // Parameters:
    //   sig_ring  — shared SignalRingBuffer (written by StrategyEngine,
    //               read here). Must outlive this object.
    //   filepath  — path to output file. Overwritten on each run.
    // -----------------------------------------------------------------------
    explicit OrderWriter(SignalRingBuffer& sig_ring,
                         const char* filepath = "signals.csv")
        : sig_ring_(sig_ring)
        , running_(false)
        , signals_written_(0)
        , buy_count_(0)
        , sell_count_(0)
        , vol_spike_count_(0)
        , spread_count_(0)
        , velocity_count_(0)
    {
        file_ = std::fopen(filepath, "w");
        if (!file_)
        {
            std::fprintf(stderr,
                "[OrderWriter] FATAL: cannot open %s for writing.\n", filepath);
            std::abort();
        }

        // 64 KB write buffer — reduces kernel transitions by batching writes.
        std::setvbuf(file_, nullptr, _IOFBF, 65536);

        // Write CSV header row.
        std::fprintf(file_,
            "timestamp_ns,symbol,signal_type,trigger_price,"
            "ewma_price,deviation_pct,volume\n");

        std::fprintf(stdout,
            "[OrderWriter] Writing signals to: %s\n", filepath);
    }

    ~OrderWriter()
    {
        if (file_)
        {
            std::fflush(file_);
            std::fclose(file_);
        }
    }

    // Non-copyable — owns a file handle.
    OrderWriter(const OrderWriter&)            = delete;
    OrderWriter& operator=(const OrderWriter&) = delete;

    // -----------------------------------------------------------------------
    // run() — the OrderWriter thread's main loop.
    //
    // Spins on sig_ring_.pop() and writes each signal to the CSV file.
    // Flushes every FLUSH_INTERVAL signals to avoid data loss.
    // -----------------------------------------------------------------------
    void run() noexcept
    {
        running_.store(true, std::memory_order_relaxed);
        std::fprintf(stdout, "[OrderWriter] Signal writer loop started.\n");

        uint64_t signals_since_flush = 0;

        while (running_.load(std::memory_order_relaxed))
        {
            auto opt = sig_ring_.pop();

            if (!opt.has_value()) [[likely]]  // likely: signals are sparse
            {
                // Ring empty — spin-wait.
                __builtin_ia32_pause();
                continue;
            }

            const OrderSignal& sig = *opt;
            writeSignal(sig);
            ++signals_since_flush;

            // Flush periodically to ensure data durability without constant
            // kernel transitions.
            if (signals_since_flush >= FLUSH_INTERVAL) [[unlikely]]
            {
                std::fflush(file_);
                signals_since_flush = 0;
            }
        }

        // Final flush on shutdown to ensure all signals are written.
        std::fflush(file_);
        std::fprintf(stdout,
            "[OrderWriter] Exiting. Wrote %lu signals.\n",
            signals_written_.load());
    }

    void stop() noexcept
    {
        // Drain remaining signals before stopping.
        // Give the ring buffer 5ms to empty after the Processor stops.
        // In practice this will complete in microseconds.
        for (int i = 0; i < 5000; ++i)
        {
            auto opt = sig_ring_.pop();
            if (opt.has_value())
            {
                writeSignal(*opt);
                i = 0;  // reset timer whenever we find a signal
            }
            else
            {
                struct timespec ts{ 0, 1'000'000 }; // 1ms
                nanosleep(&ts, nullptr);
            }
        }
        std::fflush(file_);
        running_.store(false, std::memory_order_release);
    }

    // -----------------------------------------------------------------------
    // Summary accessors — safe to call from main thread after stop().
    // -----------------------------------------------------------------------
    uint64_t signalsWritten()  const noexcept { return signals_written_.load(std::memory_order_acquire); }
    uint64_t buyCount()        const noexcept { return buy_count_.load(std::memory_order_relaxed); }
    uint64_t sellCount()       const noexcept { return sell_count_.load(std::memory_order_relaxed); }
    uint64_t volSpikeCount()   const noexcept { return vol_spike_count_.load(std::memory_order_relaxed); }
    uint64_t spreadCount()     const noexcept { return spread_count_.load(std::memory_order_relaxed); }
    uint64_t velocityCount()   const noexcept { return velocity_count_.load(std::memory_order_relaxed); }

    void printSummary() const noexcept
    {
        std::fprintf(stdout, "\n");
        std::fprintf(stdout, "╔══════════════════════════════════════════════════════╗\n");
        std::fprintf(stdout, "║               STRATEGY ENGINE SIGNALS                 ║\n");
        std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
        std::fprintf(stdout, "║  BUY  signals (EWMA crossover / Bollinger)  : %-8lu ║\n", buyCount());
        std::fprintf(stdout, "║  SELL signals (EWMA crossover / Bollinger)  : %-8lu ║\n", sellCount());
        std::fprintf(stdout, "║  VOLUME SPIKE signals                       : %-8lu ║\n", volSpikeCount());
        std::fprintf(stdout, "║  SPREAD WIDE signals                        : %-8lu ║\n", spreadCount());
        std::fprintf(stdout, "║  VELOCITY signals                           : %-8lu ║\n", velocityCount());
        std::fprintf(stdout, "╠══════════════════════════════════════════════════════╣\n");
        std::fprintf(stdout, "║  Total signals written to signals.csv       : %-8lu ║\n", signalsWritten());
        std::fprintf(stdout, "╚══════════════════════════════════════════════════════╝\n");
    }

private:
    // -----------------------------------------------------------------------
    // writeSignal — format and write one CSV row.
    // Called only from the OrderWriter thread, so no synchronisation needed.
    // -----------------------------------------------------------------------
    void writeSignal(const OrderSignal& sig) noexcept
    {
        // Null-terminate symbol for safe printf.
        char sym[9] = {};
        std::memcpy(sym, sig.symbol, 8);

        std::fprintf(file_,
            "%lu,%s,%s,%.4f,%.4f,%.4f,%lu\n",
            sig.timestamp_ns,
            sym,
            signalTypeName(sig.type),
            sig.trigger_price,
            sig.ewma_price,
            sig.deviation_pct,
            sig.volume
        );

        // Update per-type counters.
        signals_written_.fetch_add(1, std::memory_order_relaxed);
        switch (sig.type)
        {
            case SignalType::BUY:          buy_count_.fetch_add(1, std::memory_order_relaxed); break;
            case SignalType::SELL:         sell_count_.fetch_add(1, std::memory_order_relaxed); break;
            case SignalType::VOLUME_SPIKE: vol_spike_count_.fetch_add(1, std::memory_order_relaxed); break;
            case SignalType::SPREAD_WIDE:  spread_count_.fetch_add(1, std::memory_order_relaxed); break;
            case SignalType::VELOCITY:     velocity_count_.fetch_add(1, std::memory_order_relaxed); break;
        }
    }

    SignalRingBuffer& sig_ring_;
    FILE*             file_ = nullptr;

    std::atomic<bool>     running_;
    std::atomic<uint64_t> signals_written_;
    std::atomic<uint64_t> buy_count_;
    std::atomic<uint64_t> sell_count_;
    std::atomic<uint64_t> vol_spike_count_;
    std::atomic<uint64_t> spread_count_;
    std::atomic<uint64_t> velocity_count_;

    // Flush every 128 signals (~reasonable trade-off between durability and cost).
    static constexpr uint64_t FLUSH_INTERVAL = 128;
};
