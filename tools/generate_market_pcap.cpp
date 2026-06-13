// =============================================================================
// generate_market_pcap.cpp — Realistic Market Data PCAP Generator
// =============================================================================
//
// PURPOSE
//   This tool generates a standard-format PCAP file containing realistic
//   simulated equity market data designed to exercise all five strategies
//   in the StrategyEngine.  The file can be:
//     a) Replayed through the Chronos engine via PcapReplayer
//     b) Opened in Wireshark for inspection
//     c) Fed into any tool that understands standard pcap format
//
// MARKET SCENARIOS EMBEDDED IN THE GENERATED FILE
//   The generator creates 8 scenarios across 16 symbols.  Each scenario is
//   designed to trigger specific signals in the StrategyEngine.
//
//   SCENARIO 1 — Normal Market (all 16 symbols, ~3000 ticks each)
//     GBM price model: µ=0 (no drift), σ=0.001 per tick
//     Volume: log-normal with mean=300 shares, stddev=80
//     Expected signals: occasional Bollinger touches (2-sigma)
//
//   SCENARIO 2 — Flash Crash (MSFT, ticks 2000–2080)
//     Price drops 7% in 80 ticks then recovers over 200 ticks
//     Volume spikes 8× during the crash (panic selling)
//     Expected signals:
//       → VELOCITY (rapid downward move, triggers first)
//       → VOL_SPIKE (8× volume during crash)
//       → SELL (death cross as fast EWMA collapses)
//       → BUY (Bollinger lower band touch during recovery)
//
//   SCENARIO 3 — Bullish Trend (NVDA, all ticks)
//     GBM: µ=0.0003 per tick (strong positive drift)
//     Expected signals:
//       → BUY (fast EWMA crosses above slow EWMA early in session)
//
//   SCENARIO 4 — Bearish Trend (META, all ticks)
//     GBM: µ=-0.0002 per tick (sustained sell-off)
//     Expected signals:
//       → SELL (fast EWMA crosses below slow EWMA)
//
//   SCENARIO 5 — High Volatility (TSLA, all ticks)
//     GBM: σ=0.005 (5× normal volatility)
//     Spread widens due to high σ estimate in OrderBook
//     Expected signals:
//       → SPREAD_WIDE (spread > 5× baseline repeatedly)
//       → VELOCITY (frequent 0.5% moves in 8 ticks)
//       → BUY / SELL (frequent Bollinger breaches)
//
//   SCENARIO 6 — Institutional Block Trade (JPM, tick 4000)
//     Single tick with 50× normal volume (block trade)
//     Expected signals:
//       → VOL_SPIKE (50× volume ratio)
//
//   SCENARIO 7 — Mean Reversion Opportunity (XOM, ticks 1500–1600)
//     Price artificially pushed 3 stddev above slow EWMA for 50 ticks
//     Then reverts to mean.
//     Expected signals:
//       → SELL (Bollinger upper band breach)
//       → BUY (Bollinger lower band touch on reversion)
//
//   SCENARIO 8 — Market Microstructure Stress (V, ticks 3000–3100)
//     Volume drops to near zero, spread widens dramatically
//     Expected signals:
//       → SPREAD_WIDE (spread > 5× baseline)
//
// OUTPUT FILES
//   market_data_test.pcap  — the main pcap file (binary, standard format)
//   scenario_report.txt    — human-readable log of all embedded events with
//                            their expected signal types and tick numbers.
//                            Use this to verify the strategy engine detects them.
//
// BUILD
//   Compiled automatically as part of the CMake project (target: generate_pcap).
//   Run from the build directory:
//     ./generate_pcap [output.pcap]
//
// =============================================================================

#include <cstdio>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <cmath>
#include <random>
#include <string>
#include <vector>
#include <arpa/inet.h>    // htons, htonl

// Include our Packet definition.
#include "../include/types.hpp"

// =============================================================================
// PCAP binary format structures (standard pcap, not pcapng)
// =============================================================================

struct PcapGlobalHeader
{
    uint32_t magic_number  = 0xa1b2c3d4;  // little-endian magic
    uint16_t version_major = 2;
    uint16_t version_minor = 4;
    int32_t  thiszone      = 0;           // UTC
    uint32_t sigfigs       = 0;
    uint32_t snaplen       = 65535;
    uint32_t network       = 1;           // LINKTYPE_ETHERNET
} __attribute__((packed));

struct PcapPacketHeader
{
    uint32_t ts_sec;
    uint32_t ts_usec;
    uint32_t incl_len;
    uint32_t orig_len;
} __attribute__((packed));

// Minimal Ethernet + IPv4 + UDP frame wrapping our Packet struct.
struct EthernetHeader
{
    uint8_t  dst[6]      = {0x00,0x00,0x00,0x00,0x00,0x01};
    uint8_t  src[6]      = {0x00,0x00,0x00,0x00,0x00,0x02};
    uint16_t ethertype   = 0;  // set to htons(0x0800) in constructor
} __attribute__((packed));

struct IPv4Header
{
    uint8_t  ver_ihl      = 0x45;  // version=4, IHL=5 (20 bytes, no options)
    uint8_t  dscp_ecn     = 0x00;
    uint16_t total_length = 0;     // set per packet
    uint16_t id           = 0x0000;
    uint16_t flags_frag   = 0x0000;
    uint8_t  ttl          = 64;
    uint8_t  protocol     = 17;    // UDP
    uint16_t checksum     = 0x0000; // not computed (pcap tools accept 0)
    uint32_t src_ip       = 0;     // 127.0.0.1, set in constructor
    uint32_t dst_ip       = 0;
} __attribute__((packed));

struct UDPHeader
{
    uint16_t src_port = 0;  // set in constructor
    uint16_t dst_port = 0;
    uint16_t length   = 0;  // set per packet
    uint16_t checksum = 0x0000;
} __attribute__((packed));

// The complete frame written per captured packet.
struct Frame
{
    EthernetHeader eth;
    IPv4Header     ip;
    UDPHeader      udp;
    Packet         payload;
} __attribute__((packed));

// =============================================================================
// Market data generator — Geometric Brownian Motion + events
// =============================================================================

// GBM step: S(t+dt) = S(t) * exp((µ - σ²/2)*dt + σ*sqrt(dt)*Z)
// where Z ~ N(0,1).
// dt = 1 tick (dimensionless — µ and σ are in per-tick units).
static double gbm_step(double S, double mu, double sigma,
                        std::mt19937& rng) noexcept
{
    static std::normal_distribution<double> ndist(0.0, 1.0);
    return S * std::exp((mu - 0.5 * sigma * sigma) + sigma * ndist(rng));
}

// Log-normal volume: exp(µ + σ*Z) where Z ~ N(0,1).
// Mean volume = exp(µ + σ²/2).
static uint32_t logNormalVolume(double mu_log, double sigma_log,
                                 std::mt19937& rng) noexcept
{
    static std::normal_distribution<double> ndist(0.0, 1.0);
    double v = std::exp(mu_log + sigma_log * ndist(rng));
    return static_cast<uint32_t>(std::max(10.0, v));
}

// =============================================================================
// ScenarioLog — records what events were embedded so the user can verify them.
// =============================================================================
struct Event
{
    std::string symbol;
    uint64_t    tick;
    std::string description;
    std::string expected_signals;
};

// =============================================================================
// write_packet — writes one Frame to the pcap file.
// =============================================================================
static void write_packet(FILE* pcap_out,
                          const Frame& frame,
                          uint64_t pcap_ts_us)
{
    const uint32_t frame_len = static_cast<uint32_t>(sizeof(Frame));

    PcapPacketHeader pkt_hdr{};
    pkt_hdr.ts_sec   = static_cast<uint32_t>(pcap_ts_us / 1'000'000ULL);
    pkt_hdr.ts_usec  = static_cast<uint32_t>(pcap_ts_us % 1'000'000ULL);
    pkt_hdr.incl_len = frame_len;
    pkt_hdr.orig_len = frame_len;

    std::fwrite(&pkt_hdr, sizeof(pkt_hdr), 1, pcap_out);
    std::fwrite(&frame,   sizeof(frame),   1, pcap_out);
}

// =============================================================================
// build_frame — populate a Frame for a given Packet, filling in L2/L3/L4.
// =============================================================================
static Frame build_frame(const Packet& pkt)
{
    Frame f{};

    // Ethernet
    f.eth.dst[0] = 0x00; f.eth.dst[1] = 0x00; f.eth.dst[2] = 0x00;
    f.eth.dst[3] = 0x00; f.eth.dst[4] = 0x00; f.eth.dst[5] = 0x01;
    f.eth.src[0] = 0x00; f.eth.src[1] = 0x00; f.eth.src[2] = 0x00;
    f.eth.src[3] = 0x00; f.eth.src[4] = 0x00; f.eth.src[5] = 0x02;
    f.eth.ethertype = htons(0x0800);

    // IPv4
    const uint16_t ip_total = static_cast<uint16_t>(
        sizeof(IPv4Header) + sizeof(UDPHeader) + sizeof(Packet));
    f.ip.ver_ihl      = 0x45;
    f.ip.dscp_ecn     = 0x00;
    f.ip.total_length = htons(ip_total);
    f.ip.id           = 0x0000;
    f.ip.flags_frag   = 0x0000;
    f.ip.ttl          = 64;
    f.ip.protocol     = 17;
    f.ip.checksum     = 0x0000;
    f.ip.src_ip       = htonl(0x7f000001);  // 127.0.0.1
    f.ip.dst_ip       = htonl(0x7f000001);

    // UDP
    const uint16_t udp_len = static_cast<uint16_t>(sizeof(UDPHeader) + sizeof(Packet));
    f.udp.src_port = htons(12345);
    f.udp.dst_port = htons(9999);
    f.udp.length   = htons(udp_len);
    f.udp.checksum = 0x0000;

    // Payload
    f.payload = pkt;

    return f;
}

// =============================================================================
// main
// =============================================================================
int main(int argc, char* argv[])
{
    const char* out_path = (argc > 1) ? argv[1] : "market_data_test.pcap";

    FILE* pcap_out = std::fopen(out_path, "wb");
    if (!pcap_out)
    {
        std::fprintf(stderr, "FATAL: cannot open output file '%s'\n", out_path);
        return EXIT_FAILURE;
    }

    // Write global pcap header.
    PcapGlobalHeader global_hdr{};
    std::fwrite(&global_hdr, sizeof(global_hdr), 1, pcap_out);

    // Open scenario report.
    FILE* report = std::fopen("scenario_report.txt", "w");
    if (!report)
    {
        std::fprintf(stderr, "FATAL: cannot open scenario_report.txt\n");
        return EXIT_FAILURE;
    }

    // Reproducible RNG for deterministic test data.
    std::mt19937 rng(42);

    // -------------------------------------------------------------------------
    // Symbol universe — 16 equities matching MockSender.
    // Each has a base price, normal mu (drift), normal sigma (volatility).
    // -------------------------------------------------------------------------
    struct SymbolDef
    {
        const char* name;
        double base_price;
        double mu_normal;   // per-tick drift (0 = random walk)
        double sig_normal;  // per-tick volatility
    };

    static const SymbolDef SYMS[] = {
        { "AAPL",  182.50, 0.00000, 0.001  },
        { "MSFT",  415.30, 0.00000, 0.001  },  // flash crash injected
        { "GOOGL", 141.80, 0.00000, 0.001  },
        { "AMZN",  178.25, 0.00000, 0.001  },
        { "TSLA",  248.50, 0.00000, 0.005  },  // high volatility
        { "NVDA",  875.00, 0.00030, 0.001  },  // bull trend
        { "META",  503.80, -0.0002, 0.001  },  // bear trend
        { "BRK",   394.60, 0.00000, 0.001  },
        { "JPM",   198.30, 0.00000, 0.001  },  // block trade injected
        { "V",     278.90, 0.00000, 0.001  },  // liquidity stress injected
        { "UNH",   526.40, 0.00000, 0.001  },
        { "JNJ",   147.60, 0.00000, 0.001  },
        { "XOM",   118.90, 0.00000, 0.001  },  // mean reversion scenario
        { "WMT",   167.30, 0.00000, 0.001  },
        { "PG",    165.20, 0.00000, 0.001  },
        { "HD",    372.80, 0.00000, 0.001  },
    };
    static constexpr int N_SYMS = 16;

    // Ticks per symbol.
    static constexpr uint64_t TICKS_PER_SYM = 5000;

    // Base pcap timestamp: 2024-01-02 14:30:00 UTC (NYSE market open).
    // Unix timestamp: 1704202200 seconds.
    static constexpr uint64_t BASE_TS_SEC = 1704202200ULL;
    static constexpr uint64_t BASE_TS_US  = BASE_TS_SEC * 1'000'000ULL;

    // Inter-packet interval: 100 µs = HFT tick rate.
    static constexpr uint64_t TICK_INTERVAL_US = 100;

    // Current price per symbol.
    double prices[N_SYMS];
    for (int i = 0; i < N_SYMS; ++i) prices[i] = SYMS[i].base_price;

    uint64_t total_packets = 0;
    uint64_t pcap_ts_us    = BASE_TS_US;

    std::fprintf(report, "Chronos Engine — Market Data Scenario Report\n");
    std::fprintf(report, "Generated PCAP: %s\n", out_path);
    std::fprintf(report, "Symbols: %d | Ticks/Symbol: %lu\n\n", N_SYMS, TICKS_PER_SYM);
    std::fprintf(report, "%-10s %-8s %-10s %-10s %-40s\n",
        "Symbol", "Tick", "Price", "Volume", "Event/Expected Signals");
    std::fprintf(report, "%s\n", std::string(80, '-').c_str());

    // -------------------------------------------------------------------------
    // Main generation loop — round-robin across symbols.
    // One packet per symbol per round = realistic interleaved feed.
    // -------------------------------------------------------------------------
    for (uint64_t tick = 0; tick < TICKS_PER_SYM; ++tick)
    {
        for (int si = 0; si < N_SYMS; ++si)
        {
            const SymbolDef& sym = SYMS[si];
            double& S = prices[si];
            double  mu  = sym.mu_normal;
            double  sig = sym.sig_normal;
            uint32_t vol = logNormalVolume(5.7, 0.3, rng); // mean ~300 shares

            // -----------------------------------------------------------------
            // SCENARIO 2 — Flash Crash: MSFT, ticks 2000-2079
            // -----------------------------------------------------------------
            if (si == 1 && tick >= 2000 && tick < 2080)
            {
                mu  = -0.0012;   // -0.12% per tick → -7% over 80 ticks
                sig = 0.002;     // higher vol during crash
                vol = logNormalVolume(7.1, 0.4, rng);  // 8× normal volume

                if (tick == 2000)
                {
                    std::fprintf(report, "%-10s %-8lu %-10.2f %-10u %-40s\n",
                        sym.name, tick, S, vol,
                        "FLASH CRASH BEGINS → expect VELOCITY, VOL_SPIKE, SELL");
                }
                if (tick == 2079)
                {
                    std::fprintf(report, "%-10s %-8lu %-10.2f %-10u %-40s\n",
                        sym.name, tick, S, vol,
                        "Flash crash ends. Post-crash: BUY expected on recovery.");
                }
            }
            // Recovery: 200 ticks of slow mean reversion
            else if (si == 1 && tick >= 2080 && tick < 2280)
            {
                mu  = +0.0004;   // gentle upward drift back toward initial
                sig = 0.0015;
            }

            // -----------------------------------------------------------------
            // SCENARIO 6 — Block Trade: JPM at tick 4000
            // -----------------------------------------------------------------
            if (si == 8 && tick == 4000)
            {
                vol = 15000;  // 50× normal volume
                std::fprintf(report, "%-10s %-8lu %-10.2f %-10u %-40s\n",
                    sym.name, tick, S, vol,
                    "BLOCK TRADE (50x vol) → expect VOL_SPIKE");
            }

            // -----------------------------------------------------------------
            // SCENARIO 7 — Mean Reversion: XOM, ticks 1500-1549
            // Artificially push price 3 std dev above EWMA, then revert.
            // -----------------------------------------------------------------
            if (si == 12 && tick >= 1500 && tick < 1550)
            {
                S *= 1.0003;  // force price above upper Bollinger band
                if (tick == 1500)
                {
                    std::fprintf(report, "%-10s %-8lu %-10.2f %-10u %-40s\n",
                        sym.name, tick, S, vol,
                        "OVERBOUGHT ZONE → expect SELL (Bollinger upper breach)");
                }
            }
            else if (si == 12 && tick >= 1550 && tick < 1600)
            {
                S *= 0.9997;  // price reversion
                if (tick == 1580)
                {
                    std::fprintf(report, "%-10s %-8lu %-10.2f %-10u %-40s\n",
                        sym.name, tick, S, vol,
                        "MEAN REVERSION → expect BUY (Bollinger lower breach)");
                }
            }

            // -----------------------------------------------------------------
            // SCENARIO 8 — Liquidity Stress: V, ticks 3000-3099
            // Very low volume + inject spread-widening by making the price
            // very stable (near-zero moves → SPREAD_WIDE on next real tick).
            // Actually: SPREAD_WIDE fires when OrderBook's spread widens due
            // to high volatility period.  So we do the opposite — a sudden
            // burst of high volatility to widen the spread.
            // -----------------------------------------------------------------
            if (si == 9 && tick >= 3000 && tick < 3100)
            {
                mu  = 0.0;
                sig = 0.008;  // very high volatility → spread widens in OrderBook
                vol = 50;     // thin volume (market maker pulled)
                if (tick == 3000)
                {
                    std::fprintf(report, "%-10s %-8lu %-10.2f %-10u %-40s\n",
                        sym.name, tick, S, vol,
                        "LIQUIDITY STRESS (high vol, thin book) → expect SPREAD_WIDE, VELOCITY");
                }
            }

            // -----------------------------------------------------------------
            // Normal GBM step for all other ticks.
            // -----------------------------------------------------------------
            S = gbm_step(S, mu, sig, rng);

            // Clip price to reasonable range (avoid blow-up / negative prices).
            S = std::max(S, 1.0);
            S = std::min(S, 10000.0);

            // Build the Packet.
            // timestamp in the Packet: pcap timestamp in nanoseconds.
            // (The PcapReplayer will overwrite this with the pcap record timestamp.)
            Packet pkt = Packet::make(
                sym.name,
                S,
                vol,
                pcap_ts_us * 1000ULL  // convert µs → ns for the Packet timestamp
            );

            // Build and write the full Ethernet/IP/UDP/Payload frame.
            Frame frame = build_frame(pkt);
            write_packet(pcap_out, frame, pcap_ts_us);

            pcap_ts_us += TICK_INTERVAL_US;
            ++total_packets;
        }
    }

    std::fflush(pcap_out);
    std::fclose(pcap_out);

    std::fprintf(report, "\n--- Generation Summary ---\n");
    std::fprintf(report, "Total packets: %lu\n", total_packets);
    std::fprintf(report, "Time span: %.3f seconds of market data\n",
        static_cast<double>(pcap_ts_us - BASE_TS_US) / 1e6);
    std::fprintf(report, "Pcap file size: ~%lu KB\n",
        (total_packets * sizeof(Frame)) / 1024);
    std::fclose(report);

    std::fprintf(stdout, "\nGeneration complete!\n");
    std::fprintf(stdout, "  Output file    : %s\n", out_path);
    std::fprintf(stdout, "  Total packets  : %lu\n", total_packets);
    std::fprintf(stdout, "  Pcap data size : ~%lu KB\n",
        (total_packets * sizeof(Frame)) / 1024);
    std::fprintf(stdout, "  Scenario log   : scenario_report.txt\n");
    std::fprintf(stdout, "\nTo replay:\n");
    std::fprintf(stdout, "  sudo ./chronos_engine --pcap %s\n", out_path);
    std::fprintf(stdout, "  sudo ./chronos_engine --pcap %s --realtime\n", out_path);

    return EXIT_SUCCESS;
}
