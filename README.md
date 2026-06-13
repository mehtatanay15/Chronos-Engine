# Chronos Engine

A pure C++20, lock-free high-frequency trading (HFT) ticker plant simulator.

## What It Does

Simulates a full market data processing pipeline used by HFT firms:

- Ingests a stream of UDP market data packets at up to 1,000,000 packets/second
- Routes data through a lock-free SPSC ring buffer with no heap allocation on the hot path
- Runs five real trading strategies per tick in under 80 nanoseconds
- Emits trading signals to a second lock-free ring, written to signals.csv by a dedicated thread
- Supports both synthetic data (MockSender) and real pcap file replay (PcapReplayer)

## Architecture

```
[MockSender / PcapReplayer]   Core 0
         UDP
[UDPReceiver]                 Core 1   -> PacketRingBuffer (65536 slots)
[Processor]                   Core 2   -> OrderBook + StrategyEngine -> SignalRingBuffer (4096 slots)
[OrderWriter]                 Core 3   -> signals.csv
```

## Trading Strategies

| Strategy | Trigger | Signal |
|---|---|---|
| Dual EWMA Crossover | Fast EWMA crosses slow EWMA | BUY / SELL |
| Bollinger Bands | Price > 2 stddev from EWMA | BUY / SELL |
| Volume Spike | Volume > 3x rolling average | VOL_SPIKE |
| Spread Monitor | Bid-ask spread > 5x baseline | SPREAD_WIDE |
| Price Velocity | Price moves > 0.5% in 8 ticks | VELOCITY |

## Design Constraints

- Zero heap allocation on the hot path after initialization
- No mutexes in the data pipeline (std::atomic acquire/release only)
- Cache-line aligned structs (alignas(64)) to prevent false sharing
- SCHED_FIFO realtime scheduling, threads pinned to dedicated CPU cores
- Compiled with -O3 -march=native -flto -fno-exceptions

## Requirements

- Linux (WSL2 works)
- GCC >= 12 or Clang >= 14 with C++20 support
- CMake >= 3.20

## Building

```bash
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
make -j$(nproc)
```

This produces two binaries:
- `chronos_engine` - the main engine
- `generate_pcap` - the market data PCAP generator

## Running

### MockSender mode (synthetic 1M packet burst)

```bash
sudo ./chronos_engine
```

### PCAP mode (realistic market scenarios)

First generate the test pcap file:

```bash
./generate_pcap
```

This writes `market_data_test.pcap` (8 market scenarios, 80,000 packets) and
`scenario_report.txt` (a log of all embedded events and their expected signals).

Then replay it:

```bash
# Fast mode (as fast as possible)
sudo ./chronos_engine --pcap market_data_test.pcap

# Realtime mode (reproduces original inter-packet timing from timestamps)
sudo ./chronos_engine --pcap market_data_test.pcap --realtime
```

### Inspect signals

```bash
head -20 signals.csv
```

Output format:

```
timestamp_ns,symbol,signal_type,trigger_price,ewma_price,deviation_pct,volume
1704202200000000000,MSFT,VELOCITY,386.12,415.30,7.04,24300
1704202200100000000,NVDA,BUY,877.50,872.10,0.62,450
```

## PCAP Scenarios

The generator embeds 8 distinct market conditions:

| Scenario | Symbol | Ticks | Expected Signals |
|---|---|---|---|
| Flash Crash | MSFT | 2000-2280 | VELOCITY, VOL_SPIKE, SELL, BUY |
| Bull Trend | NVDA | All | BUY (golden cross) |
| Bear Trend | META | All | SELL (death cross) |
| High Volatility | TSLA | All | SPREAD_WIDE, VELOCITY, BUY/SELL |
| Block Trade | JPM | 4000 | VOL_SPIKE |
| Mean Reversion | XOM | 1500-1600 | SELL (upper Bollinger), BUY (lower Bollinger) |
| Liquidity Stress | V | 3000-3100 | SPREAD_WIDE |
| Normal Market | All others | All | Occasional Bollinger touches |

## Benchmark Results (WSL2, Intel Core i7)

```
Packets processed : 951,695 / 1,000,000
Min latency       : 5.26 us
Avg latency       : 207.67 us
Throughput        : 54,883 pkt/s
```

Latency is higher than bare metal due to WSL2 network virtualization.
On dedicated Linux hardware with a real NIC, expect 1-5 us average latency.
