# Chronos: Low-Latency Packet Processing Engine

Chronos is a C++20 high-frequency trading (HFT) ticker plant simulation designed for low-latency packet processing. It ingests simulated UDP market data, routes packets lock-free, and calculates rolling statistics with microsecond-level latency.

## Key Features

* Bounded Single-Producer Single-Consumer (SPSC) lock-free ring buffer
* Zero dynamic memory allocation on the hot path
* Cache-line aligned structures to prevent false sharing
* CPU core pinning and real-time scheduling (SCHED_FIFO)
* Raw POSIX UDP socket implementation

## Project Structure

* include/types.hpp: Core data models for packets and statistics
* include/RingBuffer.hpp: Lock-free ring buffer implementation
* include/os_utils.hpp: Thread affinity and timing utilities
* include/UDPReceiver.hpp: Non-blocking POSIX socket receiver
* include/Processor.hpp: Statistics processor and FNV-1a symbol table
* include/MockSender.hpp: UDP packet generator for benchmarking
* src/main.cpp: Application entry point

## How to Build and Run (Linux Only)

To build the project:

```bash
mkdir -p build && cd build
cmake -DCMAKE_BUILD_TYPE=Release ..
make -j$(nproc)
```

To run the benchmark (requires root privilege for thread pinning and real-time scheduling):

```bash
sudo ./chronos_engine
```
