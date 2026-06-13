// =============================================================================
// MockSender.hpp — High-Throughput UDP Packet Blaster (Test / Benchmark)
// =============================================================================
//
// PURPOSE
//   The MockSender simulates a remote exchange feed by blasting pre-built
//   Packet structs over UDP to localhost.  It is purely a test harness and
//   is never compiled into a production binary.
//
// DESIGN CHOICES
//   • Packets are constructed ONCE at startup into a pre-allocated array.
//     During the blast loop, we only call sendto() — zero allocation.
//
//   • We use a BLOCKING socket for the sender (default).  The sender does not
//     need to be non-blocking because sendto() on a UDP socket to localhost
//     returns almost immediately (the kernel just copies to the socket buffer).
//
//   • The sender runs on a dedicated thread pinned to core 0, separate from
//     the Producer (core 1) and Consumer (core 2).
//
//   • We record the send timestamp in Packet.timestamp using
//     CLOCK_MONOTONIC_RAW immediately before sendto() so that the Consumer can
//     compute the exact end-to-end latency for each packet.
//
//   • After sending all packets, the sender sends N_SYMBOLS sentinel packets
//     with price=0 / volume=0 to flush the pipeline and signal completion.
//     The main thread polls packetsProcessed() rather than relying on sentinels.
// =============================================================================

#pragma once

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <cstdio>
#include <cstdint>
#include <array>
#include <atomic>
#include <cstdlib>

#include "types.hpp"
#include "os_utils.hpp"

// Number of distinct symbols we rotate through.
// Keeping this small ensures the Consumer's SymbolTable stays hot in L1.
static constexpr std::size_t N_SYMBOLS = 16;

// The 16 ticker symbols used in the benchmark.
static constexpr const char* SYMBOLS[N_SYMBOLS] = {
    "AAPL", "MSFT", "GOOGL", "AMZN",
    "TSLA", "NVDA", "META", "BRK",
    "JPM", "V", "UNH", "JNJ",
    "XOM", "WMT", "PG", "HD"
};

class MockSender
{
public:
    // -----------------------------------------------------------------------
    // Constructor — creates the UDP socket and pre-builds the packet array.
    //
    // Parameters:
    //   host          — destination IP (typically "127.0.0.1")
    //   port          — must match the UDPReceiver's port
    //   total_packets — number of packets to send in the blast
    // -----------------------------------------------------------------------
    MockSender(const char* host, uint16_t port, uint64_t total_packets)
        : port_(port)
        , total_packets_(total_packets)
        , fd_(-1)
        , packets_sent_(0)
    {
        openSocket(host);
        prebulidPackets();
    }

    ~MockSender()
    {
        if (fd_ >= 0)
            ::close(fd_);
    }

    MockSender(const MockSender&)            = delete;
    MockSender& operator=(const MockSender&) = delete;

    // -----------------------------------------------------------------------
    // run() — the blast loop.
    //
    // sendto() is called in a tight loop.  We refresh the timestamp field
    // immediately before each send so the Consumer can compute accurate latency.
    //
    // On a loopback interface, sendto() to localhost has ~1-3 µs latency.
    // With a real NIC and OS bypass (DPDK/Solarflare) this drops to ~200 ns.
    // -----------------------------------------------------------------------
    void run() noexcept
    {
        std::fprintf(stdout,
            "[MockSender] Starting blast: %lu packets to port %u.\n",
            total_packets_, port_);

        for (uint64_t i = 0; i < total_packets_; ++i)
        {
            // Rotate through the pre-built packet templates.
            Packet& pkt = packet_pool_[i % N_SYMBOLS];

            // Stamp send time immediately before syscall to minimise measurement error.
            pkt.timestamp = os_utils::nanosecondNow();

            ssize_t sent = ::sendto(
                fd_,
                &pkt,
                sizeof(Packet),
                0,   // no flags
                reinterpret_cast<struct sockaddr*>(&dest_addr_),
                sizeof(dest_addr_)
            );

            if (sent < 0) [[unlikely]]
            {
                if (errno == ENOBUFS || errno == EAGAIN)
                {
                    // Kernel send buffer full — back off briefly and retry.
                    --i;    // retry this packet
                    __builtin_ia32_pause();
                    continue;
                }
                std::fprintf(stderr,
                    "[MockSender] sendto error: %s\n", std::strerror(errno));
                break;
            }

            ++packets_sent_;
        }

        std::fprintf(stdout,
            "[MockSender] Done. Sent %lu packets.\n", packets_sent_.load());
    }

    uint64_t packetsSent() const noexcept
    {
        return packets_sent_.load(std::memory_order_relaxed);
    }

private:
    void openSocket(const char* host)
    {
        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (fd_ < 0)
        {
            std::fprintf(stderr, "[MockSender] FATAL: socket() failed: %s\n", std::strerror(errno));
            std::abort();
        }

        // Maximise kernel send buffer — mirrors the receiver's rmem setting.
        int sndbuf = 32 * 1024 * 1024;
        ::setsockopt(fd_, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));

        std::memset(&dest_addr_, 0, sizeof(dest_addr_));
        dest_addr_.sin_family = AF_INET;
        dest_addr_.sin_port   = htons(port_);
        if (::inet_pton(AF_INET, host, &dest_addr_.sin_addr) != 1)
        {
            std::fprintf(stderr, "[MockSender] FATAL: inet_pton failed for host: %s\n", host);
            std::abort();
        }
    }

    // Build N_SYMBOLS distinct packet templates once at startup.
    // Hot loop only updates the timestamp field — everything else is static.
    void prebulidPackets()
    {
        for (std::size_t i = 0; i < N_SYMBOLS; ++i)
        {
            // Synthetic price: 100 + symbol_index * 17.3 (arbitrary spread)
            double price  = 100.0 + static_cast<double>(i) * 17.3;
            // Synthetic volume: 100 to 1600 shares
            uint32_t vol  = static_cast<uint32_t>((i + 1) * 100);
            packet_pool_[i] = Packet::make(SYMBOLS[i], price, vol, 0 /*ts set at send*/);
        }
    }

    uint16_t              port_;
    uint64_t              total_packets_;
    int                   fd_;
    struct sockaddr_in    dest_addr_{};
    std::atomic<uint64_t> packets_sent_;

    // Pre-built packet templates — only the timestamp field is mutated per send.
    // Aligned to cache line to avoid split-line reads in the hot loop.
    alignas(64) std::array<Packet, N_SYMBOLS> packet_pool_{};
};
