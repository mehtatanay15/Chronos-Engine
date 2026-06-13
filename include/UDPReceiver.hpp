// =============================================================================
// UDPReceiver.hpp — Non-blocking POSIX UDP Socket Receiver (Producer Thread)
// =============================================================================
//
// ROLE IN THE PIPELINE
//   UDPReceiver owns the "Producer" side of the SPSC ring buffer.  It:
//     1. Opens a raw POSIX UDP socket (no Boost, no asio, no ZMQ).
//     2. Binds to a port and spins receiving packets from the kernel buffer.
//     3. Deserialises each datagram directly into a pre-allocated Packet from
//        the object pool and pushes it onto the ring buffer.
//
// ZERO-COPY STRATEGY
//   recvfrom() writes directly into &pool_[write_idx], avoiding a memcpy from
//   a temporary buffer.  This is "one-copy" rather than true zero-copy (the
//   kernel still copies from its socket buffer to userspace), but it eliminates
//   the *second* copy that naïve implementations incur.
//
// NON-BLOCKING SOCKET + BUSY POLL
//   The socket is set O_NONBLOCK.  recvfrom() returns immediately with EAGAIN
//   if no datagram is ready.  The receive loop spins without blocking, which
//   keeps the thread runnable on its pinned core and avoids the OS wakeup
//   latency (~10-50 µs) associated with epoll/select.
//   Trade-off: 100% CPU burn on the receiver core — acceptable in HFT where
//   that core is dedicated and its cost is budgeted.
//
// PACKET POOL (PRE-ALLOCATED)
//   pool_ is a fixed array of Packet objects allocated at construction time.
//   During the hot loop we write into the next slot of this pool and then
//   push a *copy* of the populated packet onto the ring buffer (the ring buffer
//   also holds its own pre-allocated array of Packets).  No heap allocation
//   occurs after init.
// =============================================================================

#pragma once

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <cstdio>
#include <atomic>
#include <array>
#include <cstdlib>

#include "types.hpp"
#include "RingBuffer.hpp"

// Ring buffer capacity: 2^16 = 65 536 packets.
// At 10 million packets/sec this gives ~6.5 ms of buffering before overflow.
// Must be a power of two (enforced by static_assert in RingBuffer).
static constexpr std::size_t RING_BUFFER_CAPACITY = 1 << 16;

// Alias to keep signatures readable.
using PacketRingBuffer = RingBuffer<Packet, RING_BUFFER_CAPACITY>;

class UDPReceiver
{
public:
    // -----------------------------------------------------------------------
    // Constructor — opens and configures the UDP socket.
    // Does NOT start receiving; call run() from the Producer thread.
    //
    // Parameters:
    //   ring    — shared ring buffer (owned externally, lifetime must exceed
    //             this object)
    //   port    — UDP port to bind on (INADDR_ANY)
    //   pool_sz — number of pre-allocated Packet slots in the local pool.
    //             Kept small since we push directly into the ring buffer.
    // -----------------------------------------------------------------------
    explicit UDPReceiver(PacketRingBuffer& ring, uint16_t port)
        : ring_(ring)
        , port_(port)
        , fd_(-1)
        , running_(false)
        , packets_received_(0)
    {
        openSocket();
    }

    ~UDPReceiver()
    {
        if (fd_ >= 0)
            ::close(fd_);
    }

    // Non-copyable — owns a file descriptor.
    UDPReceiver(const UDPReceiver&)            = delete;
    UDPReceiver& operator=(const UDPReceiver&) = delete;

    // -----------------------------------------------------------------------
    // run() — the Producer thread's main loop.
    //
    // Designed to be passed as the callable to std::thread:
    //   std::thread t([&recv]{ recv.run(); });
    //
    // Loop logic:
    //   • recvfrom() writes directly into scratch_pkt (stack-allocated, hot
    //     in L1 cache after the first iteration).
    //   • On success, push onto the ring buffer.  If the ring is full we
    //     increment a drop counter and continue — back-pressure is handled by
    //     the Consumer catching up.
    //   • On EAGAIN/EWOULDBLOCK (no data ready) we call _mm_pause() (x86
    //     PAUSE instruction) to hint the CPU this is a spin-wait and reduce
    //     power consumption / memory bus congestion without yielding the core.
    //   • Any other error is logged and the loop exits.
    //
    // The loop terminates when running_ is set to false (by stop()).
    // -----------------------------------------------------------------------
    void run() noexcept
    {
        running_.store(true, std::memory_order_relaxed);

        // scratch_pkt lives on the stack — guaranteed hot in L1.
        Packet scratch_pkt{};

        struct sockaddr_in sender_addr{};
        socklen_t addr_len = sizeof(sender_addr);

        std::fprintf(stdout, "[UDPReceiver] Producer loop started on port %u.\n", port_);

        while (running_.load(std::memory_order_relaxed))
        {
            // recvfrom: read one UDP datagram into scratch_pkt.
            // sizeof(Packet) is the maximum we'll accept — larger datagrams
            // are truncated (MSG_TRUNC would report this; we omit for speed).
            ssize_t bytes = ::recvfrom(
                fd_,
                &scratch_pkt,
                sizeof(Packet),
                0,                          // no flags — non-blocking via O_NONBLOCK
                reinterpret_cast<struct sockaddr*>(&sender_addr),
                &addr_len
            );

            if (bytes == static_cast<ssize_t>(sizeof(Packet))) [[likely]]
            {
                // Stamp the arrival time if the sender didn't (useful for
                // latency measurement; the mock sender does set it).
                if (scratch_pkt.timestamp == 0) [[unlikely]]
                    scratch_pkt.timestamp = static_cast<uint64_t>(
                        []{ struct timespec t{}; clock_gettime(CLOCK_MONOTONIC_RAW,&t);
                            return t.tv_sec * 1'000'000'000LL + t.tv_nsec; }()
                    );

                // Push onto the ring buffer.  push() is wait-free here because
                // we are the sole producer (SPSC guarantee).
                while (!ring_.push(scratch_pkt)) [[unlikely]]
                {
                    // Ring is full — spin briefly.  In production code you'd
                    // also want a drop counter and circuit-breaker here.
                    ++packets_dropped_;
                    // x86 PAUSE: prevents the CPU from speculating too far
                    // ahead in this spin loop, freeing execution units for
                    // the Consumer's hyperthread (if SMT is enabled).
                    __builtin_ia32_pause();
                }
                ++packets_received_;
            }
            else if (bytes < 0)
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                {
                    // No data yet — spin-wait with a CPU hint.
                    __builtin_ia32_pause();
                }
                else
                {
                    // Genuine error — log and exit.
                    std::fprintf(stderr,
                        "[UDPReceiver] recvfrom error: %s\n", std::strerror(errno));
                    break;
                }
            }
            // bytes > 0 but != sizeof(Packet): malformed/partial datagram — skip.
        }

        std::fprintf(stdout,
            "[UDPReceiver] Exiting. Received: %lu, Dropped: %lu\n",
            packets_received_.load(), packets_dropped_.load());
    }

    // Signal the run() loop to terminate (called from the main thread).
    void stop() noexcept
    {
        running_.store(false, std::memory_order_release);
    }

    uint64_t packetsReceived() const noexcept
    {
        return packets_received_.load(std::memory_order_relaxed);
    }

    uint64_t packetsDropped() const noexcept
    {
        return packets_dropped_.load(std::memory_order_relaxed);
    }

private:
    // -----------------------------------------------------------------------
    // openSocket — creates a non-blocking UDP socket bound to port_.
    // -----------------------------------------------------------------------
    void openSocket()
    {
        // AF_INET = IPv4, SOCK_DGRAM = UDP, 0 = default protocol.
        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (fd_ < 0)
        {
            // -fno-exceptions is active: abort on fatal init failure.
            // On the hot path exceptions are never used; init failures are
            // truly unrecoverable, so std::abort() is the correct response.
            std::fprintf(stderr, "[UDPReceiver] FATAL: socket() failed: %s\n", std::strerror(errno));
            std::abort();
        }

        // SO_REUSEADDR — allows rapid restart after crash without waiting
        // for the OS TIME_WAIT expiry on the port.
        int yes = 1;
        if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0)
        {
            std::fprintf(stderr, "[UDPReceiver] FATAL: setsockopt(SO_REUSEADDR): %s\n", std::strerror(errno));
            std::abort();
        }

        // Maximise kernel receive buffer to 32 MB.  This absorbs burst traffic
        // while userspace is busy processing.  The actual size granted by the
        // kernel may be capped by /proc/sys/net/core/rmem_max.
        int rcvbuf = 32 * 1024 * 1024;  // 32 MB
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));

        // Set socket to non-blocking mode.
        // We use the fcntl two-step (GET flags, OR in O_NONBLOCK, SET) rather
        // than SOCK_NONBLOCK at socket() creation for portability.
        int flags = ::fcntl(fd_, F_GETFL, 0);
        if (flags < 0 || ::fcntl(fd_, F_SETFL, flags | O_NONBLOCK) < 0)
        {
            std::fprintf(stderr, "[UDPReceiver] FATAL: fcntl(O_NONBLOCK): %s\n", std::strerror(errno));
            std::abort();
        }

        // Bind to INADDR_ANY so we receive on all interfaces.
        struct sockaddr_in addr{};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port        = htons(port_);

        if (::bind(fd_, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0)
        {
            std::fprintf(stderr, "[UDPReceiver] FATAL: bind() failed on port %u: %s\n",
                port_, std::strerror(errno));
            std::abort();
        }

        std::fprintf(stdout, "[UDPReceiver] Listening on UDP port %u (fd=%d).\n", port_, fd_);
    }

    PacketRingBuffer&          ring_;              // shared with Consumer
    uint16_t                   port_;
    int                        fd_;                // socket file descriptor

    std::atomic<bool>          running_;
    std::atomic<uint64_t>      packets_received_{0};
    std::atomic<uint64_t>      packets_dropped_{0};
};
