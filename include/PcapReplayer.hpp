// =============================================================================
// PcapReplayer.hpp — Standard PCAP File Reader and UDP Packet Replayer
// =============================================================================
//
// PCAP FORMAT REFERENCE
//   libpcap's binary format (not pcapng) is the universal standard for storing
//   captured network traffic.  It is used by Wireshark, tcpdump, and virtually
//   every network monitoring tool.
//
//   File structure:
//     [Global Header 24 bytes] [Packet Record] [Packet Record] ...
//
//   Global Header:
//     uint32_t magic_number   — 0xa1b2c3d4 (little-endian) or 0xd4c3b2a1 (big-endian)
//     uint16_t version_major  — 2
//     uint16_t version_minor  — 4
//     int32_t  thiszone       — UTC offset in seconds (0 for UTC)
//     uint32_t sigfigs        — timestamp accuracy (0)
//     uint32_t snaplen        — max bytes per captured packet (65535)
//     uint32_t network        — link layer type (1 = LINKTYPE_ETHERNET)
//
//   Per-Packet Record:
//     uint32_t ts_sec         — timestamp seconds
//     uint32_t ts_usec        — timestamp microseconds
//     uint32_t incl_len       — bytes actually captured (= orig_len for full capture)
//     uint32_t orig_len       — original wire length
//     [incl_len bytes of packet data]
//
//   For LINKTYPE_ETHERNET, the packet data begins with a 14-byte Ethernet
//   header, followed by a 20-byte IPv4 header (no options assumed), followed
//   by an 8-byte UDP header, followed by the UDP payload — our Packet struct.
//
// HOW THE REPLAYER EXTRACTS PACKETS
//   For each pcap record:
//     1. Read the 16-byte packet header to get incl_len and the timestamp.
//     2. Skip 14 (Ethernet) + 20 (IPv4) + 8 (UDP) = 42 bytes of protocol headers.
//     3. The next sizeof(Packet) bytes are our Packet struct.
//     4. Send via sendto() to localhost:9999 where UDPReceiver is listening.
//     5. Optionally sleep between packets to honour original inter-packet timing.
//
// REPLAY MODES
//   --fast (default): blast packets as fast as sendto() allows.
//   --realtime:       reproduce original inter-packet intervals from timestamps.
//                     This lets you test how the system behaves during a
//                     burst (e.g. market open) vs. quiet period.
//
// LINK TYPE HANDLING
//   The replayer supports two common link types:
//     LINKTYPE_ETHERNET (1):  14-byte Ethernet header + IPv4 + UDP
//     LINKTYPE_NULL (0) / LINKTYPE_LOOP (108):
//                             4-byte BSD loopback header + IPv4 + UDP
//   Any other link type aborts with a clear error message.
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
#include <cstdlib>
#include <atomic>
#include <time.h>

#include "types.hpp"
#include "os_utils.hpp"

// ---------------------------------------------------------------------------
// PCAP file format structures — standard binary layout, no padding.
// ---------------------------------------------------------------------------
struct PcapGlobalHeader
{
    uint32_t magic_number;
    uint16_t version_major;
    uint16_t version_minor;
    int32_t  thiszone;
    uint32_t sigfigs;
    uint32_t snaplen;
    uint32_t network;
} __attribute__((packed));

struct PcapPacketHeader
{
    uint32_t ts_sec;
    uint32_t ts_usec;
    uint32_t incl_len;
    uint32_t orig_len;
} __attribute__((packed));

// Supported link layer types.
static constexpr uint32_t LINKTYPE_NULL     = 0;    // BSD loopback
static constexpr uint32_t LINKTYPE_ETHERNET = 1;    // Standard Ethernet
static constexpr uint32_t LINKTYPE_LOOP     = 108;  // OpenBSD loopback

// Header sizes in bytes.
static constexpr uint32_t ETH_HEADER_LEN  = 14;  // dst(6) + src(6) + ethertype(2)
static constexpr uint32_t NULL_HEADER_LEN = 4;   // BSD family type (uint32)
static constexpr uint32_t IPV4_HEADER_LEN = 20;  // fixed header, no options
static constexpr uint32_t UDP_HEADER_LEN  = 8;   // src_port+dst_port+len+checksum
static constexpr uint32_t TOTAL_L2L3L4_ETH  = ETH_HEADER_LEN + IPV4_HEADER_LEN + UDP_HEADER_LEN;
static constexpr uint32_t TOTAL_L2L3L4_NULL = NULL_HEADER_LEN + IPV4_HEADER_LEN + UDP_HEADER_LEN;

// PCAP magic numbers.
static constexpr uint32_t PCAP_MAGIC_LE = 0xa1b2c3d4;  // native byte order
static constexpr uint32_t PCAP_MAGIC_BE = 0xd4c3b2a1;  // swapped — need byte swap

class PcapReplayer
{
public:
    // -----------------------------------------------------------------------
    // Constructor — opens the pcap file and UDP socket.
    //
    // pcap_path   — path to the .pcap file to replay
    // host        — destination IP (usually "127.0.0.1")
    // port        — destination port (must match UDPReceiver's port)
    // realtime    — if true, honour original inter-packet timing from file
    // -----------------------------------------------------------------------
    PcapReplayer(const char* pcap_path, const char* host, uint16_t port, bool realtime = false)
        : pcap_(nullptr)
        , fd_(-1)
        , link_type_(0)
        , byte_swap_(false)
        , realtime_(realtime)
        , running_(false)
        , packets_replayed_(0)
        , packets_skipped_(0)
    {
        openFile(pcap_path);
        openSocket(host, port);
    }

    ~PcapReplayer()
    {
        if (pcap_) std::fclose(pcap_);
        if (fd_ >= 0) ::close(fd_);
    }

    PcapReplayer(const PcapReplayer&)            = delete;
    PcapReplayer& operator=(const PcapReplayer&) = delete;

    // -----------------------------------------------------------------------
    // run() — reads all packets from the pcap file and sends them via UDP.
    //
    // For each record in the file:
    //   1. Read the 16-byte packet header.
    //   2. Skip Ethernet/IP/UDP headers (we only need the payload).
    //   3. Read sizeof(Packet) bytes into a Packet struct.
    //   4. Overwrite the packet's timestamp with the pcap record's timestamp
    //      (converted to nanoseconds) for accurate latency measurement.
    //   5. sendto() to the UDPReceiver.
    //
    // In realtime mode, sleep between packets to reproduce original timing.
    // -----------------------------------------------------------------------
    void run() noexcept
    {
        running_.store(true, std::memory_order_relaxed);
        std::fprintf(stdout, "[PcapReplayer] Starting replay%s.\n",
            realtime_ ? " (realtime mode)" : " (fast mode)");

        PcapPacketHeader pkt_hdr{};
        Packet           pkt{};

        // For realtime replay: track the time reference.
        uint64_t first_pcap_ts_us  = 0;   // first pcap packet's timestamp in µs
        uint64_t replay_start_ns   = 0;   // wall-clock time when replay started

        // Skip buffer — used to discard protocol headers before the payload.
        uint8_t skip_buf[64]{};

        while (running_.load(std::memory_order_relaxed))
        {
            // --- Read per-packet header --------------------------------------
            std::size_t n = std::fread(&pkt_hdr, sizeof(pkt_hdr), 1, pcap_);
            if (n != 1)
            {
                if (std::feof(pcap_))
                    std::fprintf(stdout, "[PcapReplayer] End of pcap file.\n");
                else
                    std::fprintf(stderr, "[PcapReplayer] fread(pkt_hdr) error.\n");
                break;
            }

            // Byte-swap if file was captured on big-endian machine.
            if (byte_swap_)
            {
                pkt_hdr.ts_sec   = __builtin_bswap32(pkt_hdr.ts_sec);
                pkt_hdr.ts_usec  = __builtin_bswap32(pkt_hdr.ts_usec);
                pkt_hdr.incl_len = __builtin_bswap32(pkt_hdr.incl_len);
                pkt_hdr.orig_len = __builtin_bswap32(pkt_hdr.orig_len);
            }

            // Convert pcap timestamp to nanoseconds for the Packet struct.
            const uint64_t pcap_ts_us = static_cast<uint64_t>(pkt_hdr.ts_sec) * 1'000'000ULL
                                      + pkt_hdr.ts_usec;
            const uint64_t pcap_ts_ns = pcap_ts_us * 1'000ULL;

            // Realtime mode: sleep to reproduce original inter-packet gap.
            if (realtime_)
            {
                if (first_pcap_ts_us == 0)
                {
                    first_pcap_ts_us = pcap_ts_us;
                    replay_start_ns  = os_utils::nanosecondNow();
                }
                else
                {
                    const uint64_t pcap_elapsed_ns = (pcap_ts_us - first_pcap_ts_us) * 1'000ULL;
                    const uint64_t wall_elapsed_ns = os_utils::nanosecondNow() - replay_start_ns;
                    if (pcap_elapsed_ns > wall_elapsed_ns)
                    {
                        const uint64_t sleep_ns = pcap_elapsed_ns - wall_elapsed_ns;
                        struct timespec ts{
                            static_cast<time_t>(sleep_ns / 1'000'000'000ULL),
                            static_cast<long>(sleep_ns % 1'000'000'000ULL)
                        };
                        nanosleep(&ts, nullptr);
                    }
                }
            }

            // --- Skip L2/L3/L4 headers to reach UDP payload -----------------
            const uint32_t header_skip = (link_type_ == LINKTYPE_ETHERNET)
                ? TOTAL_L2L3L4_ETH : TOTAL_L2L3L4_NULL;

            // --- Length check: wire payload is PKT_WIRE_SIZE (28), not sizeof(Packet) (64).
            // alignas(64) adds 36 bytes of tail padding to the in-memory struct that
            // are NOT written to the pcap file. Using sizeof(Packet) here would cause
            // every frame to fail the check and be skipped.
            if (pkt_hdr.incl_len < header_skip + PKT_WIRE_SIZE)
            {
                // Packet too short to contain a full Packet struct — skip it.
                std::fseek(pcap_, static_cast<long>(pkt_hdr.incl_len), SEEK_CUR);
                ++packets_skipped_;
                continue;
            }

            // Skip Ethernet/NULL + IPv4 + UDP headers.
            if (std::fread(skip_buf, 1, header_skip, pcap_) != header_skip) break;

            // --- Read Packet fields individually from the 28-byte wire payload ---
            // We cannot fread(&pkt, sizeof(Packet)) because sizeof(Packet) == 64
            // but only 28 bytes were written. Read each field at its wire offset.
            pkt = Packet{};
            if (std::fread(&pkt.timestamp, sizeof(pkt.timestamp), 1, pcap_) != 1) break; // 8
            if (std::fread(&pkt.price,     sizeof(pkt.price),     1, pcap_) != 1) break; // 8
            if (std::fread(&pkt.volume,    sizeof(pkt.volume),    1, pcap_) != 1) break; // 4
            if (std::fread( pkt.symbol,    sizeof(pkt.symbol),    1, pcap_) != 1) break; // 8

            // Overwrite the timestamp with the pcap record's timestamp.
            // This is critical for accurate end-to-end latency measurement:
            // the Consumer will subtract this from CLOCK_MONOTONIC_RAW to get
            // the true replay-to-processing latency.
            pkt.timestamp = pcap_ts_ns;

            // Skip any remaining bytes in the captured packet beyond PKT_WIRE_SIZE.
            if (pkt_hdr.incl_len > header_skip + PKT_WIRE_SIZE)
            {
                const uint32_t leftover = pkt_hdr.incl_len - header_skip - PKT_WIRE_SIZE;
                std::fseek(pcap_, static_cast<long>(leftover), SEEK_CUR);
            }

            // --- Send the packet via UDP to the UDPReceiver -----------------
            ssize_t sent = ::sendto(
                fd_,
                &pkt,
                sizeof(Packet),
                0,
                reinterpret_cast<struct sockaddr*>(&dest_addr_),
                sizeof(dest_addr_)
            );

            if (sent < 0) [[unlikely]]
            {
                if (errno == ENOBUFS || errno == EAGAIN)
                {
                    // Send buffer full — seek back by PKT_WIRE_SIZE + header to retry.
                    std::fseek(pcap_,
                        -static_cast<long>(PKT_WIRE_SIZE + header_skip),
                        SEEK_CUR);
                    __builtin_ia32_pause();
                    continue;
                }
                std::fprintf(stderr,
                    "[PcapReplayer] sendto error: %s\n", std::strerror(errno));
                break;
            }

            ++packets_replayed_;
        }

        std::fprintf(stdout,
            "[PcapReplayer] Done. Replayed: %lu, Skipped: %lu\n",
            packets_replayed_.load(), packets_skipped_.load());
    }

    void stop() noexcept { running_.store(false, std::memory_order_release); }

    uint64_t packetsReplayed() const noexcept { return packets_replayed_.load(std::memory_order_relaxed); }
    uint64_t packetsSkipped()  const noexcept { return packets_skipped_.load(std::memory_order_relaxed); }

private:
    // -----------------------------------------------------------------------
    // openFile — opens the pcap file and validates the global header.
    // -----------------------------------------------------------------------
    void openFile(const char* path)
    {
        pcap_ = std::fopen(path, "rb");
        if (!pcap_)
        {
            std::fprintf(stderr,
                "[PcapReplayer] FATAL: cannot open pcap file '%s': %s\n",
                path, std::strerror(errno));
            std::abort();
        }

        PcapGlobalHeader hdr{};
        if (std::fread(&hdr, sizeof(hdr), 1, pcap_) != 1)
        {
            std::fprintf(stderr, "[PcapReplayer] FATAL: cannot read pcap global header.\n");
            std::abort();
        }

        // Detect endianness and validate magic number.
        if (hdr.magic_number == PCAP_MAGIC_LE)
        {
            byte_swap_ = false;
        }
        else if (hdr.magic_number == PCAP_MAGIC_BE)
        {
            byte_swap_ = true;
            hdr.network = __builtin_bswap32(hdr.network);
        }
        else
        {
            std::fprintf(stderr,
                "[PcapReplayer] FATAL: invalid pcap magic 0x%08x. "
                "Is this a pcapng file? Only pcap is supported.\n",
                hdr.magic_number);
            std::abort();
        }

        link_type_ = hdr.network;
        if (link_type_ != LINKTYPE_ETHERNET &&
            link_type_ != LINKTYPE_NULL &&
            link_type_ != LINKTYPE_LOOP)
        {
            std::fprintf(stderr,
                "[PcapReplayer] FATAL: unsupported link type %u. "
                "Only Ethernet (1) and Null/Loopback (0/108) are supported.\n",
                link_type_);
            std::abort();
        }

        std::fprintf(stdout,
            "[PcapReplayer] Opened '%s': link_type=%u, byte_swap=%s\n",
            path, link_type_, byte_swap_ ? "yes" : "no");
    }

    // -----------------------------------------------------------------------
    // openSocket — creates a UDP send socket to the receiver.
    // -----------------------------------------------------------------------
    void openSocket(const char* host, uint16_t port)
    {
        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (fd_ < 0)
        {
            std::fprintf(stderr,
                "[PcapReplayer] FATAL: socket(): %s\n", std::strerror(errno));
            std::abort();
        }

        // Maximise send buffer to absorb bursts during fast-mode replay.
        int sndbuf = 32 * 1024 * 1024;
        ::setsockopt(fd_, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));

        std::memset(&dest_addr_, 0, sizeof(dest_addr_));
        dest_addr_.sin_family = AF_INET;
        dest_addr_.sin_port   = htons(port);
        if (::inet_pton(AF_INET, host, &dest_addr_.sin_addr) != 1)
        {
            std::fprintf(stderr,
                "[PcapReplayer] FATAL: inet_pton('%s'): %s\n",
                host, std::strerror(errno));
            std::abort();
        }
    }

    FILE*              pcap_;
    int                fd_;
    struct sockaddr_in dest_addr_{};

    uint32_t link_type_;
    bool     byte_swap_;
    bool     realtime_;

    std::atomic<bool>     running_;
    std::atomic<uint64_t> packets_replayed_;
    std::atomic<uint64_t> packets_skipped_;
};
