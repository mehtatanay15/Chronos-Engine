// =============================================================================
// os_utils.hpp — Thread Affinity & OS-Level Latency Utilities
// =============================================================================
//
// WHY PIN THREADS TO CORES?
//   The OS scheduler can migrate a thread to a different CPU core at any time.
//   When a thread migrates, all its L1/L2 cache data must be refetched on the
//   new core.  For a cache-sensitive structure like a ring buffer, this can add
//   hundreds of microseconds of cold-cache latency — catastrophic for HFT.
//
//   Pinning (affinity) tells the kernel: "this thread runs on core N only."
//   Benefits:
//     1. Warm L1/L2 cache throughout the thread's lifetime.
//     2. Deterministic scheduling — the kernel won't preempt the thread to run
//        it elsewhere.
//     3. NUMA locality — on multi-socket servers the thread stays on the NUMA
//        node whose memory controller is physically closest.
//
// SCHEDULER POLICY — SCHED_FIFO
//   We optionally set SCHED_FIFO (real-time FIFO scheduling).  Under this
//   policy the thread runs until it voluntarily blocks or a higher-priority
//   RT thread preempts it.  There is no time-slice preemption, which eliminates
//   scheduler jitter on the hot path.
//
//   NOTE: SCHED_FIFO requires CAP_SYS_NICE (usually root / sudo).  The helper
//   falls back gracefully if the privilege is not available.
//
// HUGE PAGES (transparent hint)
//   madvise(MADV_HUGEPAGE) is called on the ring buffer region to hint the
//   kernel to use 2 MB huge pages instead of 4 KB pages.  With huge pages, a
//   64 MB ring buffer needs only 32 TLB entries instead of 16 384, making
//   every pointer chase cheaper.
// =============================================================================

#pragma once

#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <unistd.h>

#include <thread>
#include <string>
#include <cstring>
#include <cerrno>
#include <cstdio>
#include <cstdlib>

namespace os_utils
{
    // -----------------------------------------------------------------------
    // pinThreadToCore — binds a std::thread to a specific logical CPU core.
    //
    // Parameters:
    //   t       — the thread to pin (must be joinable)
    //   core_id — zero-indexed logical core (0 = first hyperthread of socket 0)
    //
    // Throws std::runtime_error if the core_id is invalid or the system call
    // fails for any reason other than EPERM (permission denied), which is
    // logged as a warning because the thread still functions correctly;
    // it simply won't be pinned.
    // -----------------------------------------------------------------------
    inline void pinThreadToCore(std::thread& t, int core_id)
    {
        // cpu_set_t is the kernel's bitmask type for CPU affinity.
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);           // clear all bits
        CPU_SET(core_id, &cpuset);   // set the bit for the desired core

        // pthread_setaffinity_np is a Linux extension (not POSIX-standard).
        // It takes the native thread handle from std::thread.
        int ret = pthread_setaffinity_np(
            t.native_handle(),
            sizeof(cpu_set_t),
            &cpuset
        );

        if (ret != 0)
        {
            if (ret == EPERM)
            {
                // Permission denied — common when not running as root.
                // Log and continue; the thread still works, just not pinned.
                std::fprintf(stderr,
                    "[os_utils] WARNING: Cannot pin thread to core %d "
                    "(EPERM — try running as root for full RT performance).\n",
                    core_id);
            }
            else
            {
                // -fno-exceptions: fatal error, abort immediately.
                std::fprintf(stderr,
                    "[os_utils] FATAL: pthread_setaffinity_np failed: %s\n",
                    std::strerror(ret));
                std::abort();
            }
        }
        else
        {
            std::fprintf(stdout,
                "[os_utils] Thread pinned to core %d.\n", core_id);
        }
    }

    // -----------------------------------------------------------------------
    // setRealtimeScheduler — elevate a thread to SCHED_FIFO priority.
    //
    // SCHED_FIFO is a real-time scheduling class: the thread runs without
    // time-slice preemption until it blocks or is preempted by an even higher
    // priority RT thread.  This eliminates scheduler-induced jitter on the
    // hot path.
    //
    // priority — 1..99; higher = more urgent. 99 is reserved for kernel IRQ
    //            handlers on hardened RT kernels. 80 is a safe HFT default.
    //
    // Requires CAP_SYS_NICE or root.  Silently degrades on permission error.
    // -----------------------------------------------------------------------
    inline void setRealtimeScheduler(std::thread& t, int priority = 80)
    {
        struct sched_param param{};
        param.sched_priority = priority;

        int ret = pthread_setschedparam(
            t.native_handle(),
            SCHED_FIFO,
            &param
        );

        if (ret != 0)
        {
            std::fprintf(stderr,
                "[os_utils] WARNING: Cannot set SCHED_FIFO priority %d "
                "(ret=%d, %s). Running with default scheduler.\n",
                priority, ret, std::strerror(ret));
        }
        else
        {
            std::fprintf(stdout,
                "[os_utils] Thread set to SCHED_FIFO priority %d.\n", priority);
        }
    }

    // -----------------------------------------------------------------------
    // hintHugePages — advise the kernel to back a memory region with 2 MB
    // huge pages instead of 4 KB normal pages.
    //
    // With a 64-byte Packet and a 65 536-element ring buffer the buffer
    // occupies 4 MB.  Without huge pages, traversing it requires ~1 024 TLB
    // entries; with huge pages only 2.  TLB misses cost ~10-30 ns each on
    // modern CPUs — an easy win.
    //
    // Requires the kernel to have CONFIG_TRANSPARENT_HUGEPAGE=y (default on
    // most distros).  This is a hint — the kernel may ignore it.
    // -----------------------------------------------------------------------
    inline void hintHugePages(void* addr, std::size_t len)
    {
        // MADV_HUGEPAGE asks the kernel to consolidate pages into huge pages
        // at the next page-fault or THP scan cycle.
        if (madvise(addr, len, MADV_HUGEPAGE) != 0)
        {
            std::fprintf(stderr,
                "[os_utils] WARNING: madvise(MADV_HUGEPAGE) failed: %s. "
                "Performance may be slightly degraded.\n",
                std::strerror(errno));
        }
    }

    // -----------------------------------------------------------------------
    // nanosecondNow — fast monotonic timestamp using CLOCK_MONOTONIC_RAW.
    //
    // CLOCK_MONOTONIC_RAW is not subject to NTP adjustments and reads the
    // hardware TSC (Time Stamp Counter) directly on modern kernels.
    // This is the lowest-latency clock available on Linux (~20 ns call overhead
    // vs ~100 ns for gettimeofday).
    // -----------------------------------------------------------------------
    [[nodiscard]] inline uint64_t nanosecondNow() noexcept
    {
        struct timespec ts{};
        clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
        return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
               static_cast<uint64_t>(ts.tv_nsec);
    }

    // -----------------------------------------------------------------------
    // microsecondNow — convenience wrapper returning microseconds.
    // -----------------------------------------------------------------------
    [[nodiscard]] inline uint64_t microsecondNow() noexcept
    {
        return nanosecondNow() / 1'000ULL;
    }

} // namespace os_utils
