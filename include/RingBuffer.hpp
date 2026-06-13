// =============================================================================
// RingBuffer.hpp — Lock-Free SPSC (Single-Producer Single-Consumer) Ring Buffer
// =============================================================================
//
// WHY A RING BUFFER?
//   A bounded ring buffer is the canonical data structure for inter-thread
//   communication in HFT systems because:
//     • O(1) push/pop — no traversal, no tree rebalancing.
//     • Fully pre-allocated — zero heap activity on the hot path.
//     • Wait-free for SPSC — exactly ONE atomic load and ONE atomic store per
//       operation (in the common non-contended case).
//
// MEMORY ORDERING RATIONALE
//   std::memory_order_relaxed is used for the head/tail loads made by the
//   *same* thread that owns them (local reads of a thread-private cached copy).
//
//   std::memory_order_acquire is used when a thread reads the *other* thread's
//   index to check whether space/data is available.  The acquire fence ensures
//   that all memory writes the producer performed *before* publishing the new
//   tail are visible to the consumer.
//
//   std::memory_order_release is used when a thread *publishes* an updated
//   index.  The release fence ensures all prior writes to the slot's data are
//   visible to the reader before the index update is observed.
//
//   This pair of acquire/release is the minimum synchronisation needed to make
//   the ring buffer correct with zero lock overhead on modern x86 and ARM CPUs.
//
// FALSE SHARING PREVENTION
//   head_ and tail_ live in different cache-line-sized pods (CachePadded).
//   Without padding, both indices would share a cache line.  When the consumer
//   updates head_ and the producer reads tail_, the CPU's cache coherency
//   protocol would force the cache line to bounce between cores, adding ~100 ns
//   of inter-core latency per operation on a modern server.  The padding
//   eliminates this completely.
//
// TEMPLATE PARAMETER
//   T    — element type (must be trivially copyable for the memcpy fast path)
//   SIZE — must be a power of two so that (index & MASK) replaces (index % SIZE)
//          The modulo operation requires a division; the bitwise AND is ~1 cycle.
// =============================================================================

#pragma once

#include <atomic>
#include <cstddef>
#include <cstring>
#include <type_traits>
#include <optional>
#include <concepts>

// Concept: enforce that only trivially-copyable types are stored.
// This allows us to use raw memcpy rather than calling copy constructors on
// the hot path, which avoids any hidden function-call overhead.
template<typename T>
concept TriviallyCopiable = std::is_trivially_copyable_v<T>;

// ---------------------------------------------------------------------------
// Helper: CachePadded<T>
// Wraps any type in a struct that is padded to exactly one 64-byte cache line.
// Prevents false sharing between independent atomic variables.
// ---------------------------------------------------------------------------
template<typename T>
struct alignas(64) CachePadded
{
    T value{};
    // Padding to fill remainder of 64-byte cache line.
    // sizeof(T) is subtracted; modulo 64 handles the case where T already fills
    // a whole cache line.  The + 64 % 64 avoids a zero-length array.
    char _pad[64 - (sizeof(T) % 64) == 64 ? 0 : 64 - (sizeof(T) % 64)];
};

// Simpler approach that the compiler always accepts:
// Just use a fixed 64-byte structure with the atomic embedded.
struct alignas(64) AtomicIndex
{
    std::atomic<std::size_t> idx{0};
    // Explicit padding to fill the rest of the cache line.
    // atomic<size_t> is 8 bytes on 64-bit systems → 56 bytes of padding.
    char _pad[56];
};

static_assert(sizeof(AtomicIndex) == 64, "AtomicIndex must occupy exactly one cache line");

// ---------------------------------------------------------------------------
// RingBuffer<T, SIZE>
// ---------------------------------------------------------------------------
template<TriviallyCopiable T, std::size_t SIZE>
class RingBuffer
{
    static_assert((SIZE & (SIZE - 1)) == 0,
        "RingBuffer SIZE must be a power of two for efficient index masking.");

public:
    // Capacity is fixed at compile time.
    static constexpr std::size_t CAPACITY = SIZE;
    static constexpr std::size_t MASK     = SIZE - 1;

    // -----------------------------------------------------------------------
    // push() — called ONLY by the Producer thread.
    //
    // Algorithm:
    //   1. Load current tail (our own index) with relaxed ordering — we own it.
    //   2. Load head with acquire ordering — need to see Consumer's committed
    //      state to determine whether the buffer is full.
    //   3. If full, return false immediately (non-blocking — caller can spin or
    //      yield).
    //   4. Copy item into slot[tail & MASK].
    //   5. Publish new tail with release ordering so the Consumer sees the data.
    //
    // Returns true on success, false if the buffer is full.
    // -----------------------------------------------------------------------
    [[nodiscard]] bool push(const T& item) noexcept
    {
        const std::size_t tail = tail_.idx.load(std::memory_order_relaxed);
        // Acquire: see all writes the Consumer committed before updating head_.
        const std::size_t head = head_.idx.load(std::memory_order_acquire);

        // Buffer is full when tail would wrap around and catch head.
        if ((tail - head) >= CAPACITY) [[unlikely]]
            return false;

        // Write data BEFORE publishing the new tail index.
        // Using memcpy here because T is guaranteed trivially copyable (concept).
        // This avoids invoking any user-defined copy constructor / assignment
        // which could introduce unpredictable latency spikes.
        std::memcpy(&buffer_[tail & MASK], &item, sizeof(T));

        // Release: makes the data write above visible to the Consumer.
        tail_.idx.store(tail + 1, std::memory_order_release);
        return true;
    }

    // -----------------------------------------------------------------------
    // pop() — called ONLY by the Consumer thread.
    //
    // Algorithm:
    //   1. Load head (our own index) with relaxed ordering.
    //   2. Load tail with acquire ordering — need the Producer's committed state.
    //   3. If empty, return std::nullopt (non-blocking).
    //   4. Copy data out of slot[head & MASK] into `item`.
    //   5. Publish new head with release ordering.
    //
    // Returns std::optional<T> — empty if the buffer is empty.
    // -----------------------------------------------------------------------
    [[nodiscard]] std::optional<T> pop() noexcept
    {
        const std::size_t head = head_.idx.load(std::memory_order_relaxed);
        // Acquire: see all writes the Producer committed before updating tail_.
        const std::size_t tail = tail_.idx.load(std::memory_order_acquire);

        if (head == tail) [[unlikely]]
            return std::nullopt;  // Buffer empty.

        T item;
        std::memcpy(&item, &buffer_[head & MASK], sizeof(T));

        // Release: makes our consumption of this slot visible to the Producer.
        head_.idx.store(head + 1, std::memory_order_release);
        return item;
    }

    // -----------------------------------------------------------------------
    // Diagnostic helpers (called only from reporting threads, not hot path).
    // -----------------------------------------------------------------------
    [[nodiscard]] std::size_t size() const noexcept
    {
        const std::size_t tail = tail_.idx.load(std::memory_order_acquire);
        const std::size_t head = head_.idx.load(std::memory_order_acquire);
        return tail - head;
    }

    [[nodiscard]] bool empty() const noexcept { return size() == 0; }
    [[nodiscard]] bool full()  const noexcept { return size() >= CAPACITY; }

private:
    // -----------------------------------------------------------------------
    // Data storage — a plain array of T objects.
    // alignas(64) ensures the first element is cache-line aligned.
    // The elements themselves should also be cache-aligned (see types.hpp).
    // -----------------------------------------------------------------------
    alignas(64) T buffer_[SIZE]{};

    // Producer writes tail_; Consumer only reads it.
    // Consumer writes head_; Producer only reads it.
    // Each lives on its own cache line (AtomicIndex is exactly 64 bytes).
    AtomicIndex head_{};  // Consumer's index — "next slot to read from"
    AtomicIndex tail_{};  // Producer's index — "next slot to write into"
};
