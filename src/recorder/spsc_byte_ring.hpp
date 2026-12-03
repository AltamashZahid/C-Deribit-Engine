#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <stdexcept>

namespace de::rec {

// Single-producer / single-consumer ring of variable-length byte records in one
// preallocated buffer. Built for handing raw market-data frames from the Deribit I/O
// thread to the recorder thread without allocating, locking or making a system call.
//
// Layout: each record is a 4-byte length followed by the payload, padded to 8 bytes. A
// record never wraps around the end of the buffer: when it doesn't fit in the space left,
// the producer writes a wrap marker there and starts the record at offset 0.
//
// Synchronisation: `head_` (written only by the producer) and `tail_` (written only by
// the consumer) are monotonically increasing byte positions on separate cache lines. The
// producer publishes a record with a release store of head_; the consumer's acquire load
// of head_ makes the bytes visible. Symmetrically for freeing space through tail_. Each
// side keeps a cached copy of the other's position and only reloads it when the cached
// value says the ring is full (producer) or empty (consumer), so the shared cache lines
// are touched rarely.
//
// Usage:
//   producer:  if (auto* p = ring.begin_write(n)) { fill p[0..n); ring.commit_write(); } else { dropped }
//   consumer:  auto r = ring.begin_read(); if (!r.empty()) { use r; ring.commit_read(); }
class SpscByteRing {
public:
    // `capacity` must be a power of two, at least 64.
    explicit SpscByteRing(std::size_t capacity) : cap_(capacity), mask_(capacity - 1), buf_(new std::byte[capacity]) {
        if (capacity < 64 || (capacity & (capacity - 1)) != 0)
            throw std::invalid_argument("SpscByteRing capacity must be a power of two >= 64");
        // Touch every page now, so the producer never takes a first-touch page fault on
        // the hot path (the OS maps fresh allocations lazily).
        std::memset(buf_.get(), 0, capacity);
    }
    SpscByteRing(const SpscByteRing&) = delete;
    SpscByteRing& operator=(const SpscByteRing&) = delete;

    std::size_t capacity() const noexcept { return cap_; }
    // Largest payload begin_write can ever accept.
    std::size_t max_record() const noexcept { return cap_ / 2 - kLenBytes; }

    // ---- producer ------------------------------------------------------------------------
    // Reserves room for an n-byte record and returns where to write it, or nullptr if the
    // ring doesn't have the space right now (the caller drops the record). Nothing is
    // visible to the consumer until commit_write().
    std::byte* begin_write(std::size_t n) noexcept {
        if (n > max_record()) return nullptr;
        const std::size_t total = padded(n);
        std::uint64_t pos = head_.load(std::memory_order_relaxed);
        std::size_t offset = static_cast<std::size_t>(pos & mask_);
        const std::size_t waste = offset + total > cap_ ? cap_ - offset : 0;
        const std::uint64_t need = waste + total;
        if (cap_ - (pos - cached_tail_) < need) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (cap_ - (pos - cached_tail_) < need) return nullptr;
        }
        if (waste) {
            store_len(offset, kWrap);  // offsets are 8-aligned, so at least 8 bytes remain here
            pos += waste;
            offset = 0;
        }
        store_len(offset, static_cast<std::uint32_t>(n));
        pending_head_ = pos + total;
        return buf_.get() + offset + kLenBytes;
    }
    void commit_write() noexcept { head_.store(pending_head_, std::memory_order_release); }

    // ---- consumer ------------------------------------------------------------------------
    // The oldest committed record, or an empty span if there is none. Stays valid until
    // commit_read().
    std::span<const std::byte> begin_read() noexcept {
        std::uint64_t pos = tail_.load(std::memory_order_relaxed);
        if (cached_head_ == pos) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (cached_head_ == pos) return {};
        }
        std::size_t offset = static_cast<std::size_t>(pos & mask_);
        std::uint32_t len = load_len(offset);
        if (len == kWrap) {  // the record was placed at the start of the buffer
            pos += cap_ - offset;
            offset = 0;
            len = load_len(0);
        }
        pending_tail_ = pos + padded(len);
        return {buf_.get() + offset + kLenBytes, len};
    }
    void commit_read() noexcept { tail_.store(pending_tail_, std::memory_order_release); }

    // Approximate, from any thread: bytes committed but not yet consumed.
    std::size_t used() const noexcept {
        return static_cast<std::size_t>(head_.load(std::memory_order_acquire) - tail_.load(std::memory_order_acquire));
    }

private:
    static constexpr std::size_t kLenBytes = 4;
    static constexpr std::uint32_t kWrap = 0xFFFFFFFFu;
    static constexpr std::size_t padded(std::size_t n) noexcept { return (kLenBytes + n + 7) & ~std::size_t{7}; }
    void store_len(std::size_t offset, std::uint32_t v) noexcept { std::memcpy(buf_.get() + offset, &v, sizeof v); }
    std::uint32_t load_len(std::size_t offset) const noexcept {
        std::uint32_t v;
        std::memcpy(&v, buf_.get() + offset, sizeof v);
        return v;
    }

    const std::size_t cap_;
    const std::size_t mask_;
    std::unique_ptr<std::byte[]> buf_;

    alignas(64) std::atomic<std::uint64_t> head_{0};  // producer writes
    std::uint64_t cached_tail_ = 0;                   // producer-local
    std::uint64_t pending_head_ = 0;                  // producer-local
    alignas(64) std::atomic<std::uint64_t> tail_{0};  // consumer writes
    std::uint64_t cached_head_ = 0;                   // consumer-local
    std::uint64_t pending_tail_ = 0;                  // consumer-local
};

}  // namespace de::rec
