#pragma once

#include <cstdint>
#include <limits>
#include <optional>

#include "order_book/queues/priority_key.hpp"

namespace lob::matching_engine::price_time_priority {

/// Checked monotonic priority sequence allocator with epoch and checkpoint restore support.
class PrioritySequenceAllocator {
public:
    explicit PrioritySequenceAllocator(
        std::uint64_t epoch = 1,
        std::uint64_t next_sequence = 1) noexcept
        : epoch_(epoch), next_sequence_(next_sequence) {}

    std::optional<order_book::queues::PriorityKey> allocate() noexcept {
        if (exhausted_) {
            return std::nullopt;
        }
        const std::uint64_t assigned = next_sequence_;
        if (next_sequence_ == std::numeric_limits<std::uint64_t>::max()) {
            exhausted_ = true;
        } else {
            ++next_sequence_;
        }
        return order_book::queues::PriorityKey{epoch_, assigned};
    }

    void advance_epoch() noexcept {
        ++epoch_;
        next_sequence_ = 1;
        exhausted_ = false;
    }

    void restore(std::uint64_t epoch, std::uint64_t next_sequence) noexcept {
        epoch_ = epoch;
        next_sequence_ = next_sequence;
        exhausted_ = false;
    }

    std::uint64_t epoch() const noexcept { return epoch_; }
    std::uint64_t next_sequence() const noexcept { return next_sequence_; }
    bool exhausted() const noexcept { return exhausted_; }

private:
    std::uint64_t epoch_{1};
    std::uint64_t next_sequence_{1};
    bool exhausted_{false};
};

} // namespace lob::matching_engine::price_time_priority
