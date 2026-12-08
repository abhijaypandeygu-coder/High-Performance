#pragma once

#include <cstdint>
#include <limits>
#include <optional>
#include <string>

namespace lob::matching_engine::trade_generation {

struct AllocatedTradeId {
    std::string trade_id;
    std::uint64_t sequence{0};
};

/// Deterministic trade ID allocator with overflow detection and checkpoint restore.
class TradeIdAllocator {
public:
    explicit TradeIdAllocator(
        std::string session_id = "RUN_001",
        std::uint64_t next_sequence = 1)
        : session_id_(std::move(session_id)), next_sequence_(next_sequence) {}

    std::optional<AllocatedTradeId> allocate(const std::string& instrument_id) {
        if (exhausted_) {
            return std::nullopt;
        }
        const std::uint64_t seq = next_sequence_;
        if (next_sequence_ == std::numeric_limits<std::uint64_t>::max()) {
            exhausted_ = true;
        } else {
            ++next_sequence_;
        }
        return AllocatedTradeId{
            session_id_ + ":" + instrument_id + ":" + std::to_string(seq),
            seq
        };
    }

    void restore(std::uint64_t next_sequence) noexcept {
        next_sequence_ = next_sequence;
        exhausted_ = false;
    }

    std::uint64_t next_sequence() const noexcept { return next_sequence_; }
    bool exhausted() const noexcept { return exhausted_; }

private:
    std::string session_id_;
    std::uint64_t next_sequence_{1};
    bool exhausted_{false};
};

} // namespace lob::matching_engine::trade_generation
