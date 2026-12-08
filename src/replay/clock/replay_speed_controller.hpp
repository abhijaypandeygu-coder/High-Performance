#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/clock/replay_clock_state.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

namespace lob::replay::clock {

struct SpeedBounds {
    ReplaySpeed min_speed{1, 1000};
    ReplaySpeed max_speed{1'000'000, 1};
};

struct SpeedChangeRecord {
    std::chrono::steady_clock::time_point timestamp{};
    ReplaySpeed previous_speed{};
    ReplaySpeed new_speed{};
    std::string reason;
};

class ReplaySpeedController {
public:
    using ResultSpeed = lob::ingestion::sources::Result<ReplaySpeed>;

    explicit ReplaySpeedController(
        ReplaySpeed initial_speed = ReplaySpeed{1, 1},
        SpeedBounds bounds = SpeedBounds{});

    ResultSpeed set_speed(
        ReplaySpeed new_speed,
        std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now(),
        std::string reason = {});

    ResultSpeed set_speed_signed(
        std::int64_t numerator,
        std::int64_t denominator,
        std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now(),
        std::string reason = {});

    [[nodiscard]] ResultSpeed validate(ReplaySpeed speed) const;

    [[nodiscard]] ReplaySpeed current_speed() const noexcept { return current_speed_; }
    [[nodiscard]] const SpeedBounds& bounds() const noexcept { return bounds_; }
    [[nodiscard]] const std::vector<SpeedChangeRecord>& history() const noexcept { return history_; }

private:
    SpeedBounds bounds_;
    ReplaySpeed current_speed_{1, 1};
    std::vector<SpeedChangeRecord> history_;
};

} // namespace lob::replay::clock
