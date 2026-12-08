#pragma once

#include "replay/clock/replay_clock_state.hpp"
#include "replay/clock/wall_clock_provider.hpp"

#include <cstdint>

namespace lob::replay::clock {

struct PacingDecision {
    bool is_due{false};
    IWallClockProvider::TimePoint wall_deadline{};
    std::int64_t wait_ns{0};
    std::int64_t lateness_ns{0};
    bool max_throughput{false};
};

class ReplayPacer {
public:
    ReplayPacer() = default;

    void reanchor(std::int64_t sim_anchor_ns, IWallClockProvider::TimePoint wall_anchor_tp) noexcept;

    void reset() noexcept;

    [[nodiscard]] bool is_anchored() const noexcept { return anchored_; }
    [[nodiscard]] std::int64_t sim_anchor_ns() const noexcept { return sim_anchor_ns_; }
    [[nodiscard]] IWallClockProvider::TimePoint wall_anchor_tp() const noexcept { return wall_anchor_tp_; }

    [[nodiscard]] IWallClockProvider::TimePoint compute_deadline(
        std::int64_t target_sim_time_ns,
        ReplaySpeed speed,
        ReplayMode mode) const noexcept;

    [[nodiscard]] PacingDecision evaluate(
        std::int64_t target_sim_time_ns,
        ReplaySpeed speed,
        ReplayMode mode,
        IWallClockProvider::TimePoint wall_now) const noexcept;

private:
    bool anchored_{false};
    std::int64_t sim_anchor_ns_{0};
    IWallClockProvider::TimePoint wall_anchor_tp_{};
};

} // namespace lob::replay::clock
