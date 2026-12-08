#pragma once

#include "replay/clock/replay_clock_state.hpp"
#include "replay/clock/replay_speed_controller.hpp"
#include "replay/clock/wall_clock_provider.hpp"

#include <cstdint>
#include <optional>
#include <vector>

namespace lob::replay::clock {

struct ReplayClockDiagnosticsSnapshot {
    ReplayClockState state{ReplayClockState::Initialized};
    ReplayMode mode{ReplayMode::RealTime};
    ReplaySpeed speed{1, 1};
    std::int64_t current_simulation_time_ns{0};
    std::uint64_t next_ordinal{0};
    std::uint64_t total_events{0};
    std::uint64_t events_consumed{0};

    std::int64_t last_lateness_ns{0};
    std::int64_t max_lateness_ns{0};
    std::int64_t total_lateness_ns{0};
    std::uint64_t overdue_count{0};

    std::int64_t last_wait_ns{0};
    std::int64_t total_wait_ns{0};

    std::int64_t total_paused_ns{0};
    std::uint64_t step_count{0};
    std::uint64_t pause_count{0};
    std::uint64_t resume_count{0};

    std::vector<SpeedChangeRecord> speed_history;
};

class ReplayClockDiagnostics {
public:
    ReplayClockDiagnostics() = default;

    void set_total_events(std::uint64_t total_events) noexcept { total_events_ = total_events; }
    void update_cursor(
        ReplayClockState state,
        ReplayMode mode,
        ReplaySpeed speed,
        std::int64_t sim_time_ns,
        std::uint64_t next_ordinal) noexcept;

    void record_pacing(std::int64_t wait_ns, std::int64_t lateness_ns) noexcept;
    void record_event_consumed() noexcept { ++events_consumed_; }
    void record_step() noexcept { ++step_count_; }
    void record_pause(IWallClockProvider::TimePoint now) noexcept;
    void record_resume(IWallClockProvider::TimePoint now) noexcept;
    void record_speed_change(const SpeedChangeRecord& record);
    void set_speed_history(std::vector<SpeedChangeRecord> history);

    [[nodiscard]] std::int64_t total_paused_ns(
        std::optional<IWallClockProvider::TimePoint> now = std::nullopt) const noexcept;

    [[nodiscard]] ReplayClockDiagnosticsSnapshot snapshot(
        std::optional<IWallClockProvider::TimePoint> now = std::nullopt) const;

    void reset() noexcept;

private:
    ReplayClockState state_{ReplayClockState::Initialized};
    ReplayMode mode_{ReplayMode::RealTime};
    ReplaySpeed speed_{1, 1};
    std::int64_t sim_time_ns_{0};
    std::uint64_t next_ordinal_{0};
    std::uint64_t total_events_{0};
    std::uint64_t events_consumed_{0};

    std::int64_t last_lateness_ns_{0};
    std::int64_t max_lateness_ns_{0};
    std::int64_t total_lateness_ns_{0};
    std::uint64_t overdue_count_{0};

    std::int64_t last_wait_ns_{0};
    std::int64_t total_wait_ns_{0};

    std::int64_t accumulated_paused_ns_{0};
    std::optional<IWallClockProvider::TimePoint> pause_started_at_;

    std::uint64_t step_count_{0};
    std::uint64_t pause_count_{0};
    std::uint64_t resume_count_{0};

    std::vector<SpeedChangeRecord> speed_history_;
};

} // namespace lob::replay::clock
