#include "replay/clock/replay_clock_diagnostics.hpp"

#include <algorithm>
#include <chrono>

namespace lob::replay::clock {

void ReplayClockDiagnostics::update_cursor(
    ReplayClockState state,
    ReplayMode mode,
    ReplaySpeed speed,
    std::int64_t sim_time_ns,
    std::uint64_t next_ordinal) noexcept {
    state_ = state;
    mode_ = mode;
    speed_ = speed;
    sim_time_ns_ = sim_time_ns;
    next_ordinal_ = next_ordinal;
}

void ReplayClockDiagnostics::record_pacing(std::int64_t wait_ns, std::int64_t lateness_ns) noexcept {
    last_wait_ns_ = wait_ns;
    if (wait_ns > 0) {
        total_wait_ns_ += wait_ns;
    }
    last_lateness_ns_ = lateness_ns;
    if (lateness_ns > 0) {
        ++overdue_count_;
        total_lateness_ns_ += lateness_ns;
        max_lateness_ns_ = std::max(max_lateness_ns_, lateness_ns);
    }
}

void ReplayClockDiagnostics::record_pause(IWallClockProvider::TimePoint now) noexcept {
    ++pause_count_;
    if (!pause_started_at_.has_value()) {
        pause_started_at_ = now;
    }
}

void ReplayClockDiagnostics::record_resume(IWallClockProvider::TimePoint now) noexcept {
    ++resume_count_;
    if (pause_started_at_.has_value()) {
        const auto delta = std::chrono::duration_cast<std::chrono::nanoseconds>(
            now - *pause_started_at_).count();
        if (delta > 0) {
            accumulated_paused_ns_ += delta;
        }
        pause_started_at_.reset();
    }
}

void ReplayClockDiagnostics::record_speed_change(const SpeedChangeRecord& record) {
    speed_history_.push_back(record);
}

void ReplayClockDiagnostics::set_speed_history(std::vector<SpeedChangeRecord> history) {
    speed_history_ = std::move(history);
}

std::int64_t ReplayClockDiagnostics::total_paused_ns(
    std::optional<IWallClockProvider::TimePoint> now) const noexcept {
    std::int64_t total = accumulated_paused_ns_;
    if (pause_started_at_.has_value() && now.has_value()) {
        const auto delta = std::chrono::duration_cast<std::chrono::nanoseconds>(
            *now - *pause_started_at_).count();
        if (delta > 0) {
            total += delta;
        }
    }
    return total;
}

ReplayClockDiagnosticsSnapshot ReplayClockDiagnostics::snapshot(
    std::optional<IWallClockProvider::TimePoint> now) const {
    ReplayClockDiagnosticsSnapshot snap;
    snap.state = state_;
    snap.mode = mode_;
    snap.speed = speed_;
    snap.current_simulation_time_ns = sim_time_ns_;
    snap.next_ordinal = next_ordinal_;
    snap.total_events = total_events_;
    snap.events_consumed = events_consumed_;
    snap.last_lateness_ns = last_lateness_ns_;
    snap.max_lateness_ns = max_lateness_ns_;
    snap.total_lateness_ns = total_lateness_ns_;
    snap.overdue_count = overdue_count_;
    snap.last_wait_ns = last_wait_ns_;
    snap.total_wait_ns = total_wait_ns_;
    snap.total_paused_ns = total_paused_ns(now);
    snap.step_count = step_count_;
    snap.pause_count = pause_count_;
    snap.resume_count = resume_count_;
    snap.speed_history = speed_history_;
    return snap;
}

void ReplayClockDiagnostics::reset() noexcept {
    state_ = ReplayClockState::Initialized;
    sim_time_ns_ = 0;
    next_ordinal_ = 0;
    events_consumed_ = 0;
    last_lateness_ns_ = 0;
    max_lateness_ns_ = 0;
    total_lateness_ns_ = 0;
    overdue_count_ = 0;
    last_wait_ns_ = 0;
    total_wait_ns_ = 0;
    accumulated_paused_ns_ = 0;
    pause_started_at_.reset();
    step_count_ = 0;
    pause_count_ = 0;
    resume_count_ = 0;
    speed_history_.clear();
}

} // namespace lob::replay::clock
