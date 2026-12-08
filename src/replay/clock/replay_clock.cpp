#include "replay/clock/replay_clock.hpp"

#include <utility>

namespace lob::replay::clock {

namespace {
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::SourceError;

SourceError make_error(const char* code, const char* msg) {
    SourceError err;
    err.code = code;
    err.category = ErrorCategory::Configuration;
    err.severity = ErrorSeverity::FatalSource;
    err.message = msg;
    return err;
}
} // namespace

ReplayClock::ReplayClock(
    const lob::replay::ordering::OrderingResult& ordering_result,
    ReplayClockConfiguration config,
    std::shared_ptr<IWallClockProvider> wall_clock)
    : ordering_result_(ordering_result)
    , config_(std::move(config))
    , wall_clock_(wall_clock ? std::move(wall_clock) : std::make_shared<SteadyWallClockProvider>())
    , sim_time_manager_(
          config_.simulation_time_policy,
          config_.missing_timestamp_policy,
          config_.regression_policy,
          config_.fallback_timestamp_ns)
    , speed_controller_(config_.speed) {
    diagnostics_.set_total_events(static_cast<std::uint64_t>(ordering_result_.ordered_events.size()));
    sync_diagnostics_cursor();
}

std::optional<std::int64_t> ReplayClock::event_timestamp_at(std::uint64_t ordinal) const noexcept {
    if (ordinal >= ordering_result_.ordered_events.size()) {
        return std::nullopt;
    }
    const auto& ts = ordering_result_.ordered_events[ordinal].timestamps;
    if (ts.exchange_timestamp.epoch_nanoseconds.has_value()) {
        return ts.exchange_timestamp.epoch_nanoseconds;
    }
    return ts.receive_timestamp.epoch_nanoseconds;
}

void ReplayClock::sync_diagnostics_cursor() noexcept {
    diagnostics_.update_cursor(
        state_machine_.current_state(),
        config_.mode,
        speed_controller_.current_speed(),
        sim_time_manager_.current_time_ns(),
        next_ordinal_);
}

ReplayClock::ResultVoid ReplayClock::start() {
    auto init_res = sim_time_manager_.initialize(config_.initial_simulation_time_ns);
    if (!init_res.ok()) {
        (void)state_machine_.fail(init_res.error().message);
        sync_diagnostics_cursor();
        return init_res;
    }

    if (state_machine_.current_state() == ReplayClockState::Initialized) {
        auto ready_res = state_machine_.mark_ready("clock_start");
        if (!ready_res.ok()) {
            sync_diagnostics_cursor();
            return ResultVoid::failure(ready_res.error());
        }
    }

    if (ordering_result_.ordered_events.empty()) {
        auto comp_res = state_machine_.complete("empty_event_stream");
        sync_diagnostics_cursor();
        if (!comp_res.ok()) {
            return ResultVoid::failure(comp_res.error());
        }
        return ResultVoid::success();
    }

    if (config_.start_paused || config_.mode == ReplayMode::Step) {
        auto start_res = state_machine_.start("start_before_pause");
        if (!start_res.ok()) {
            sync_diagnostics_cursor();
            return ResultVoid::failure(start_res.error());
        }
        auto pause_res = state_machine_.pause("start_paused");
        if (!pause_res.ok()) {
            sync_diagnostics_cursor();
            return ResultVoid::failure(pause_res.error());
        }
        diagnostics_.record_pause(wall_clock_->steady_now());
    } else {
        auto start_res = state_machine_.start("start_running");
        if (!start_res.ok()) {
            sync_diagnostics_cursor();
            return ResultVoid::failure(start_res.error());
        }
        if (sim_time_manager_.is_initialized()) {
            pacer_.reanchor(sim_time_manager_.current_time_ns(), wall_clock_->steady_now());
        }
    }

    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::pause() {
    const auto cur = state_machine_.current_state();
    if (cur == ReplayClockState::Paused) {
        return ResultVoid::success();
    }
    step_controller_.cancel();
    auto res = state_machine_.pause("pause_requested");
    if (!res.ok()) {
        return ResultVoid::failure(res.error());
    }
    diagnostics_.record_pause(wall_clock_->steady_now());
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::resume() {
    const auto cur = state_machine_.current_state();
    if (cur == ReplayClockState::Running) {
        return ResultVoid::success();
    }
    step_controller_.cancel();
    auto res = state_machine_.resume("resume_requested");
    if (!res.ok()) {
        return ResultVoid::failure(res.error());
    }
    const auto now = wall_clock_->steady_now();
    diagnostics_.record_resume(now);
    if (sim_time_manager_.is_initialized()) {
        pacer_.reanchor(sim_time_manager_.current_time_ns(), now);
    } else {
        pacer_.reset();
    }
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::stop() {
    step_controller_.cancel();
    auto res = state_machine_.stop("stop_requested");
    if (!res.ok()) {
        return ResultVoid::failure(res.error());
    }
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::set_speed(ReplaySpeed speed, std::string reason) {
    const auto now = wall_clock_->steady_now();
    auto res = speed_controller_.set_speed(speed, now, std::move(reason));
    if (!res.ok()) {
        return ResultVoid::failure(res.error());
    }
    if (pacer_.is_anchored() && sim_time_manager_.is_initialized()) {
        pacer_.reanchor(sim_time_manager_.current_time_ns(), now);
    }
    diagnostics_.set_speed_history(speed_controller_.history());
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::step_one() {
    if (next_ordinal_ >= ordering_result_.ordered_events.size()) {
        return ResultVoid::failure(make_error("REPLAY_CLOCK_NO_EVENTS", "Cannot step_one: no remaining events"));
    }
    auto step_res = step_controller_.request_step_one();
    if (!step_res.ok()) {
        return step_res;
    }
    auto sm_res = state_machine_.request_step("step_one");
    if (!sm_res.ok()) {
        step_controller_.cancel();
        return ResultVoid::failure(sm_res.error());
    }
    diagnostics_.record_step();
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::step_events(std::uint64_t count) {
    if (next_ordinal_ >= ordering_result_.ordered_events.size()) {
        return ResultVoid::failure(make_error("REPLAY_CLOCK_NO_EVENTS", "Cannot step_events: no remaining events"));
    }
    auto step_res = step_controller_.request_step_events(count);
    if (!step_res.ok()) {
        return step_res;
    }
    auto sm_res = state_machine_.request_step("step_events");
    if (!sm_res.ok()) {
        step_controller_.cancel();
        return ResultVoid::failure(sm_res.error());
    }
    diagnostics_.record_step();
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::step_timestamp_group() {
    if (next_ordinal_ >= ordering_result_.ordered_events.size()) {
        return ResultVoid::failure(make_error("REPLAY_CLOCK_NO_EVENTS", "Cannot step_timestamp_group: no remaining events"));
    }
    const auto group_ts = event_timestamp_at(next_ordinal_);
    auto step_res = step_controller_.request_step_timestamp_group(group_ts);
    if (!step_res.ok()) {
        return step_res;
    }
    auto sm_res = state_machine_.request_step("step_timestamp_group");
    if (!sm_res.ok()) {
        step_controller_.cancel();
        return ResultVoid::failure(sm_res.error());
    }
    diagnostics_.record_step();
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

ReplayClock::ResultVoid ReplayClock::step_until_sim_time(std::int64_t target_sim_time_ns) {
    if (next_ordinal_ >= ordering_result_.ordered_events.size()) {
        return ResultVoid::failure(make_error("REPLAY_CLOCK_NO_EVENTS", "Cannot step_until_sim_time: no remaining events"));
    }
    auto step_res = step_controller_.request_step_until_sim_time(target_sim_time_ns);
    if (!step_res.ok()) {
        return step_res;
    }
    auto sm_res = state_machine_.request_step("step_until_sim_time");
    if (!sm_res.ok()) {
        step_controller_.cancel();
        return ResultVoid::failure(sm_res.error());
    }
    diagnostics_.record_step();
    sync_diagnostics_cursor();
    return ResultVoid::success();
}

EventEligibility ReplayClock::poll_next() {
    EventEligibility elig;
    elig.next_ordinal = next_ordinal_;
    elig.current_simulation_time_ns = sim_time_manager_.current_time_ns();

    const auto cur_state = state_machine_.current_state();
    if (next_ordinal_ >= ordering_result_.ordered_events.size() ||
        cur_state == ReplayClockState::Completed ||
        cur_state == ReplayClockState::Stopped ||
        cur_state == ReplayClockState::Error ||
        cur_state == ReplayClockState::Initialized ||
        cur_state == ReplayClockState::Ready) {
        elig.eligible = false;
        return elig;
    }

    const auto next_ts = event_timestamp_at(next_ordinal_);
    elig.event_timestamp_ns = next_ts.value_or(sim_time_manager_.current_time_ns());
    elig.target_simulation_time_ns = elig.event_timestamp_ns;

    if (cur_state == ReplayClockState::Paused) {
        elig.eligible = false;
        elig.is_paused = true;
        return elig;
    }

    if (cur_state == ReplayClockState::StepPending) {
        elig.is_step_triggered = true;
        elig.eligible = step_controller_.should_allow_next(
            next_ts, sim_time_manager_.current_time_ns());
        return elig;
    }

    // Running
    if (!pacer_.is_anchored()) {
        pacer_.reanchor(elig.target_simulation_time_ns, wall_clock_->steady_now());
    }
    const auto decision = pacer_.evaluate(
        elig.target_simulation_time_ns,
        speed_controller_.current_speed(),
        config_.mode,
        wall_clock_->steady_now());

    elig.eligible = decision.is_due;
    elig.wall_deadline = decision.wall_deadline;
    return elig;
}

ReplayClock::ResultEligibility ReplayClock::advance_if_eligible() {
    const auto elig = poll_next();
    if (!elig.eligible) {
        return ResultEligibility::success(elig);
    }

    const auto cur_state = state_machine_.current_state();
    const auto next_ts = event_timestamp_at(next_ordinal_);

    if (cur_state == ReplayClockState::Running && pacer_.is_anchored()) {
        const auto decision = pacer_.evaluate(
            elig.target_simulation_time_ns,
            speed_controller_.current_speed(),
            config_.mode,
            wall_clock_->steady_now());
        diagnostics_.record_pacing(decision.wait_ns, decision.lateness_ns);
    }

    auto sim_res = sim_time_manager_.observe_event_timestamp(next_ts);
    if (!sim_res.ok()) {
        (void)state_machine_.fail(sim_res.error().message);
        sync_diagnostics_cursor();
        return ResultEligibility::failure(sim_res.error());
    }

    ++next_ordinal_;
    diagnostics_.record_event_consumed();

    if (cur_state == ReplayClockState::StepPending) {
        const auto after_ts = event_timestamp_at(next_ordinal_);
        const bool step_done = step_controller_.on_event_consumed(after_ts);
        if (step_done && next_ordinal_ < ordering_result_.ordered_events.size()) {
            (void)state_machine_.complete_step("step_completed");
            diagnostics_.record_pause(wall_clock_->steady_now());
        }
    }

    if (next_ordinal_ >= ordering_result_.ordered_events.size()) {
        (void)state_machine_.complete("all_events_consumed");
    }

    sync_diagnostics_cursor();
    return ResultEligibility::success(elig);
}

std::int64_t ReplayClock::current_simulation_time() const noexcept {
    return sim_time_manager_.current_time_ns();
}

ReplayClockState ReplayClock::state() const {
    return state_machine_.current_state();
}

ReplayClockDiagnosticsSnapshot ReplayClock::diagnostics_snapshot() const {
    return diagnostics_.snapshot(wall_clock_->steady_now());
}

} // namespace lob::replay::clock
