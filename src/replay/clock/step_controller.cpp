#include "replay/clock/step_controller.hpp"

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

StepController::ResultVoid StepController::request_step_one() {
    kind_ = StepKind::SingleEvent;
    remaining_events_ = 1;
    target_timestamp_ns_.reset();
    target_sim_time_ns_.reset();
    return ResultVoid::success();
}

StepController::ResultVoid StepController::request_step_events(std::uint64_t count) {
    if (count == 0) {
        return ResultVoid::failure(make_error("REPLAY_CLOCK_INVALID_STEP_COUNT", "step_events count must be > 0"));
    }
    kind_ = StepKind::MultiEvent;
    remaining_events_ = count;
    target_timestamp_ns_.reset();
    target_sim_time_ns_.reset();
    return ResultVoid::success();
}

StepController::ResultVoid StepController::request_step_timestamp_group(
    std::optional<std::int64_t> group_timestamp_ns) {
    kind_ = StepKind::TimestampGroup;
    remaining_events_ = 0;
    target_timestamp_ns_ = group_timestamp_ns;
    target_sim_time_ns_.reset();
    return ResultVoid::success();
}

StepController::ResultVoid StepController::request_step_until_sim_time(std::int64_t target_sim_time_ns) {
    kind_ = StepKind::TargetSimTime;
    remaining_events_ = 0;
    target_timestamp_ns_.reset();
    target_sim_time_ns_ = target_sim_time_ns;
    return ResultVoid::success();
}

void StepController::cancel() noexcept {
    kind_ = StepKind::None;
    remaining_events_ = 0;
    target_timestamp_ns_.reset();
    target_sim_time_ns_.reset();
}

bool StepController::should_allow_next(
    std::optional<std::int64_t> next_event_ts_ns,
    std::int64_t /*current_sim_time_ns*/) const noexcept {
    switch (kind_) {
        case StepKind::None:
            return false;
        case StepKind::SingleEvent:
        case StepKind::MultiEvent:
            return remaining_events_ > 0;
        case StepKind::TimestampGroup:
            if (!target_timestamp_ns_.has_value()) {
                return !next_event_ts_ns.has_value();
            }
            return next_event_ts_ns.has_value() && *next_event_ts_ns == *target_timestamp_ns_;
        case StepKind::TargetSimTime:
            if (!target_sim_time_ns_.has_value()) {
                return false;
            }
            if (!next_event_ts_ns.has_value()) {
                return true;
            }
            return *next_event_ts_ns <= *target_sim_time_ns_;
    }
    return false;
}

bool StepController::on_event_consumed(
    std::optional<std::int64_t> next_event_ts_ns_after_consume) noexcept {
    switch (kind_) {
        case StepKind::None:
            return false;
        case StepKind::SingleEvent:
        case StepKind::MultiEvent:
            if (remaining_events_ > 0) {
                --remaining_events_;
            }
            if (remaining_events_ == 0) {
                cancel();
                return true;
            }
            return false;
        case StepKind::TimestampGroup:
            if (!target_timestamp_ns_.has_value()) {
                if (next_event_ts_ns_after_consume.has_value()) {
                    cancel();
                    return true;
                }
                return false;
            }
            if (!next_event_ts_ns_after_consume.has_value() ||
                *next_event_ts_ns_after_consume != *target_timestamp_ns_) {
                cancel();
                return true;
            }
            return false;
        case StepKind::TargetSimTime:
            if (!target_sim_time_ns_.has_value()) {
                cancel();
                return true;
            }
            if (next_event_ts_ns_after_consume.has_value() &&
                *next_event_ts_ns_after_consume > *target_sim_time_ns_) {
                cancel();
                return true;
            }
            return false;
    }
    return false;
}

} // namespace lob::replay::clock
