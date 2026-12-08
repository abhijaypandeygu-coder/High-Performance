#include "replay/clock/simulation_time_manager.hpp"

#include <utility>

namespace lob::replay::clock {

using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::SourceError;

namespace {

SourceError make_error(std::string code, std::string message) {
    return SourceError{
        std::move(code),
        ErrorCategory::Internal,
        ErrorSeverity::FatalSource,
        "replay_clock",
        "SimulationTimeManager",
        std::nullopt,
        std::nullopt,
        std::move(message)};
}

} // namespace

SimulationTimeManager::SimulationTimeManager(
    SimulationTimePolicy policy,
    MissingTimestampPolicy missing_policy,
    TimestampRegressionPolicy regression_policy,
    std::int64_t fallback_timestamp_ns)
    : policy_(policy),
      missing_policy_(missing_policy),
      regression_policy_(regression_policy),
      fallback_timestamp_ns_(fallback_timestamp_ns) {}

SimulationTimeManager::ResultVoid SimulationTimeManager::initialize(
    std::optional<std::int64_t> explicit_initial_ns) {
    if (policy_ == SimulationTimePolicy::ExplicitInitialization) {
        if (!explicit_initial_ns.has_value()) {
            return ResultVoid::failure(make_error(
                "REPLAY_CLOCK_MISSING_INITIAL_SIM_TIME",
                "ExplicitInitialization policy requires an initial simulation timestamp"));
        }
        current_sim_time_ns_ = *explicit_initial_ns;
        last_valid_timestamp_ns_ = *explicit_initial_ns;
        initialized_ = true;
        return ResultVoid::success();
    }

    if (explicit_initial_ns.has_value()) {
        current_sim_time_ns_ = *explicit_initial_ns;
        last_valid_timestamp_ns_ = *explicit_initial_ns;
        initialized_ = true;
    }
    return ResultVoid::success();
}

SimulationTimeManager::ResultUpdate SimulationTimeManager::observe_event_timestamp(
    std::optional<std::int64_t> event_timestamp_ns) {
    SimulationTimeUpdate update;

    if (!event_timestamp_ns.has_value()) {
        ++missing_count_;
        update.missing = true;

        switch (missing_policy_) {
            case MissingTimestampPolicy::Reject:
                return ResultUpdate::failure(make_error(
                    "REPLAY_CLOCK_MISSING_TIMESTAMP",
                    "Event timestamp is missing under MissingTimestampPolicy::Reject"));

            case MissingTimestampPolicy::Skip:
                ++skipped_count_;
                update.skipped = true;
                update.effective_timestamp_ns = current_sim_time_ns_;
                update.current_simulation_time_ns = current_sim_time_ns_;
                update.note = "Missing timestamp skipped";
                return ResultUpdate::success(update);

            case MissingTimestampPolicy::HoldLastValid:
                if (!last_valid_timestamp_ns_.has_value()) {
                    return ResultUpdate::failure(make_error(
                        "REPLAY_CLOCK_NO_LAST_VALID_TIMESTAMP",
                        "MissingTimestampPolicy::HoldLastValid cannot hold before any valid timestamp"));
                }
                update.effective_timestamp_ns = *last_valid_timestamp_ns_;
                update.current_simulation_time_ns = current_sim_time_ns_;
                update.note = "Missing timestamp held at last valid";
                return ResultUpdate::success(update);

            case MissingTimestampPolicy::Fallback:
                event_timestamp_ns = fallback_timestamp_ns_;
                update.note = "Missing timestamp replaced with fallback";
                break;
        }
    }

    const std::int64_t ts = *event_timestamp_ns;

    if (!initialized_) {
        if (policy_ == SimulationTimePolicy::ExplicitInitialization) {
            return ResultUpdate::failure(make_error(
                "REPLAY_CLOCK_UNINITIALIZED",
                "SimulationTimeManager not initialized under ExplicitInitialization policy"));
        }
        current_sim_time_ns_ = ts;
        last_valid_timestamp_ns_ = ts;
        initialized_ = true;
        update.initialized_on_this_event = true;
        update.effective_timestamp_ns = ts;
        update.current_simulation_time_ns = current_sim_time_ns_;
        return ResultUpdate::success(update);
    }

    if (ts < current_sim_time_ns_) {
        ++regression_count_;
        update.regressed = true;

        switch (regression_policy_) {
            case TimestampRegressionPolicy::Fail:
                return ResultUpdate::failure(make_error(
                    "REPLAY_CLOCK_TIMESTAMP_REGRESSION",
                    "Timestamp regression detected: event timestamp is earlier than current simulation time"));

            case TimestampRegressionPolicy::HoldLastValid:
                update.effective_timestamp_ns = current_sim_time_ns_;
                update.current_simulation_time_ns = current_sim_time_ns_;
                update.note = "Timestamp regression held at current simulation time";
                return ResultUpdate::success(update);

            case TimestampRegressionPolicy::WarnAndContinue:
                // Never move simulation time backward silently; hold current_sim_time_ns_
                // while reporting the regressed event timestamp and warning note.
                update.effective_timestamp_ns = ts;
                update.current_simulation_time_ns = current_sim_time_ns_;
                update.note = "Warning: timestamp regression observed; simulation time held";
                return ResultUpdate::success(update);
        }
    }

    // Identical or forward timestamp.
    last_valid_timestamp_ns_ = ts;
    if (policy_ != SimulationTimePolicy::ControlledManual) {
        current_sim_time_ns_ = ts;
    }

    update.effective_timestamp_ns = ts;
    update.current_simulation_time_ns = current_sim_time_ns_;
    return ResultUpdate::success(update);
}

SimulationTimeManager::ResultUpdate SimulationTimeManager::advance_to(
    std::int64_t target_simulation_time_ns) {
    if (initialized_ && target_simulation_time_ns < current_sim_time_ns_) {
        ++regression_count_;
        return ResultUpdate::failure(make_error(
            "REPLAY_CLOCK_TIMESTAMP_REGRESSION",
            "Cannot move simulation time backward"));
    }

    SimulationTimeUpdate update;
    if (!initialized_) {
        initialized_ = true;
        update.initialized_on_this_event = true;
    }
    current_sim_time_ns_ = target_simulation_time_ns;
    last_valid_timestamp_ns_ = target_simulation_time_ns;
    update.effective_timestamp_ns = target_simulation_time_ns;
    update.current_simulation_time_ns = current_sim_time_ns_;
    return ResultUpdate::success(update);
}

void SimulationTimeManager::reset() {
    initialized_ = false;
    current_sim_time_ns_ = 0;
    last_valid_timestamp_ns_.reset();
    regression_count_ = 0;
    missing_count_ = 0;
    skipped_count_ = 0;
}

} // namespace lob::replay::clock
