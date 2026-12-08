#include "replay/checkpointing/checkpoint_scheduler.hpp"

#include <utility>

namespace lob::replay::checkpointing {

CheckpointScheduler::CheckpointScheduler(CheckpointConfig config)
    : config_(std::move(config)) {}

void CheckpointScheduler::request_manual_checkpoint(std::string reason) {
    manual_pending_ = true;
    manual_reason_ = reason.empty() ? "manual" : std::move(reason);
}

SchedulerTriggerDecision CheckpointScheduler::evaluate(
    std::uint64_t current_ordinal,
    std::int64_t current_sim_time_ns,
    bool at_safe_boundary) const {
    if (!config_.enabled || !at_safe_boundary) {
        return {false, {}};
    }

    // Prevent duplicate triggers at the exact same ordinal.
    if (has_last_checkpoint_ && current_ordinal <= last_checkpoint_ordinal_) {
        return {false, {}};
    }

    if (manual_pending_) {
        return {true, manual_reason_};
    }

    switch (config_.interval_mode) {
        case CheckpointIntervalMode::EventCount: {
            if (config_.event_interval == 0) {
                return {false, {}};
            }
            const std::uint64_t delta = has_last_checkpoint_
                ? (current_ordinal - last_checkpoint_ordinal_)
                : current_ordinal;
            if (delta >= config_.event_interval) {
                return {true, "event_interval"};
            }
            return {false, {}};
        }
        case CheckpointIntervalMode::SimulationTime: {
            if (config_.simulation_time_interval_ns == 0) {
                return {false, {}};
            }
            if (!has_last_checkpoint_) {
                if (current_sim_time_ns >= static_cast<std::int64_t>(config_.simulation_time_interval_ns)) {
                    return {true, "simulation_time_interval"};
                }
                return {false, {}};
            }
            const std::int64_t delta_ns = current_sim_time_ns - last_checkpoint_sim_time_ns_;
            if (delta_ns >= static_cast<std::int64_t>(config_.simulation_time_interval_ns)) {
                return {true, "simulation_time_interval"};
            }
            return {false, {}};
        }
        case CheckpointIntervalMode::Manual:
            return {false, {}};
    }

    return {false, {}};
}

void CheckpointScheduler::mark_checkpoint_taken(std::uint64_t ordinal, std::int64_t sim_time_ns) {
    has_last_checkpoint_ = true;
    last_checkpoint_ordinal_ = ordinal;
    last_checkpoint_sim_time_ns_ = sim_time_ns;
    manual_pending_ = false;
    manual_reason_ = "manual";
}

void CheckpointScheduler::reset() {
    has_last_checkpoint_ = false;
    last_checkpoint_ordinal_ = 0;
    last_checkpoint_sim_time_ns_ = 0;
    manual_pending_ = false;
    manual_reason_ = "manual";
}

} // namespace lob::replay::checkpointing
