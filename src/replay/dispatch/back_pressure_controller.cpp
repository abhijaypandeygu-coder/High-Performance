#include "replay/dispatch/back_pressure_controller.hpp"

namespace lob::replay::dispatch {

BackPressureController::BackPressureController(const EventDispatchConfig& config)
    : policy_(config.back_pressure_policy),
      high_watermark_queue_depth_(config.high_watermark_queue_depth),
      low_watermark_queue_depth_(config.low_watermark_queue_depth) {}

BackPressureController::BackPressureController(BackPressurePolicy policy,
                                               std::uint64_t high_watermark_queue_depth,
                                               std::uint64_t low_watermark_queue_depth)
    : policy_(policy),
      high_watermark_queue_depth_(high_watermark_queue_depth),
      low_watermark_queue_depth_(low_watermark_queue_depth) {}

void BackPressureController::transition_to(BackPressureState next_state) noexcept {
    if (next_state != state_) {
        state_ = next_state;
        ++transition_count_;
    }
}

BackPressureState BackPressureController::evaluate(std::size_t current_queue_depth,
                                                   bool handler_back_pressured) {
    current_queue_depth_ = current_queue_depth;
    const bool effective_handler_bp = handler_back_pressured || !back_pressured_handlers_.empty();
    const bool above_high = current_queue_depth_ > high_watermark_queue_depth_;
    const bool at_or_above_high = current_queue_depth_ >= high_watermark_queue_depth_;
    const bool at_or_below_low = current_queue_depth_ <= low_watermark_queue_depth_;

    if (effective_handler_bp) {
        if (policy_ == BackPressurePolicy::SlowDown) {
            transition_to(BackPressureState::HighWatermark);
        } else {
            transition_to(BackPressureState::Blocked);
        }
        return state_;
    }

    if (at_or_above_high) {
        if (policy_ == BackPressurePolicy::SlowDown) {
            transition_to(BackPressureState::HighWatermark);
        } else if (above_high || state_ == BackPressureState::HighWatermark ||
                   state_ == BackPressureState::Blocked) {
            transition_to(BackPressureState::Blocked);
        } else {
            transition_to(BackPressureState::HighWatermark);
        }
        return state_;
    }

    if (at_or_below_low) {
        if (state_ == BackPressureState::Blocked || state_ == BackPressureState::HighWatermark) {
            transition_to(BackPressureState::Recovered);
        } else if (state_ == BackPressureState::Recovered) {
            transition_to(BackPressureState::Normal);
        }
        return state_;
    }

    // Hysteresis band: low_watermark < depth < high_watermark
    // Maintain current state (Normal stays Normal, HighWatermark/Blocked stay active until <= low_watermark).
    if (state_ == BackPressureState::Recovered) {
        transition_to(BackPressureState::Normal);
    }

    return state_;
}

void BackPressureController::signal_handler_back_pressure(const std::string& handler_id,
                                                          bool active) {
    if (active) {
        back_pressured_handlers_.insert(handler_id);
    } else {
        back_pressured_handlers_.erase(handler_id);
    }
    (void)evaluate(current_queue_depth_, !back_pressured_handlers_.empty());
}

BackPressureState BackPressureController::update_queue_depth(std::size_t depth) {
    return evaluate(depth, !back_pressured_handlers_.empty());
}

bool BackPressureController::should_block() const noexcept {
    if (policy_ == BackPressurePolicy::SlowDown) {
        return false;
    }
    return state_ == BackPressureState::Blocked;
}

void BackPressureController::reset() {
    current_queue_depth_ = 0;
    back_pressured_handlers_.clear();
    state_ = BackPressureState::Normal;
    transition_count_ = 0;
}

} // namespace lob::replay::dispatch
