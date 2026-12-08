#include "replay/clock/replay_clock_state_machine.hpp"

namespace lob::replay::clock {

namespace {
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::SourceError;
} // namespace

ReplayClockStateMachine::ReplayClockStateMachine() = default;

ReplayClockState ReplayClockStateMachine::current_state() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return state_;
}

std::vector<StateTransitionRecord> ReplayClockStateMachine::history() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return history_;
}

bool ReplayClockStateMachine::is_valid_transition(ReplayClockState from, ReplayClockState to) noexcept {
    if (from == to) {
        return false;
    }

    switch (from) {
        case ReplayClockState::Initialized:
            return to == ReplayClockState::Ready ||
                   to == ReplayClockState::Stopped ||
                   to == ReplayClockState::Error;
        case ReplayClockState::Ready:
            return to == ReplayClockState::Running ||
                   to == ReplayClockState::Paused ||
                   to == ReplayClockState::StepPending ||
                   to == ReplayClockState::Stopped ||
                   to == ReplayClockState::Error;
        case ReplayClockState::Running:
            return to == ReplayClockState::Paused ||
                   to == ReplayClockState::StepPending ||
                   to == ReplayClockState::Completed ||
                   to == ReplayClockState::Stopped ||
                   to == ReplayClockState::Error;
        case ReplayClockState::Paused:
            return to == ReplayClockState::Running ||
                   to == ReplayClockState::StepPending ||
                   to == ReplayClockState::Completed ||
                   to == ReplayClockState::Stopped ||
                   to == ReplayClockState::Error;
        case ReplayClockState::StepPending:
            return to == ReplayClockState::Paused ||
                   to == ReplayClockState::Running ||
                   to == ReplayClockState::Completed ||
                   to == ReplayClockState::Stopped ||
                   to == ReplayClockState::Error;
        case ReplayClockState::Completed:
            return to == ReplayClockState::Stopped ||
                   to == ReplayClockState::Ready ||
                   to == ReplayClockState::Error;
        case ReplayClockState::Stopped:
            return to == ReplayClockState::Ready ||
                   to == ReplayClockState::Error;
        case ReplayClockState::Error:
            return to == ReplayClockState::Stopped ||
                   to == ReplayClockState::Ready;
    }
    return false;
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::transition_to(
    ReplayClockState target,
    const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(target, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::mark_ready(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::Ready, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::start(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::Running, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::pause(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::Paused, reason, true);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::resume(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::Running, reason, true);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::request_step(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::StepPending, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::complete_step(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (state_ != ReplayClockState::StepPending) {
        return ResultState::failure(SourceError{
            .code = "REPLAY_CLOCK_INVALID_TRANSITION",
            .category = ErrorCategory::Internal,
            .severity = ErrorSeverity::RecoverableRecord,
            .source_id = "replay_clock_state_machine",
            .context = "complete_step",
            .message = "Cannot complete step from state " + to_string(state_)
        });
    }
    return transition_locked(ReplayClockState::Paused, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::complete(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::Completed, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::stop(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::Stopped, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::fail(const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    return transition_locked(ReplayClockState::Error, reason, false);
}

ReplayClockStateMachine::ResultState ReplayClockStateMachine::transition_locked(
    ReplayClockState target,
    const std::string& reason,
    bool idempotent_ok) {
    if (idempotent_ok && state_ == target) {
        return ResultState::success(state_);
    }

    if (!is_valid_transition(state_, target)) {
        return ResultState::failure(SourceError{
            .code = "REPLAY_CLOCK_INVALID_TRANSITION",
            .category = ErrorCategory::Internal,
            .severity = ErrorSeverity::RecoverableRecord,
            .source_id = "replay_clock_state_machine",
            .context = to_string(state_) + "->" + to_string(target),
            .message = "Invalid state transition from " + to_string(state_) + " to " + to_string(target)
        });
    }

    const ReplayClockState previous = state_;
    state_ = target;
    history_.push_back(StateTransitionRecord{
        .from = previous,
        .to = target,
        .reason = reason,
        .sequence = next_sequence_++
    });
    return ResultState::success(state_);
}

} // namespace lob::replay::clock
