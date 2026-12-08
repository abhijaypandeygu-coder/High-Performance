#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/clock/replay_clock_state.hpp"

#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

namespace lob::replay::clock {

struct StateTransitionRecord {
    ReplayClockState from{ReplayClockState::Initialized};
    ReplayClockState to{ReplayClockState::Initialized};
    std::string reason;
    std::uint64_t sequence{0};
};

class ReplayClockStateMachine {
public:
    using ResultState = lob::ingestion::sources::Result<ReplayClockState>;

    ReplayClockStateMachine();

    [[nodiscard]] ReplayClockState current_state() const;
    [[nodiscard]] std::vector<StateTransitionRecord> history() const;
    [[nodiscard]] static bool is_valid_transition(ReplayClockState from, ReplayClockState to) noexcept;

    ResultState transition_to(ReplayClockState target, const std::string& reason = "");
    ResultState mark_ready(const std::string& reason = "ready");
    ResultState start(const std::string& reason = "start");
    ResultState pause(const std::string& reason = "pause");
    ResultState resume(const std::string& reason = "resume");
    ResultState request_step(const std::string& reason = "step_request");
    ResultState complete_step(const std::string& reason = "step_complete");
    ResultState complete(const std::string& reason = "completed");
    ResultState stop(const std::string& reason = "stopped");
    ResultState fail(const std::string& reason);

private:
    ResultState transition_locked(ReplayClockState target, const std::string& reason, bool idempotent_ok);

    mutable std::mutex mutex_;
    ReplayClockState state_{ReplayClockState::Initialized};
    std::vector<StateTransitionRecord> history_;
    std::uint64_t next_sequence_{1};
};

} // namespace lob::replay::clock
