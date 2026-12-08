#pragma once

#include <chrono>
#include <cstdint>
#include <string>

namespace lob::replay::clock {

enum class ReplayClockState {
    Initialized,
    Ready,
    Running,
    Paused,
    StepPending,
    Completed,
    Stopped,
    Error
};

enum class ReplayMode {
    RealTime,
    Accelerated,
    SlowMotion,
    Step,
    MaxThroughput
};

enum class SimulationTimePolicy {
    EventTimeFollowing,
    ExplicitInitialization,
    ControlledManual
};

enum class MissingTimestampPolicy {
    Reject,
    Skip,
    HoldLastValid,
    Fallback
};

enum class TimestampRegressionPolicy {
    Fail,
    HoldLastValid,
    WarnAndContinue
};

struct ReplaySpeed {
    std::uint64_t numerator{1};
    std::uint64_t denominator{1};

    [[nodiscard]] constexpr bool is_valid() const noexcept {
        return numerator > 0 && denominator > 0;
    }

    [[nodiscard]] constexpr double as_double() const noexcept {
        if (denominator == 0) {
            return 0.0;
        }
        return static_cast<double>(numerator) / static_cast<double>(denominator);
    }

    constexpr bool operator==(const ReplaySpeed& other) const noexcept = default;
};

struct EventEligibility {
    bool eligible{false};
    std::uint64_t next_ordinal{0};
    std::int64_t event_timestamp_ns{0};
    std::int64_t current_simulation_time_ns{0};
    std::int64_t target_simulation_time_ns{0};
    std::chrono::steady_clock::time_point wall_deadline{};
    bool is_paused{false};
    bool is_step_triggered{false};
};

inline std::string to_string(ReplayClockState state) {
    switch (state) {
        case ReplayClockState::Initialized: return "Initialized";
        case ReplayClockState::Ready: return "Ready";
        case ReplayClockState::Running: return "Running";
        case ReplayClockState::Paused: return "Paused";
        case ReplayClockState::StepPending: return "StepPending";
        case ReplayClockState::Completed: return "Completed";
        case ReplayClockState::Stopped: return "Stopped";
        case ReplayClockState::Error: return "Error";
    }
    return "Unknown";
}

inline std::string to_string(ReplayMode mode) {
    switch (mode) {
        case ReplayMode::RealTime: return "RealTime";
        case ReplayMode::Accelerated: return "Accelerated";
        case ReplayMode::SlowMotion: return "SlowMotion";
        case ReplayMode::Step: return "Step";
        case ReplayMode::MaxThroughput: return "MaxThroughput";
    }
    return "Unknown";
}

inline std::string to_string(SimulationTimePolicy policy) {
    switch (policy) {
        case SimulationTimePolicy::EventTimeFollowing: return "EventTimeFollowing";
        case SimulationTimePolicy::ExplicitInitialization: return "ExplicitInitialization";
        case SimulationTimePolicy::ControlledManual: return "ControlledManual";
    }
    return "Unknown";
}

inline std::string to_string(MissingTimestampPolicy policy) {
    switch (policy) {
        case MissingTimestampPolicy::Reject: return "Reject";
        case MissingTimestampPolicy::Skip: return "Skip";
        case MissingTimestampPolicy::HoldLastValid: return "HoldLastValid";
        case MissingTimestampPolicy::Fallback: return "Fallback";
    }
    return "Unknown";
}

inline std::string to_string(TimestampRegressionPolicy policy) {
    switch (policy) {
        case TimestampRegressionPolicy::Fail: return "Fail";
        case TimestampRegressionPolicy::HoldLastValid: return "HoldLastValid";
        case TimestampRegressionPolicy::WarnAndContinue: return "WarnAndContinue";
    }
    return "Unknown";
}

} // namespace lob::replay::clock
