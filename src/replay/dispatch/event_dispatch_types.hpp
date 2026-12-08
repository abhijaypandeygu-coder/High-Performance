#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"

namespace lob::replay::dispatch {

class IEventHandler;

enum class DispatchStatus {
    Success,
    HandlerFailed,
    InvalidEventQuarantined,
    BackPressureBlocked,
    NoHandlerRegistered,
    Halted
};

inline std::string to_string(DispatchStatus status) {
    switch (status) {
        case DispatchStatus::Success: return "Success";
        case DispatchStatus::HandlerFailed: return "HandlerFailed";
        case DispatchStatus::InvalidEventQuarantined: return "InvalidEventQuarantined";
        case DispatchStatus::BackPressureBlocked: return "BackPressureBlocked";
        case DispatchStatus::NoHandlerRegistered: return "NoHandlerRegistered";
        case DispatchStatus::Halted: return "Halted";
    }
    return "Unknown";
}

enum class BackPressureState {
    Normal,
    HighWatermark,
    Blocked,
    Recovered
};

inline std::string to_string(BackPressureState state) {
    switch (state) {
        case BackPressureState::Normal: return "Normal";
        case BackPressureState::HighWatermark: return "HighWatermark";
        case BackPressureState::Blocked: return "Blocked";
        case BackPressureState::Recovered: return "Recovered";
    }
    return "Unknown";
}

enum class BackPressurePolicy {
    Block,
    SlowDown,
    FailFast
};

inline std::string to_string(BackPressurePolicy policy) {
    switch (policy) {
        case BackPressurePolicy::Block: return "Block";
        case BackPressurePolicy::SlowDown: return "SlowDown";
        case BackPressurePolicy::FailFast: return "FailFast";
    }
    return "Unknown";
}

enum class ErrorPolicy {
    FailFast,
    QuarantineAndContinue,
    SkipAndLog
};

inline std::string to_string(ErrorPolicy policy) {
    switch (policy) {
        case ErrorPolicy::FailFast: return "FailFast";
        case ErrorPolicy::QuarantineAndContinue: return "QuarantineAndContinue";
        case ErrorPolicy::SkipAndLog: return "SkipAndLog";
    }
    return "Unknown";
}

enum class HandlerExecutionMode {
    Synchronous
};

inline std::string to_string(HandlerExecutionMode mode) {
    switch (mode) {
        case HandlerExecutionMode::Synchronous: return "Synchronous";
    }
    return "Unknown";
}

enum class HandlerErrorSeverity {
    Recoverable,
    Fatal
};

inline std::string to_string(HandlerErrorSeverity severity) {
    switch (severity) {
        case HandlerErrorSeverity::Recoverable: return "Recoverable";
        case HandlerErrorSeverity::Fatal: return "Fatal";
    }
    return "Unknown";
}

struct HandlerRegistration {
    std::string handler_id;
    std::string handler_name;
    std::vector<lob::ingestion::event_normalization::CanonicalEventType> subscribed_types;
    std::int32_t priority{0};
    bool enabled{true};
    std::shared_ptr<IEventHandler> handler;
};

struct HandlerResult {
    bool ok{true};
    std::string error_code;
    std::string error_message;
    HandlerErrorSeverity severity{HandlerErrorSeverity::Recoverable};
    std::uint64_t execution_time_ns{0};
    bool back_pressure_requested{false};

    [[nodiscard]] static HandlerResult success(std::uint64_t exec_time_ns = 0,
                                               bool back_pressure = false) {
        HandlerResult res;
        res.ok = true;
        res.execution_time_ns = exec_time_ns;
        res.back_pressure_requested = back_pressure;
        return res;
    }

    [[nodiscard]] static HandlerResult failure(std::string code,
                                               std::string message,
                                               HandlerErrorSeverity sev = HandlerErrorSeverity::Recoverable,
                                               std::uint64_t exec_time_ns = 0,
                                               bool back_pressure = false) {
        HandlerResult res;
        res.ok = false;
        res.error_code = std::move(code);
        res.error_message = std::move(message);
        res.severity = sev;
        res.execution_time_ns = exec_time_ns;
        res.back_pressure_requested = back_pressure;
        return res;
    }
};

struct DispatchResult {
    DispatchStatus status{DispatchStatus::Success};
    std::string event_id;
    std::uint64_t replay_sequence{0};
    std::uint32_t handlers_invoked{0};
    std::uint32_t handlers_succeeded{0};
    std::uint32_t handlers_failed{0};
    bool quarantined{false};
    BackPressureState back_pressure_state{BackPressureState::Normal};
    std::uint64_t total_dispatch_time_ns{0};
    std::string error_message;
};

struct InvalidEventRecord {
    std::string event_id;
    std::uint64_t replay_sequence{0};
    std::string instrument_id;
    lob::ingestion::event_normalization::CanonicalEventType event_type{
        lob::ingestion::event_normalization::CanonicalEventType::Unknown};
    std::int64_t timestamp_ns{0};
    std::string failure_reason;
    std::string error_code;
    std::string source_id;
    std::string raw_payload_json;
    std::int64_t quarantined_at_utc_ns{0};
};

struct QuarantineSummary {
    std::string run_id;
    std::uint64_t total_quarantined{0};
    std::map<std::string, std::uint64_t> counts_by_reason;
    std::string quarantine_dir;
    std::string manifest_path;
};

struct DispatchMetricsSnapshot {
    std::uint64_t total_received{0};
    std::uint64_t total_dispatched{0};
    std::uint64_t total_succeeded{0};
    std::uint64_t total_failed{0};
    std::uint64_t total_quarantined{0};
    std::uint64_t total_unhandled{0};
    std::uint64_t back_pressure_events{0};
    std::map<std::string, std::uint64_t> counts_by_event_type;
    std::map<std::string, std::uint64_t> counts_by_handler;
    std::uint64_t total_dispatch_time_ns{0};
    double avg_dispatch_time_ns{0.0};
    std::uint64_t max_dispatch_time_ns{0};
};

} // namespace lob::replay::dispatch
