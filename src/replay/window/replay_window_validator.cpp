#include "replay/window/replay_window_validator.hpp"

#include <algorithm>
#include <string>
#include <vector>

namespace lob::replay::window {

namespace {

using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

Result<void> make_validation_error(
    ReplayWindowDiagnosticCode code,
    const std::string& message,
    const std::string& field_name,
    ReplayWindowDiagnosticsCollector* diagnostics) {
    if (diagnostics != nullptr) {
        diagnostics->record(
            code,
            DiagnosticSeverity::Error,
            message,
            std::nullopt,
            {},
            {},
            {},
            field_name);
    }

    SourceError err;
    err.code = to_string(code);
    err.category = ErrorCategory::Configuration;
    err.severity = ErrorSeverity::ConfigurationIntervention;
    err.context = field_name;
    err.message = message;
    return Result<void>::failure(std::move(err));
}

bool windows_overlap(const TimeWindow& a, const TimeWindow& b) {
    // Assumes a.start_ns <= b.start_ns
    if (a.end_ns < b.start_ns) {
        return false;
    }
    if (a.end_ns == b.start_ns) {
        return a.inclusive_end && b.inclusive_start;
    }
    return true;
}

bool windows_equal(const TimeWindow& a, const TimeWindow& b) {
    return a.start_ns == b.start_ns &&
           a.end_ns == b.end_ns &&
           a.inclusive_start == b.inclusive_start &&
           a.inclusive_end == b.inclusive_end;
}

} // namespace

Result<void> ReplayWindowValidator::validate(
    const ReplayWindowConfiguration& config,
    ReplayWindowDiagnosticsCollector* diagnostics) {
    if (config.replay_start_ns.has_value() && *config.replay_start_ns < 0) {
        return make_validation_error(
            ReplayWindowDiagnosticCode::INVALID_REPLAY_START,
            "replay_start_ns must be non-negative",
            "replay_start_ns",
            diagnostics);
    }

    if (config.replay_end_ns.has_value() && *config.replay_end_ns < 0) {
        return make_validation_error(
            ReplayWindowDiagnosticCode::INVALID_REPLAY_END,
            "replay_end_ns must be non-negative",
            "replay_end_ns",
            diagnostics);
    }

    if (config.replay_start_ns.has_value() && config.replay_end_ns.has_value() &&
        *config.replay_start_ns > *config.replay_end_ns) {
        return make_validation_error(
            ReplayWindowDiagnosticCode::START_AFTER_END,
            "replay_start_ns must be less than or equal to replay_end_ns",
            "replay_start_ns",
            diagnostics);
    }

    if (config.instrument_filter_mode == FilterMode::Include && config.instrument_ids.empty()) {
        return make_validation_error(
            ReplayWindowDiagnosticCode::EMPTY_INCLUDE_LIST,
            "instrument_ids cannot be empty when instrument_filter_mode is Include",
            "instrument_ids",
            diagnostics);
    }

    if (config.source_filter_mode == FilterMode::Include && config.source_ids.empty()) {
        return make_validation_error(
            ReplayWindowDiagnosticCode::EMPTY_INCLUDE_LIST,
            "source_ids cannot be empty when source_filter_mode is Include",
            "source_ids",
            diagnostics);
    }

    if (config.event_type_filter_mode == FilterMode::Include && config.event_types.empty()) {
        return make_validation_error(
            ReplayWindowDiagnosticCode::EMPTY_INCLUDE_LIST,
            "event_types cannot be empty when event_type_filter_mode is Include",
            "event_types",
            diagnostics);
    }

    for (const auto et : config.event_types) {
        if (et == CanonicalEventType::Unknown) {
            return make_validation_error(
                ReplayWindowDiagnosticCode::INVALID_CANONICAL_EVENT_TYPE,
                "CanonicalEventType::Unknown is not allowed in event_types filter",
                "event_types",
                diagnostics);
        }
    }

    if (config.interval_mode == IntervalMode::FixedDuration && config.interval_duration_value == 0) {
        return make_validation_error(
            ReplayWindowDiagnosticCode::INVALID_INTERVAL_DURATION,
            "interval_duration_value must be greater than 0 when interval_mode is FixedDuration",
            "interval_duration_value",
            diagnostics);
    }

    if (config.interval_mode == IntervalMode::CustomWindows) {
        if (config.custom_windows.empty()) {
            return make_validation_error(
                ReplayWindowDiagnosticCode::EMPTY_REPLAY_WINDOW,
                "custom_windows cannot be empty when interval_mode is CustomWindows",
                "custom_windows",
                diagnostics);
        }

        for (const auto& w : config.custom_windows) {
            if (w.start_ns < 0) {
                return make_validation_error(
                    ReplayWindowDiagnosticCode::INVALID_REPLAY_START,
                    "Custom window start_ns must be non-negative",
                    "custom_windows",
                    diagnostics);
            }
            if (w.end_ns < 0) {
                return make_validation_error(
                    ReplayWindowDiagnosticCode::INVALID_REPLAY_END,
                    "Custom window end_ns must be non-negative",
                    "custom_windows",
                    diagnostics);
            }
            if (w.start_ns > w.end_ns) {
                return make_validation_error(
                    ReplayWindowDiagnosticCode::START_AFTER_END,
                    "Custom window start_ns must be less than or equal to end_ns",
                    "custom_windows",
                    diagnostics);
            }
        }

        std::vector<TimeWindow> sorted = config.custom_windows;
        std::sort(sorted.begin(), sorted.end(), [](const TimeWindow& a, const TimeWindow& b) {
            if (a.start_ns != b.start_ns) return a.start_ns < b.start_ns;
            return a.end_ns < b.end_ns;
        });

        for (std::size_t i = 1; i < sorted.size(); ++i) {
            if (windows_equal(sorted[i - 1], sorted[i])) {
                return make_validation_error(
                    ReplayWindowDiagnosticCode::DUPLICATE_CUSTOM_WINDOW,
                    "Duplicate custom window detected",
                    "custom_windows",
                    diagnostics);
            }
            if (windows_overlap(sorted[i - 1], sorted[i])) {
                return make_validation_error(
                    ReplayWindowDiagnosticCode::OVERLAPPING_CUSTOM_WINDOWS,
                    "Overlapping custom windows detected",
                    "custom_windows",
                    diagnostics);
            }
        }
    }

    return Result<void>::success();
}

} // namespace lob::replay::window
