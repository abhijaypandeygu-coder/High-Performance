#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::window {

enum class TimestampField {
    Exchange,
    Receive,
    Ingestion
};

enum class FilterMode {
    All,
    Include,
    Exclude
};

enum class UnknownIdentifierPolicy {
    RejectConfiguration,
    ExcludeAndReport,
    Ignore
};

enum class MissingTimestampPolicy {
    RejectConfiguration,
    ExcludeAndReport,
    Unresolved,
    FailSelection
};

enum class IntervalMode {
    ExplicitRange,
    FixedDuration,
    CustomWindows,
    DatasetRange
};

enum class DurationUnit {
    Nanoseconds,
    Microseconds,
    Milliseconds,
    Seconds,
    Minutes,
    Hours,
    Days
};

enum class DiagnosticSeverity {
    Info,
    Warning,
    Error,
    Fatal
};

enum class ReplayWindowDiagnosticCode {
    INVALID_REPLAY_START,
    INVALID_REPLAY_END,
    START_AFTER_END,
    EMPTY_INCLUDE_LIST,
    OVERLAPPING_CUSTOM_WINDOWS,
    DUPLICATE_CUSTOM_WINDOW,
    INVALID_INTERVAL_DURATION,
    INVALID_CANONICAL_EVENT_TYPE,
    UNKNOWN_INSTRUMENT_ID,
    UNKNOWN_SOURCE_ID,
    MISSING_TIMESTAMP,
    UNORDERED_INPUT_DETECTED,
    OUT_OF_WINDOW_EVENT,
    EMPTY_REPLAY_WINDOW,
    ZERO_SELECTED_EVENTS,
    INTERVAL_BOUNDARY_AMBIGUITY,
    CONFIGURATION_LOAD_FAILED,
    DATASET_RANGE_UNAVAILABLE
};

[[nodiscard]] inline std::string to_string(TimestampField field) {
    switch (field) {
        case TimestampField::Exchange: return "Exchange";
        case TimestampField::Receive: return "Receive";
        case TimestampField::Ingestion: return "Ingestion";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(FilterMode mode) {
    switch (mode) {
        case FilterMode::All: return "All";
        case FilterMode::Include: return "Include";
        case FilterMode::Exclude: return "Exclude";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(UnknownIdentifierPolicy policy) {
    switch (policy) {
        case UnknownIdentifierPolicy::RejectConfiguration: return "RejectConfiguration";
        case UnknownIdentifierPolicy::ExcludeAndReport: return "ExcludeAndReport";
        case UnknownIdentifierPolicy::Ignore: return "Ignore";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(MissingTimestampPolicy policy) {
    switch (policy) {
        case MissingTimestampPolicy::RejectConfiguration: return "RejectConfiguration";
        case MissingTimestampPolicy::ExcludeAndReport: return "ExcludeAndReport";
        case MissingTimestampPolicy::Unresolved: return "Unresolved";
        case MissingTimestampPolicy::FailSelection: return "FailSelection";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(IntervalMode mode) {
    switch (mode) {
        case IntervalMode::ExplicitRange: return "ExplicitRange";
        case IntervalMode::FixedDuration: return "FixedDuration";
        case IntervalMode::CustomWindows: return "CustomWindows";
        case IntervalMode::DatasetRange: return "DatasetRange";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(DurationUnit unit) {
    switch (unit) {
        case DurationUnit::Nanoseconds: return "Nanoseconds";
        case DurationUnit::Microseconds: return "Microseconds";
        case DurationUnit::Milliseconds: return "Milliseconds";
        case DurationUnit::Seconds: return "Seconds";
        case DurationUnit::Minutes: return "Minutes";
        case DurationUnit::Hours: return "Hours";
        case DurationUnit::Days: return "Days";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(DiagnosticSeverity severity) {
    switch (severity) {
        case DiagnosticSeverity::Info: return "Info";
        case DiagnosticSeverity::Warning: return "Warning";
        case DiagnosticSeverity::Error: return "Error";
        case DiagnosticSeverity::Fatal: return "Fatal";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(ReplayWindowDiagnosticCode code) {
    switch (code) {
        case ReplayWindowDiagnosticCode::INVALID_REPLAY_START: return "INVALID_REPLAY_START";
        case ReplayWindowDiagnosticCode::INVALID_REPLAY_END: return "INVALID_REPLAY_END";
        case ReplayWindowDiagnosticCode::START_AFTER_END: return "START_AFTER_END";
        case ReplayWindowDiagnosticCode::EMPTY_INCLUDE_LIST: return "EMPTY_INCLUDE_LIST";
        case ReplayWindowDiagnosticCode::OVERLAPPING_CUSTOM_WINDOWS: return "OVERLAPPING_CUSTOM_WINDOWS";
        case ReplayWindowDiagnosticCode::DUPLICATE_CUSTOM_WINDOW: return "DUPLICATE_CUSTOM_WINDOW";
        case ReplayWindowDiagnosticCode::INVALID_INTERVAL_DURATION: return "INVALID_INTERVAL_DURATION";
        case ReplayWindowDiagnosticCode::INVALID_CANONICAL_EVENT_TYPE: return "INVALID_CANONICAL_EVENT_TYPE";
        case ReplayWindowDiagnosticCode::UNKNOWN_INSTRUMENT_ID: return "UNKNOWN_INSTRUMENT_ID";
        case ReplayWindowDiagnosticCode::UNKNOWN_SOURCE_ID: return "UNKNOWN_SOURCE_ID";
        case ReplayWindowDiagnosticCode::MISSING_TIMESTAMP: return "MISSING_TIMESTAMP";
        case ReplayWindowDiagnosticCode::UNORDERED_INPUT_DETECTED: return "UNORDERED_INPUT_DETECTED";
        case ReplayWindowDiagnosticCode::OUT_OF_WINDOW_EVENT: return "OUT_OF_WINDOW_EVENT";
        case ReplayWindowDiagnosticCode::EMPTY_REPLAY_WINDOW: return "EMPTY_REPLAY_WINDOW";
        case ReplayWindowDiagnosticCode::ZERO_SELECTED_EVENTS: return "ZERO_SELECTED_EVENTS";
        case ReplayWindowDiagnosticCode::INTERVAL_BOUNDARY_AMBIGUITY: return "INTERVAL_BOUNDARY_AMBIGUITY";
        case ReplayWindowDiagnosticCode::CONFIGURATION_LOAD_FAILED: return "CONFIGURATION_LOAD_FAILED";
        case ReplayWindowDiagnosticCode::DATASET_RANGE_UNAVAILABLE: return "DATASET_RANGE_UNAVAILABLE";
    }
    return "UNKNOWN";
}

struct TimeWindow {
    std::int64_t start_ns{0};
    std::int64_t end_ns{0};
    bool inclusive_start{true};
    bool inclusive_end{true};
    std::string label;
};

struct ReplayInterval {
    std::uint64_t index{0};
    std::int64_t start_ns{0};
    std::int64_t end_ns{0};
    bool inclusive_start{true};
    bool inclusive_end{true};
    std::string label;
    std::uint64_t event_count{0};
    std::vector<std::size_t> event_indices;
};

struct ReplayWindowDiagnostic {
    ReplayWindowDiagnosticCode code{ReplayWindowDiagnosticCode::CONFIGURATION_LOAD_FAILED};
    DiagnosticSeverity severity{DiagnosticSeverity::Error};
    std::string message;
    std::optional<std::uint64_t> event_index;
    std::string event_id;
    std::string source_id;
    std::string instrument_id;
    std::string field_name;
};

struct SelectedEventMeta {
    std::size_t input_index{0};
    std::size_t output_index{0};
    std::string event_id;
    std::string source_id;
    std::string instrument_id;
    lob::ingestion::event_normalization::CanonicalEventType event_type{
        lob::ingestion::event_normalization::CanonicalEventType::Unknown};
    std::int64_t timestamp_ns{0};
    TimestampField timestamp_field{TimestampField::Exchange};
    std::optional<std::uint64_t> interval_index;
};

struct ReplayWindowSummary {
    std::uint64_t total_input_events{0};
    std::uint64_t selected_events{0};
    std::uint64_t excluded_events{0};
    std::uint64_t unresolved_events{0};
    std::uint64_t interval_count{0};
    std::optional<std::int64_t> effective_start_ns;
    std::optional<std::int64_t> effective_end_ns;
    std::uint64_t info_count{0};
    std::uint64_t warning_count{0};
    std::uint64_t error_count{0};
    std::uint64_t fatal_count{0};
    std::map<std::string, std::uint64_t> diagnostics_by_code;
    std::string configuration_fingerprint;
};

struct ReplayWindowResult {
    bool ok{true};
    std::vector<std::size_t> selected_indices;
    lob::replay::ordering::OrderingResult filtered_ordering_result;
    std::vector<SelectedEventMeta> selected_metadata;
    std::vector<ReplayInterval> intervals;
    std::uint64_t total_input_events{0};
    std::uint64_t selected_events_count{0};
    std::uint64_t excluded_events_count{0};
    std::uint64_t unresolved_events_count{0};
    std::vector<ReplayWindowDiagnostic> diagnostics;
    ReplayWindowSummary summary;
    std::string configuration_fingerprint;
};

} // namespace lob::replay::window
