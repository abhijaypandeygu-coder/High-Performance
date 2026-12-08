#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"

namespace lob::replay::ordering {

enum class OrderingMode {
    SequenceFirst,
    TimestampFirst,
    Composite
};

enum class TimestampField {
    Exchange,
    Receive,
    Ingestion
};

enum class SequenceScopeMode {
    PerSource,
    PerSourceInstrument,
    PerSourceSession,
    PerInstrumentSession,
    UpstreamScopeId
};

enum class TieBreakerType {
    SourcePriority,
    SourceId,
    SourceSequence,
    SessionId,
    InstrumentId,
    SourceRecordId,
    StableInputOrdinal
};

enum class MissingFieldPolicy {
    Reject,
    Unresolved,
    Fallback,
    WarnAndContinue,
    FailFast
};

enum class UnknownSourcePolicy {
    Reject,
    Unresolved,
    AssignDefaultPriority,
    FailFast
};

enum class DiagnosticSeverity {
    Info,
    Warning,
    Error,
    Fatal
};

enum class OrderingDiagnosticCode {
    TIMESTAMP_REGRESSION,
    SEQUENCE_REGRESSION,
    DUPLICATE_SEQUENCE,
    DUPLICATE_ORDERING_KEY,
    MISSING_PRIMARY_TIMESTAMP,
    MISSING_SEQUENCE_NUMBER,
    UNKNOWN_SOURCE,
    UNRESOLVED_TIE,
    INVALID_SOURCE_PRIORITY,
    CROSS_SOURCE_SEQUENCE_CONFLICT
};

[[nodiscard]] inline std::string to_string(OrderingMode mode) {
    switch (mode) {
        case OrderingMode::SequenceFirst: return "SequenceFirst";
        case OrderingMode::TimestampFirst: return "TimestampFirst";
        case OrderingMode::Composite: return "Composite";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(TimestampField field) {
    switch (field) {
        case TimestampField::Exchange: return "Exchange";
        case TimestampField::Receive: return "Receive";
        case TimestampField::Ingestion: return "Ingestion";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(SequenceScopeMode mode) {
    switch (mode) {
        case SequenceScopeMode::PerSource: return "PerSource";
        case SequenceScopeMode::PerSourceInstrument: return "PerSourceInstrument";
        case SequenceScopeMode::PerSourceSession: return "PerSourceSession";
        case SequenceScopeMode::PerInstrumentSession: return "PerInstrumentSession";
        case SequenceScopeMode::UpstreamScopeId: return "UpstreamScopeId";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(TieBreakerType tb) {
    switch (tb) {
        case TieBreakerType::SourcePriority: return "SourcePriority";
        case TieBreakerType::SourceId: return "SourceId";
        case TieBreakerType::SourceSequence: return "SourceSequence";
        case TieBreakerType::SessionId: return "SessionId";
        case TieBreakerType::InstrumentId: return "InstrumentId";
        case TieBreakerType::SourceRecordId: return "SourceRecordId";
        case TieBreakerType::StableInputOrdinal: return "StableInputOrdinal";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(MissingFieldPolicy policy) {
    switch (policy) {
        case MissingFieldPolicy::Reject: return "Reject";
        case MissingFieldPolicy::Unresolved: return "Unresolved";
        case MissingFieldPolicy::Fallback: return "Fallback";
        case MissingFieldPolicy::WarnAndContinue: return "WarnAndContinue";
        case MissingFieldPolicy::FailFast: return "FailFast";
    }
    return "Unknown";
}

[[nodiscard]] inline std::string to_string(UnknownSourcePolicy policy) {
    switch (policy) {
        case UnknownSourcePolicy::Reject: return "Reject";
        case UnknownSourcePolicy::Unresolved: return "Unresolved";
        case UnknownSourcePolicy::AssignDefaultPriority: return "AssignDefaultPriority";
        case UnknownSourcePolicy::FailFast: return "FailFast";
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

[[nodiscard]] inline std::string to_string(OrderingDiagnosticCode code) {
    switch (code) {
        case OrderingDiagnosticCode::TIMESTAMP_REGRESSION: return "TIMESTAMP_REGRESSION";
        case OrderingDiagnosticCode::SEQUENCE_REGRESSION: return "SEQUENCE_REGRESSION";
        case OrderingDiagnosticCode::DUPLICATE_SEQUENCE: return "DUPLICATE_SEQUENCE";
        case OrderingDiagnosticCode::DUPLICATE_ORDERING_KEY: return "DUPLICATE_ORDERING_KEY";
        case OrderingDiagnosticCode::MISSING_PRIMARY_TIMESTAMP: return "MISSING_PRIMARY_TIMESTAMP";
        case OrderingDiagnosticCode::MISSING_SEQUENCE_NUMBER: return "MISSING_SEQUENCE_NUMBER";
        case OrderingDiagnosticCode::UNKNOWN_SOURCE: return "UNKNOWN_SOURCE";
        case OrderingDiagnosticCode::UNRESOLVED_TIE: return "UNRESOLVED_TIE";
        case OrderingDiagnosticCode::INVALID_SOURCE_PRIORITY: return "INVALID_SOURCE_PRIORITY";
        case OrderingDiagnosticCode::CROSS_SOURCE_SEQUENCE_CONFLICT: return "CROSS_SOURCE_SEQUENCE_CONFLICT";
    }
    return "UNKNOWN";
}

struct OrderingDecision {
    std::uint64_t input_ordinal{0};
    std::uint64_t output_ordinal{0};
    std::string event_id;
    std::string source_id;
    std::string instrument_id;
    std::optional<std::int64_t> selected_timestamp_ns;
    std::optional<TimestampField> selected_timestamp_field;
    std::optional<std::uint64_t> sequence_number;
    std::string sequence_scope;
    std::int32_t source_priority{0};
    std::string tie_break_reason;
    bool accepted{true};
    bool unresolved{false};
};

struct OrderingDiagnostic {
    OrderingDiagnosticCode code{OrderingDiagnosticCode::UNKNOWN_SOURCE};
    DiagnosticSeverity severity{DiagnosticSeverity::Warning};
    std::string message;
    std::optional<std::uint64_t> input_ordinal;
    std::string event_id;
    std::string source_id;
    std::string instrument_id;
    std::string scope_id;
};

struct OrderingSummary {
    std::uint64_t total_input_events{0};
    std::uint64_t ordered_events{0};
    std::uint64_t rejected_events{0};
    std::uint64_t unresolved_events{0};
    std::uint64_t tie_breaks_applied{0};
    std::uint64_t warning_count{0};
    std::uint64_t error_count{0};
    std::uint64_t fatal_count{0};
    std::map<std::string, std::uint64_t> diagnostics_by_code;
    std::string configuration_fingerprint;
};

struct OrderingResult {
    bool ok{true};
    std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> ordered_events;
    std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> rejected_events;
    std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent> unresolved_events;
    std::vector<OrderingDecision> decisions;
    std::vector<OrderingDiagnostic> diagnostics;
    OrderingSummary summary;
};

} // namespace lob::replay::ordering
