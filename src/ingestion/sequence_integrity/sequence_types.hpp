#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::sequence_integrity {

enum class SequenceNumericType {
    Uint32,
    Uint64
};

inline std::string to_string(SequenceNumericType type) {
    switch (type) {
        case SequenceNumericType::Uint32: return "Uint32";
        case SequenceNumericType::Uint64: return "Uint64";
    }
    return "Unknown";
}

enum class SequenceParseStatus {
    Parsed,
    Missing,
    Malformed,
    Overflow,
    Negative,
    Fractional,
    Empty,
    SyntheticGenerated
};

inline std::string to_string(SequenceParseStatus status) {
    switch (status) {
        case SequenceParseStatus::Parsed: return "Parsed";
        case SequenceParseStatus::Missing: return "Missing";
        case SequenceParseStatus::Malformed: return "Malformed";
        case SequenceParseStatus::Overflow: return "Overflow";
        case SequenceParseStatus::Negative: return "Negative";
        case SequenceParseStatus::Fractional: return "Fractional";
        case SequenceParseStatus::Empty: return "Empty";
        case SequenceParseStatus::SyntheticGenerated: return "SyntheticGenerated";
    }
    return "Unknown";
}

struct ParsedSequence {
    std::optional<std::uint64_t> value;
    SequenceNumericType numeric_type{SequenceNumericType::Uint64};
    SequenceParseStatus status{SequenceParseStatus::Missing};
    std::string raw_value;
    std::string source_field;
    std::string error_message;

    [[nodiscard]] bool valid() const noexcept {
        return (status == SequenceParseStatus::Parsed ||
                status == SequenceParseStatus::SyntheticGenerated) &&
               value.has_value();
    }
};

struct SequenceObservation {
    std::string scope_id;
    std::string source_id;
    std::string instrument_id;
    std::uint64_t record_index{0};
    ParsedSequence parsed_sequence;
    std::optional<std::uint64_t> expected_sequence;
    std::optional<std::int64_t> exchange_timestamp_ns;
    std::optional<std::int64_t> receive_timestamp_ns;
    std::optional<std::int64_t> ingestion_timestamp_ns;
    std::string payload_fingerprint;
    std::string raw_event_type;
};

enum class DuplicateClassification {
    None,
    ExactDuplicate,
    ConflictingDuplicate,
    PotentialDuplicate
};

inline std::string to_string(DuplicateClassification classification) {
    switch (classification) {
        case DuplicateClassification::None: return "None";
        case DuplicateClassification::ExactDuplicate: return "ExactDuplicate";
        case DuplicateClassification::ConflictingDuplicate: return "ConflictingDuplicate";
        case DuplicateClassification::PotentialDuplicate: return "PotentialDuplicate";
    }
    return "Unknown";
}

enum class GapClassification {
    None,
    SingleMissing,
    BurstMissing,
    LargeGap,
    CatastrophicGap,
    Unknown
};

inline std::string to_string(GapClassification classification) {
    switch (classification) {
        case GapClassification::None: return "None";
        case GapClassification::SingleMissing: return "SingleMissing";
        case GapClassification::BurstMissing: return "BurstMissing";
        case GapClassification::LargeGap: return "LargeGap";
        case GapClassification::CatastrophicGap: return "CatastrophicGap";
        case GapClassification::Unknown: return "Unknown";
    }
    return "Unknown";
}

enum class GapStatus {
    Open,
    PartiallyRecovered,
    Recovered,
    ClosedWithoutRecovery,
    Superseded
};

inline std::string to_string(GapStatus status) {
    switch (status) {
        case GapStatus::Open: return "Open";
        case GapStatus::PartiallyRecovered: return "PartiallyRecovered";
        case GapStatus::Recovered: return "Recovered";
        case GapStatus::ClosedWithoutRecovery: return "ClosedWithoutRecovery";
        case GapStatus::Superseded: return "Superseded";
    }
    return "Unknown";
}

enum class GapSeverity {
    Info,
    Warning,
    Error,
    Critical
};

inline std::string to_string(GapSeverity severity) {
    switch (severity) {
        case GapSeverity::Info: return "Info";
        case GapSeverity::Warning: return "Warning";
        case GapSeverity::Error: return "Error";
        case GapSeverity::Critical: return "Critical";
    }
    return "Unknown";
}

struct SequenceGap {
    std::string gap_id;
    std::string scope_id;
    std::uint64_t expected_start_sequence{0};
    std::uint64_t observed_sequence{0};
    std::uint64_t missing_count{0};
    GapClassification classification{GapClassification::None};
    GapStatus status{GapStatus::Open};
    GapSeverity severity{GapSeverity::Warning};
    std::uint64_t detected_at_record_index{0};
    std::optional<std::int64_t> detected_at_timestamp_ns;
    std::optional<std::int64_t> closed_at_timestamp_ns;
    std::string notes;
};

enum class OrderingClassification {
    InOrder,
    OutOfOrder,
    LateArrival,
    Duplicate,
    GapAdvance,
    Initial,
    Invalid
};

inline std::string to_string(OrderingClassification classification) {
    switch (classification) {
        case OrderingClassification::InOrder: return "InOrder";
        case OrderingClassification::OutOfOrder: return "OutOfOrder";
        case OrderingClassification::LateArrival: return "LateArrival";
        case OrderingClassification::Duplicate: return "Duplicate";
        case OrderingClassification::GapAdvance: return "GapAdvance";
        case OrderingClassification::Initial: return "Initial";
        case OrderingClassification::Invalid: return "Invalid";
    }
    return "Unknown";
}

enum class SequenceAnomalyType {
    None,
    MissingSequence,
    MalformedSequence,
    GapDetected,
    OutOfOrder,
    ExactDuplicate,
    ConflictingDuplicate,
    PotentialDuplicate,
    WrapAround,
    ResetDetected,
    ScopeResolutionFailed,
    RecoveryFailure
};

inline std::string to_string(SequenceAnomalyType type) {
    switch (type) {
        case SequenceAnomalyType::None: return "None";
        case SequenceAnomalyType::MissingSequence: return "MissingSequence";
        case SequenceAnomalyType::MalformedSequence: return "MalformedSequence";
        case SequenceAnomalyType::GapDetected: return "GapDetected";
        case SequenceAnomalyType::OutOfOrder: return "OutOfOrder";
        case SequenceAnomalyType::ExactDuplicate: return "ExactDuplicate";
        case SequenceAnomalyType::ConflictingDuplicate: return "ConflictingDuplicate";
        case SequenceAnomalyType::PotentialDuplicate: return "PotentialDuplicate";
        case SequenceAnomalyType::WrapAround: return "WrapAround";
        case SequenceAnomalyType::ResetDetected: return "ResetDetected";
        case SequenceAnomalyType::ScopeResolutionFailed: return "ScopeResolutionFailed";
        case SequenceAnomalyType::RecoveryFailure: return "RecoveryFailure";
    }
    return "Unknown";
}

struct SequenceAnomaly {
    std::string anomaly_id;
    std::string code;
    SequenceAnomalyType type{SequenceAnomalyType::None};
    GapSeverity severity{GapSeverity::Warning};
    std::string scope_id;
    std::uint64_t record_index{0};
    std::optional<std::uint64_t> observed_sequence;
    std::optional<std::uint64_t> expected_sequence;
    std::string message;
    std::optional<std::int64_t> timestamp_ns;
};

enum class ContinuityState {
    Uninitialized,
    Continuous,
    GapDetected,
    OutOfOrder,
    DuplicateDetected,
    Recovering,
    Resynchronized,
    Unknown,
    Invalid
};

inline std::string to_string(ContinuityState state) {
    switch (state) {
        case ContinuityState::Uninitialized: return "Uninitialized";
        case ContinuityState::Continuous: return "Continuous";
        case ContinuityState::GapDetected: return "GapDetected";
        case ContinuityState::OutOfOrder: return "OutOfOrder";
        case ContinuityState::DuplicateDetected: return "DuplicateDetected";
        case ContinuityState::Recovering: return "Recovering";
        case ContinuityState::Resynchronized: return "Resynchronized";
        case ContinuityState::Unknown: return "Unknown";
        case ContinuityState::Invalid: return "Invalid";
    }
    return "Unknown";
}

enum class RecoveryMarkerType {
    SnapshotStart,
    SnapshotEnd,
    SnapshotBoundary,
    ReplayStart,
    ReplayEnd,
    GapFillStart,
    GapFillEnd,
    StreamReset,
    SequenceReset,
    SessionStart,
    SessionEnd,
    ResyncComplete,
    ManualIntervention
};

inline std::string to_string(RecoveryMarkerType type) {
    switch (type) {
        case RecoveryMarkerType::SnapshotStart: return "SnapshotStart";
        case RecoveryMarkerType::SnapshotEnd: return "SnapshotEnd";
        case RecoveryMarkerType::SnapshotBoundary: return "SnapshotBoundary";
        case RecoveryMarkerType::ReplayStart: return "ReplayStart";
        case RecoveryMarkerType::ReplayEnd: return "ReplayEnd";
        case RecoveryMarkerType::GapFillStart: return "GapFillStart";
        case RecoveryMarkerType::GapFillEnd: return "GapFillEnd";
        case RecoveryMarkerType::StreamReset: return "StreamReset";
        case RecoveryMarkerType::SequenceReset: return "SequenceReset";
        case RecoveryMarkerType::SessionStart: return "SessionStart";
        case RecoveryMarkerType::SessionEnd: return "SessionEnd";
        case RecoveryMarkerType::ResyncComplete: return "ResyncComplete";
        case RecoveryMarkerType::ManualIntervention: return "ManualIntervention";
    }
    return "Unknown";
}

enum class RecoveryStatus {
    NotStarted,
    InProgress,
    Succeeded,
    Partial,
    Failed,
    Aborted,
    TimedOut
};

inline std::string to_string(RecoveryStatus status) {
    switch (status) {
        case RecoveryStatus::NotStarted: return "NotStarted";
        case RecoveryStatus::InProgress: return "InProgress";
        case RecoveryStatus::Succeeded: return "Succeeded";
        case RecoveryStatus::Partial: return "Partial";
        case RecoveryStatus::Failed: return "Failed";
        case RecoveryStatus::Aborted: return "Aborted";
        case RecoveryStatus::TimedOut: return "TimedOut";
    }
    return "Unknown";
}

struct RecoveryMarker {
    std::string marker_id;
    std::string scope_id;
    RecoveryMarkerType type{RecoveryMarkerType::ResyncComplete};
    RecoveryStatus status{RecoveryStatus::NotStarted};
    std::optional<std::uint64_t> sequence_number;
    std::optional<std::uint64_t> start_sequence;
    std::optional<std::uint64_t> end_sequence;
    std::uint64_t record_index{0};
    std::optional<std::int64_t> timestamp_ns;
    std::string reason;
    std::string source_id;
};

enum class IntervalStatus {
    Open,
    PartiallyRecovered,
    Recovered,
    Unresolved,
    ClosedWithoutRecovery
};

inline std::string to_string(IntervalStatus status) {
    switch (status) {
        case IntervalStatus::Open: return "Open";
        case IntervalStatus::PartiallyRecovered: return "PartiallyRecovered";
        case IntervalStatus::Recovered: return "Recovered";
        case IntervalStatus::Unresolved: return "Unresolved";
        case IntervalStatus::ClosedWithoutRecovery: return "ClosedWithoutRecovery";
    }
    return "Unknown";
}

struct IncompleteEventInterval {
    std::string interval_id;
    std::string scope_id;
    std::uint64_t start_sequence{0};
    std::uint64_t end_sequence{0};
    std::uint64_t missing_count{0};
    std::uint64_t recovered_count{0};
    IntervalStatus status{IntervalStatus::Open};
    std::optional<std::int64_t> opened_at_timestamp_ns;
    std::optional<std::int64_t> closed_at_timestamp_ns;
    std::string related_gap_id;
    std::string notes;
};

enum class SequenceDisposition {
    Accept,
    AcceptAndFlag,
    Quarantine,
    Exclude
};

inline std::string to_string(SequenceDisposition disposition) {
    switch (disposition) {
        case SequenceDisposition::Accept: return "Accept";
        case SequenceDisposition::AcceptAndFlag: return "AcceptAndFlag";
        case SequenceDisposition::Quarantine: return "Quarantine";
        case SequenceDisposition::Exclude: return "Exclude";
    }
    return "Unknown";
}

} // namespace lob::ingestion::sequence_integrity
