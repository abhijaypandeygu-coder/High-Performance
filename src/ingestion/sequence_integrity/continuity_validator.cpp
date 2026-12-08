#include "ingestion/sequence_integrity/continuity_validator.hpp"

#include <algorithm>

namespace lob::ingestion::sequence_integrity {

ContinuityTransitionResult ContinuityValidator::apply_transition(
    ContinuitySummary& summary,
    ContinuityState next_state,
    std::uint64_t record_index,
    std::string reason) {
    ContinuityTransitionResult result;
    result.previous_state = summary.current_state;
    result.new_state = next_state;
    result.transitioned = (summary.current_state != next_state);
    result.reason = std::move(reason);

    if (result.transitioned) {
        summary.previous_state = summary.current_state;
        summary.current_state = next_state;
        ++summary.state_transitions;
        summary.last_transition_record_index = record_index;
    }
    return result;
}

ContinuityTransitionResult ContinuityValidator::on_event(
    const SequenceScopeKey& scope,
    const ParsedSequence& parsed_sequence,
    OrderingClassification ordering,
    DuplicateClassification duplicate,
    bool gap_detected,
    std::uint64_t record_index) {
    auto& summary = summaries_[scope];
    if (summary.scope_id.empty()) {
        summary.scope_id = scope.canonical_id();
    }

    ++summary.total_events;

    if (!parsed_sequence.valid()) {
        ++summary.invalid_events;
        return apply_transition(
            summary,
            ContinuityState::Invalid,
            record_index,
            "Invalid or missing sequence number: " + to_string(parsed_sequence.status));
    }

    const std::uint64_t seq = *parsed_sequence.value;
    if (!summary.first_sequence.has_value()) {
        summary.first_sequence = seq;
    }
    summary.last_sequence = seq;

    if (duplicate != DuplicateClassification::None) {
        ++summary.duplicate_events;
        if (summary.current_state == ContinuityState::GapDetected ||
            summary.current_state == ContinuityState::Recovering) {
            // Preserve gap/recovery state while recording duplicate count.
            return apply_transition(
                summary,
                summary.current_state,
                record_index,
                "Duplicate observed while in " + to_string(summary.current_state));
        }
        return apply_transition(
            summary,
            ContinuityState::DuplicateDetected,
            record_index,
            "Duplicate detected: " + to_string(duplicate));
    }

    if (gap_detected || ordering == OrderingClassification::GapAdvance) {
        ++summary.gap_events;
        return apply_transition(
            summary,
            ContinuityState::GapDetected,
            record_index,
            "Sequence gap detected");
    }

    if (ordering == OrderingClassification::OutOfOrder ||
        ordering == OrderingClassification::LateArrival) {
        ++summary.out_of_order_events;
        if (summary.current_state == ContinuityState::GapDetected ||
            summary.current_state == ContinuityState::Recovering) {
            return apply_transition(
                summary,
                summary.current_state,
                record_index,
                "Out-of-order event observed while in " + to_string(summary.current_state));
        }
        return apply_transition(
            summary,
            ContinuityState::OutOfOrder,
            record_index,
            "Out-of-order event: " + to_string(ordering));
    }

    // In-order or initial event.
    ++summary.in_order_events;

    switch (summary.current_state) {
        case ContinuityState::Uninitialized:
            return apply_transition(
                summary,
                ContinuityState::Continuous,
                record_index,
                "Initial valid sequence established continuity");

        case ContinuityState::Resynchronized:
            return apply_transition(
                summary,
                ContinuityState::Continuous,
                record_index,
                "Post-resynchronization in-order event restored continuity");

        case ContinuityState::OutOfOrder:
        case ContinuityState::DuplicateDetected:
            return apply_transition(
                summary,
                ContinuityState::Continuous,
                record_index,
                "In-order event resumed continuous stream");

        case ContinuityState::GapDetected:
        case ContinuityState::Recovering:
            // Do not silently clear a gap without an explicit recovery marker.
            return apply_transition(
                summary,
                summary.current_state,
                record_index,
                "In-order event observed while awaiting recovery completion");

        case ContinuityState::Continuous:
            return apply_transition(
                summary,
                ContinuityState::Continuous,
                record_index,
                "Continuous stream maintained");

        case ContinuityState::Invalid:
        case ContinuityState::Unknown:
            return apply_transition(
                summary,
                summary.current_state,
                record_index,
                "Awaiting explicit resynchronization from " + to_string(summary.current_state));
    }

    return apply_transition(
        summary,
        ContinuityState::Unknown,
        record_index,
        "Unhandled continuity state");
}

ContinuityTransitionResult ContinuityValidator::on_recovery_marker(
    const SequenceScopeKey& scope,
    const RecoveryMarker& marker) {
    auto& summary = summaries_[scope];
    if (summary.scope_id.empty()) {
        summary.scope_id = scope.canonical_id();
    }

    ++summary.recovery_transitions;

    if (marker.status == RecoveryStatus::Failed ||
        marker.status == RecoveryStatus::Aborted ||
        marker.status == RecoveryStatus::TimedOut) {
        return apply_transition(
            summary,
            ContinuityState::Unknown,
            marker.record_index,
            "Recovery " + to_string(marker.status) + " via " + to_string(marker.type));
    }

    switch (marker.type) {
        case RecoveryMarkerType::SnapshotStart:
        case RecoveryMarkerType::ReplayStart:
        case RecoveryMarkerType::GapFillStart:
            return apply_transition(
                summary,
                ContinuityState::Recovering,
                marker.record_index,
                "Recovery started: " + to_string(marker.type));

        case RecoveryMarkerType::SnapshotEnd:
        case RecoveryMarkerType::SnapshotBoundary:
        case RecoveryMarkerType::ReplayEnd:
        case RecoveryMarkerType::GapFillEnd:
        case RecoveryMarkerType::ResyncComplete:
            if (marker.status == RecoveryStatus::Succeeded) {
                return apply_transition(
                    summary,
                    ContinuityState::Resynchronized,
                    marker.record_index,
                    "Recovery succeeded: " + to_string(marker.type));
            }
            return apply_transition(
                summary,
                ContinuityState::Recovering,
                marker.record_index,
                "Recovery marker observed with status " + to_string(marker.status));

        case RecoveryMarkerType::StreamReset:
        case RecoveryMarkerType::SequenceReset:
        case RecoveryMarkerType::SessionStart:
            return apply_transition(
                summary,
                ContinuityState::Resynchronized,
                marker.record_index,
                "Stream/session reset resynchronized baseline: " + to_string(marker.type));

        case RecoveryMarkerType::SessionEnd:
            return apply_transition(
                summary,
                ContinuityState::Uninitialized,
                marker.record_index,
                "Session ended; continuity reset to Uninitialized");

        case RecoveryMarkerType::ManualIntervention:
            if (marker.status == RecoveryStatus::Succeeded) {
                return apply_transition(
                    summary,
                    ContinuityState::Resynchronized,
                    marker.record_index,
                    "Manual intervention resynchronized scope");
            }
            return apply_transition(
                summary,
                ContinuityState::Recovering,
                marker.record_index,
                "Manual intervention in progress");
    }

    return apply_transition(
        summary,
        ContinuityState::Unknown,
        marker.record_index,
        "Unknown recovery marker type");
}

ContinuityState ContinuityValidator::state(const SequenceScopeKey& scope) const noexcept {
    auto it = summaries_.find(scope);
    if (it == summaries_.end()) {
        return ContinuityState::Uninitialized;
    }
    return it->second.current_state;
}

std::optional<ContinuitySummary> ContinuityValidator::summary(
    const SequenceScopeKey& scope) const {
    auto it = summaries_.find(scope);
    if (it == summaries_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<ContinuitySummary> ContinuityValidator::all_summaries() const {
    std::vector<ContinuitySummary> out;
    out.reserve(summaries_.size());
    for (const auto& [key, s] : summaries_) {
        out.push_back(s);
    }
    std::sort(out.begin(), out.end(), [](const ContinuitySummary& a, const ContinuitySummary& b) {
        return a.scope_id < b.scope_id;
    });
    return out;
}

void ContinuityValidator::reset_scope(const SequenceScopeKey& scope) {
    summaries_.erase(scope);
}

void ContinuityValidator::reset_all() {
    summaries_.clear();
}

} // namespace lob::ingestion::sequence_integrity
