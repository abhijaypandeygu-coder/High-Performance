#include "ingestion/sequence_integrity/recovery_marker_manager.hpp"

#include <algorithm>

namespace lob::ingestion::sequence_integrity {

RecoveryMarkerManager::RecoveryMarkerManager(RecoveryManagerConfig config)
    : config_(std::move(config)) {}

void RecoveryMarkerManager::register_gap(const SequenceScopeKey& scope, const SequenceGap& gap) {
    const std::string scope_id = scope.canonical_id();
    SequenceGap stored = gap;
    if (stored.scope_id.empty()) {
        stored.scope_id = scope_id;
    }

    auto& state = scope_states_[scope_id];
    if (gaps_by_id_.find(stored.gap_id) == gaps_by_id_.end()) {
        state.gap_ids.push_back(stored.gap_id);
    }
    gaps_by_id_[stored.gap_id] = std::move(stored);
}

bool RecoveryMarkerManager::is_start_marker(RecoveryMarkerType type) noexcept {
    switch (type) {
        case RecoveryMarkerType::SnapshotStart:
        case RecoveryMarkerType::ReplayStart:
        case RecoveryMarkerType::GapFillStart:
            return true;
        default:
            return false;
    }
}

bool RecoveryMarkerManager::is_completion_marker(RecoveryMarkerType type) noexcept {
    switch (type) {
        case RecoveryMarkerType::SnapshotEnd:
        case RecoveryMarkerType::SnapshotBoundary:
        case RecoveryMarkerType::ReplayEnd:
        case RecoveryMarkerType::GapFillEnd:
        case RecoveryMarkerType::StreamReset:
        case RecoveryMarkerType::SequenceReset:
        case RecoveryMarkerType::SessionStart:
        case RecoveryMarkerType::ResyncComplete:
        case RecoveryMarkerType::ManualIntervention:
            return true;
        default:
            return false;
    }
}

bool RecoveryMarkerManager::is_reset_or_boundary_marker(RecoveryMarkerType type) noexcept {
    switch (type) {
        case RecoveryMarkerType::SnapshotBoundary:
        case RecoveryMarkerType::StreamReset:
        case RecoveryMarkerType::SequenceReset:
        case RecoveryMarkerType::SessionStart:
        case RecoveryMarkerType::SessionEnd:
            return true;
        default:
            return false;
    }
}

bool RecoveryMarkerManager::gap_covered_by_reconciliation(
    const SequenceGap& gap,
    const RecoveryMarker& marker,
    const RecoveryVerificationContext& context,
    bool& partial_overlap) const noexcept {
    partial_overlap = false;

    std::optional<std::uint64_t> rec_start = context.reconciled_start_sequence;
    std::optional<std::uint64_t> rec_end = context.reconciled_end_sequence;
    if (!rec_start.has_value()) {
        rec_start = marker.start_sequence;
    }
    if (!rec_end.has_value()) {
        rec_end = marker.end_sequence;
    }

    if (rec_start.has_value() && rec_end.has_value()) {
        if (*rec_end < *rec_start) {
            return false;
        }
        const std::uint64_t gap_start = gap.expected_start_sequence;
        const std::uint64_t gap_end =
            gap.observed_sequence > gap_start ? (gap.observed_sequence - 1) : gap_start;

        if (*rec_start <= gap_start && *rec_end >= gap_end) {
            return true;
        }
        if (*rec_start <= gap_end && *rec_end >= gap_start) {
            partial_overlap = true;
            return false;
        }
        return false;
    }

    return context.missing_sequences_reconciled;
}

bool RecoveryMarkerManager::gap_covered_by_snapshot(
    const SequenceGap& gap,
    const RecoveryMarker& marker,
    const RecoveryVerificationContext& context) const noexcept {
    if (!context.snapshot_boundary_verified) {
        return false;
    }
    std::optional<std::uint64_t> snap_seq = context.verified_snapshot_sequence;
    if (!snap_seq.has_value()) {
        snap_seq = marker.sequence_number;
    }
    if (!snap_seq.has_value()) {
        snap_seq = marker.end_sequence;
    }
    if (!snap_seq.has_value()) {
        return true;
    }
    return *snap_seq >= gap.observed_sequence;
}

std::string RecoveryMarkerManager::next_marker_id() {
    ++marker_counter_;
    return "rec-" + std::to_string(marker_counter_);
}

void RecoveryMarkerManager::append_audit_entry(RecoveryAuditEntry entry) {
    ++audit_counter_;
    entry.audit_index = audit_counter_;
    if (config_.max_audit_history > 0 && audit_history_.size() >= config_.max_audit_history) {
        audit_history_.erase(audit_history_.begin());
    }
    audit_history_.push_back(std::move(entry));
}

RecoveryEvaluationResult RecoveryMarkerManager::record_marker(
    const SequenceScopeKey& scope,
    RecoveryMarker marker,
    const RecoveryVerificationContext& context) {
    const std::string scope_id = scope.canonical_id();
    if (marker.marker_id.empty()) {
        marker.marker_id = next_marker_id();
    }
    if (marker.scope_id.empty()) {
        marker.scope_id = scope_id;
    }

    auto& state = scope_states_[scope_id];
    ++total_markers_recorded_;

    RecoveryEvaluationResult result;
    result.marker = marker;

    // SessionEnd is an informational boundary marker; it does not recover open gaps.
    if (marker.type == RecoveryMarkerType::SessionEnd) {
        if (marker.status == RecoveryStatus::NotStarted) {
            marker.status = state.status;
        }
        result.marker = marker;
        result.verified = context.trusted_provider_signal;
        result.verification_method = context.trusted_provider_signal
                                         ? RecoveryVerificationMethod::TrustedProviderSignal
                                         : RecoveryVerificationMethod::None;
        result.scope_status = state.status;
        result.note = "SessionEnd marker recorded";

        RecoveryAuditEntry audit;
        audit.marker = marker;
        audit.verified = result.verified;
        audit.verification_method = result.verification_method;
        audit.resulting_scope_status = result.scope_status;
        audit.verification_note = result.note;
        append_audit_entry(std::move(audit));
        return result;
    }

    // Start markers move the scope into InProgress.
    if (is_start_marker(marker.type)) {
        state.status = RecoveryStatus::InProgress;
        marker.status = RecoveryStatus::InProgress;
        result.marker = marker;
        result.verified = false;
        result.verification_method = RecoveryVerificationMethod::None;
        result.scope_status = state.status;
        result.note = "Recovery started via " + to_string(marker.type);

        RecoveryAuditEntry audit;
        audit.marker = marker;
        audit.verified = false;
        audit.verification_method = RecoveryVerificationMethod::None;
        audit.resulting_scope_status = state.status;
        audit.verification_note = result.note;
        append_audit_entry(std::move(audit));
        return result;
    }

    // Completion / reset / boundary markers.
    if (is_completion_marker(marker.type)) {
        bool has_open_gaps = false;
        bool any_full_recovery = false;
        bool any_partial_recovery = false;
        bool any_unverified_open_gap = false;
        RecoveryVerificationMethod method_used = RecoveryVerificationMethod::None;

        for (const std::string& gap_id : state.gap_ids) {
            auto it = gaps_by_id_.find(gap_id);
            if (it == gaps_by_id_.end()) {
                continue;
            }
            SequenceGap& gap = it->second;
            if (gap.status != GapStatus::Open && gap.status != GapStatus::PartiallyRecovered) {
                continue;
            }
            has_open_gaps = true;

            bool partial_overlap = false;
            const bool reconciled =
                gap_covered_by_reconciliation(gap, marker, context, partial_overlap);
            const bool snapshot_ok = gap_covered_by_snapshot(gap, marker, context);
            const bool trusted_signal = context.trusted_provider_signal;

            bool can_recover = false;
            RecoveryVerificationMethod gap_method = RecoveryVerificationMethod::None;

            if (reconciled) {
                can_recover = true;
                gap_method = RecoveryVerificationMethod::MissingSequencesReconciled;
            } else if (snapshot_ok) {
                can_recover = true;
                gap_method = RecoveryVerificationMethod::SnapshotBoundaryVerified;
            } else if (trusted_signal) {
                can_recover = true;
                gap_method = RecoveryVerificationMethod::TrustedProviderSignal;
            } else if (!config_.require_verified_recovery) {
                can_recover = true;
                gap_method = RecoveryVerificationMethod::UnverifiedPolicyBypass;
            }

            if (can_recover) {
                gap.status = GapStatus::Recovered;
                if (marker.timestamp_ns.has_value()) {
                    gap.closed_at_timestamp_ns = marker.timestamp_ns;
                }
                result.recovered_gap_ids.push_back(gap.gap_id);
                any_full_recovery = true;
                if (method_used == RecoveryVerificationMethod::None) {
                    method_used = gap_method;
                }
            } else if (partial_overlap) {
                gap.status = GapStatus::PartiallyRecovered;
                result.partially_recovered_gap_ids.push_back(gap.gap_id);
                any_partial_recovery = true;
                any_unverified_open_gap = true;
            } else {
                any_unverified_open_gap = true;
            }
        }

        if (!has_open_gaps) {
            const bool evidence_present = context.missing_sequences_reconciled ||
                                          context.snapshot_boundary_verified ||
                                          context.trusted_provider_signal;
            if (evidence_present) {
                result.verified = true;
                if (context.missing_sequences_reconciled) {
                    result.verification_method =
                        RecoveryVerificationMethod::MissingSequencesReconciled;
                } else if (context.snapshot_boundary_verified) {
                    result.verification_method =
                        RecoveryVerificationMethod::SnapshotBoundaryVerified;
                } else {
                    result.verification_method = RecoveryVerificationMethod::TrustedProviderSignal;
                }
                state.status = RecoveryStatus::Succeeded;
                marker.status = RecoveryStatus::Succeeded;
                ++total_verified_recoveries_;
                result.note = "Verified recovery marker recorded with no open gaps";
            } else if (!config_.require_verified_recovery) {
                result.verified = false;
                result.verification_method = RecoveryVerificationMethod::UnverifiedPolicyBypass;
                state.status = RecoveryStatus::Succeeded;
                marker.status = RecoveryStatus::Succeeded;
                ++total_unverified_recoveries_;
                result.note = "Recovery marker accepted without verification (policy bypass)";
            } else {
                result.verified = false;
                result.verification_method = RecoveryVerificationMethod::None;
                state.status = (state.status == RecoveryStatus::InProgress)
                                   ? RecoveryStatus::Failed
                                   : state.status;
                marker.status = RecoveryStatus::Failed;
                ++total_unverified_recoveries_;
                result.note =
                    "Recovery marker rejected: require_verified_recovery enabled and no evidence";
            }
        } else {
            if (any_full_recovery && !any_unverified_open_gap) {
                result.verified = (method_used != RecoveryVerificationMethod::UnverifiedPolicyBypass);
                result.verification_method = method_used;
                state.status = RecoveryStatus::Succeeded;
                marker.status = RecoveryStatus::Succeeded;
                if (result.verified) {
                    ++total_verified_recoveries_;
                    result.note = "All open gaps recovered with verified evidence (" +
                                  to_string(method_used) + ")";
                } else {
                    ++total_unverified_recoveries_;
                    result.note = "All open gaps recovered under unverified policy bypass";
                }
            } else if (any_full_recovery || any_partial_recovery) {
                result.verified = (method_used != RecoveryVerificationMethod::None &&
                                   method_used != RecoveryVerificationMethod::UnverifiedPolicyBypass);
                result.verification_method = method_used;
                state.status = RecoveryStatus::Partial;
                marker.status = RecoveryStatus::Partial;
                if (result.verified) {
                    ++total_verified_recoveries_;
                } else {
                    ++total_unverified_recoveries_;
                }
                result.note = "Partial recovery: some open gaps remain unverified or uncovered";
            } else {
                result.verified = false;
                result.verification_method = RecoveryVerificationMethod::None;
                state.status = RecoveryStatus::Failed;
                marker.status = RecoveryStatus::Failed;
                ++total_unverified_recoveries_;
                result.note =
                    "Unverified recovery rejected: open gaps remain Open (require_verified_recovery=true)";
            }
        }

        result.marker = marker;
        result.scope_status = state.status;

        RecoveryAuditEntry audit;
        audit.marker = marker;
        audit.verified = result.verified;
        audit.verification_method = result.verification_method;
        audit.recovered_gap_ids = result.recovered_gap_ids;
        audit.partially_recovered_gap_ids = result.partially_recovered_gap_ids;
        audit.resulting_scope_status = state.status;
        audit.verification_note = result.note;
        append_audit_entry(std::move(audit));
        return result;
    }

    // Fallback (unreachable for all 13 enum values).
    result.scope_status = state.status;
    return result;
}

RecoveryEvaluationResult RecoveryMarkerManager::mark_failed(
    const SequenceScopeKey& scope,
    std::optional<std::int64_t> timestamp_ns,
    const std::string& reason,
    const std::string& source_id) {
    const std::string scope_id = scope.canonical_id();
    auto& state = scope_states_[scope_id];
    state.status = RecoveryStatus::Failed;
    ++total_markers_recorded_;

    RecoveryMarker marker;
    marker.marker_id = next_marker_id();
    marker.scope_id = scope_id;
    marker.type = RecoveryMarkerType::ResyncComplete;
    marker.status = RecoveryStatus::Failed;
    marker.timestamp_ns = timestamp_ns;
    marker.reason = reason;
    marker.source_id = source_id;

    RecoveryEvaluationResult result;
    result.marker = marker;
    result.verified = false;
    result.verification_method = RecoveryVerificationMethod::None;
    result.scope_status = RecoveryStatus::Failed;
    result.note = reason;

    RecoveryAuditEntry audit;
    audit.marker = marker;
    audit.verified = false;
    audit.verification_method = RecoveryVerificationMethod::None;
    audit.resulting_scope_status = RecoveryStatus::Failed;
    audit.verification_note = reason;
    append_audit_entry(std::move(audit));
    return result;
}

RecoveryEvaluationResult RecoveryMarkerManager::mark_aborted(
    const SequenceScopeKey& scope,
    std::optional<std::int64_t> timestamp_ns,
    const std::string& reason,
    const std::string& source_id) {
    const std::string scope_id = scope.canonical_id();
    auto& state = scope_states_[scope_id];
    state.status = RecoveryStatus::Aborted;
    ++total_markers_recorded_;

    RecoveryMarker marker;
    marker.marker_id = next_marker_id();
    marker.scope_id = scope_id;
    marker.type = RecoveryMarkerType::ManualIntervention;
    marker.status = RecoveryStatus::Aborted;
    marker.timestamp_ns = timestamp_ns;
    marker.reason = reason;
    marker.source_id = source_id;

    RecoveryEvaluationResult result;
    result.marker = marker;
    result.verified = false;
    result.verification_method = RecoveryVerificationMethod::None;
    result.scope_status = RecoveryStatus::Aborted;
    result.note = reason;

    RecoveryAuditEntry audit;
    audit.marker = marker;
    audit.verified = false;
    audit.verification_method = RecoveryVerificationMethod::None;
    audit.resulting_scope_status = RecoveryStatus::Aborted;
    audit.verification_note = reason;
    append_audit_entry(std::move(audit));
    return result;
}

RecoveryEvaluationResult RecoveryMarkerManager::mark_timed_out(
    const SequenceScopeKey& scope,
    std::optional<std::int64_t> timestamp_ns,
    const std::string& reason,
    const std::string& source_id) {
    const std::string scope_id = scope.canonical_id();
    auto& state = scope_states_[scope_id];
    state.status = RecoveryStatus::TimedOut;
    ++total_markers_recorded_;

    RecoveryMarker marker;
    marker.marker_id = next_marker_id();
    marker.scope_id = scope_id;
    marker.type = RecoveryMarkerType::ResyncComplete;
    marker.status = RecoveryStatus::TimedOut;
    marker.timestamp_ns = timestamp_ns;
    marker.reason = reason;
    marker.source_id = source_id;

    RecoveryEvaluationResult result;
    result.marker = marker;
    result.verified = false;
    result.verification_method = RecoveryVerificationMethod::None;
    result.scope_status = RecoveryStatus::TimedOut;
    result.note = reason;

    RecoveryAuditEntry audit;
    audit.marker = marker;
    audit.verified = false;
    audit.verification_method = RecoveryVerificationMethod::None;
    audit.resulting_scope_status = RecoveryStatus::TimedOut;
    audit.verification_note = reason;
    append_audit_entry(std::move(audit));
    return result;
}

RecoveryStatus RecoveryMarkerManager::scope_status(const SequenceScopeKey& scope) const noexcept {
    const auto it = scope_states_.find(scope.canonical_id());
    if (it == scope_states_.end()) {
        return RecoveryStatus::NotStarted;
    }
    return it->second.status;
}

std::optional<SequenceGap> RecoveryMarkerManager::get_gap(const std::string& gap_id) const {
    const auto it = gaps_by_id_.find(gap_id);
    if (it == gaps_by_id_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<SequenceGap> RecoveryMarkerManager::active_gaps(const SequenceScopeKey& scope) const {
    std::vector<SequenceGap> out;
    const auto it = scope_states_.find(scope.canonical_id());
    if (it == scope_states_.end()) {
        return out;
    }
    for (const std::string& gap_id : it->second.gap_ids) {
        const auto git = gaps_by_id_.find(gap_id);
        if (git != gaps_by_id_.end() &&
            (git->second.status == GapStatus::Open ||
             git->second.status == GapStatus::PartiallyRecovered)) {
            out.push_back(git->second);
        }
    }
    return out;
}

std::vector<SequenceGap> RecoveryMarkerManager::all_gaps(const SequenceScopeKey& scope) const {
    std::vector<SequenceGap> out;
    const auto it = scope_states_.find(scope.canonical_id());
    if (it == scope_states_.end()) {
        return out;
    }
    for (const std::string& gap_id : it->second.gap_ids) {
        const auto git = gaps_by_id_.find(gap_id);
        if (git != gaps_by_id_.end()) {
            out.push_back(git->second);
        }
    }
    return out;
}

std::vector<RecoveryMarker> RecoveryMarkerManager::markers_for_scope(
    const SequenceScopeKey& scope) const {
    const std::string scope_id = scope.canonical_id();
    std::vector<RecoveryMarker> out;
    for (const auto& entry : audit_history_) {
        if (entry.marker.scope_id == scope_id) {
            out.push_back(entry.marker);
        }
    }
    return out;
}

std::vector<RecoveryAuditEntry> RecoveryMarkerManager::audit_history_for_scope(
    const SequenceScopeKey& scope) const {
    const std::string scope_id = scope.canonical_id();
    std::vector<RecoveryAuditEntry> out;
    for (const auto& entry : audit_history_) {
        if (entry.marker.scope_id == scope_id) {
            out.push_back(entry);
        }
    }
    return out;
}

void RecoveryMarkerManager::reset() {
    scope_states_.clear();
    gaps_by_id_.clear();
    audit_history_.clear();
    marker_counter_ = 0;
    audit_counter_ = 0;
    total_markers_recorded_ = 0;
    total_verified_recoveries_ = 0;
    total_unverified_recoveries_ = 0;
}

} // namespace lob::ingestion::sequence_integrity
