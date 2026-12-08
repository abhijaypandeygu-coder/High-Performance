#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::sequence_integrity {

enum class RecoveryVerificationMethod {
    None,
    MissingSequencesReconciled,
    SnapshotBoundaryVerified,
    TrustedProviderSignal,
    UnverifiedPolicyBypass
};

inline std::string to_string(RecoveryVerificationMethod method) {
    switch (method) {
        case RecoveryVerificationMethod::None: return "None";
        case RecoveryVerificationMethod::MissingSequencesReconciled: return "MissingSequencesReconciled";
        case RecoveryVerificationMethod::SnapshotBoundaryVerified: return "SnapshotBoundaryVerified";
        case RecoveryVerificationMethod::TrustedProviderSignal: return "TrustedProviderSignal";
        case RecoveryVerificationMethod::UnverifiedPolicyBypass: return "UnverifiedPolicyBypass";
    }
    return "Unknown";
}

struct RecoveryVerificationContext {
    bool missing_sequences_reconciled{false};
    bool snapshot_boundary_verified{false};
    bool trusted_provider_signal{false};
    std::optional<std::uint64_t> reconciled_start_sequence;
    std::optional<std::uint64_t> reconciled_end_sequence;
    std::optional<std::uint64_t> verified_snapshot_sequence;
    std::string evidence_note;
};

struct RecoveryAuditEntry {
    std::uint64_t audit_index{0};
    RecoveryMarker marker;
    bool verified{false};
    RecoveryVerificationMethod verification_method{RecoveryVerificationMethod::None};
    std::vector<std::string> recovered_gap_ids;
    std::vector<std::string> partially_recovered_gap_ids;
    RecoveryStatus resulting_scope_status{RecoveryStatus::NotStarted};
    std::string verification_note;
};

struct RecoveryEvaluationResult {
    RecoveryMarker marker;
    bool verified{false};
    RecoveryVerificationMethod verification_method{RecoveryVerificationMethod::None};
    std::vector<std::string> recovered_gap_ids;
    std::vector<std::string> partially_recovered_gap_ids;
    RecoveryStatus scope_status{RecoveryStatus::NotStarted};
    std::string note;
};

struct RecoveryManagerConfig {
    bool require_verified_recovery{true};
    std::size_t max_audit_history{10000}; // 0 = unbounded
};

class RecoveryMarkerManager {
public:
    explicit RecoveryMarkerManager(RecoveryManagerConfig config = {});

    [[nodiscard]] const RecoveryManagerConfig& config() const noexcept { return config_; }

    // Register an open gap under a scope so subsequent recovery markers can reconcile it.
    void register_gap(const SequenceScopeKey& scope, const SequenceGap& gap);

    // Record any of the 13 RecoveryMarkerTypes and evaluate recovery lifecycle + evidence.
    RecoveryEvaluationResult record_marker(
        const SequenceScopeKey& scope,
        RecoveryMarker marker,
        const RecoveryVerificationContext& context = {});

    // Explicit lifecycle transitions for failure/abort/timeout.
    RecoveryEvaluationResult mark_failed(
        const SequenceScopeKey& scope,
        std::optional<std::int64_t> timestamp_ns,
        const std::string& reason,
        const std::string& source_id = {});

    RecoveryEvaluationResult mark_aborted(
        const SequenceScopeKey& scope,
        std::optional<std::int64_t> timestamp_ns,
        const std::string& reason,
        const std::string& source_id = {});

    RecoveryEvaluationResult mark_timed_out(
        const SequenceScopeKey& scope,
        std::optional<std::int64_t> timestamp_ns,
        const std::string& reason,
        const std::string& source_id = {});

    [[nodiscard]] RecoveryStatus scope_status(const SequenceScopeKey& scope) const noexcept;
    [[nodiscard]] std::optional<SequenceGap> get_gap(const std::string& gap_id) const;
    [[nodiscard]] std::vector<SequenceGap> active_gaps(const SequenceScopeKey& scope) const;
    [[nodiscard]] std::vector<SequenceGap> all_gaps(const SequenceScopeKey& scope) const;

    [[nodiscard]] std::vector<RecoveryMarker> markers_for_scope(const SequenceScopeKey& scope) const;
    [[nodiscard]] const std::vector<RecoveryAuditEntry>& audit_history() const noexcept {
        return audit_history_;
    }
    [[nodiscard]] std::vector<RecoveryAuditEntry> audit_history_for_scope(
        const SequenceScopeKey& scope) const;

    [[nodiscard]] std::uint64_t total_markers_recorded() const noexcept {
        return total_markers_recorded_;
    }
    [[nodiscard]] std::uint64_t total_verified_recoveries() const noexcept {
        return total_verified_recoveries_;
    }
    [[nodiscard]] std::uint64_t total_unverified_recoveries() const noexcept {
        return total_unverified_recoveries_;
    }

    void reset();

private:
    struct ScopeRecoveryState {
        RecoveryStatus status{RecoveryStatus::NotStarted};
        std::vector<std::string> gap_ids;
    };

    static bool is_start_marker(RecoveryMarkerType type) noexcept;
    static bool is_completion_marker(RecoveryMarkerType type) noexcept;
    static bool is_reset_or_boundary_marker(RecoveryMarkerType type) noexcept;

    bool gap_covered_by_reconciliation(
        const SequenceGap& gap,
        const RecoveryMarker& marker,
        const RecoveryVerificationContext& context,
        bool& partial_overlap) const noexcept;

    bool gap_covered_by_snapshot(
        const SequenceGap& gap,
        const RecoveryMarker& marker,
        const RecoveryVerificationContext& context) const noexcept;

    void append_audit_entry(RecoveryAuditEntry entry);
    std::string next_marker_id();

    RecoveryManagerConfig config_;
    std::unordered_map<std::string, ScopeRecoveryState> scope_states_;
    std::unordered_map<std::string, SequenceGap> gaps_by_id_;
    std::vector<RecoveryAuditEntry> audit_history_;
    std::uint64_t marker_counter_{0};
    std::uint64_t audit_counter_{0};
    std::uint64_t total_markers_recorded_{0};
    std::uint64_t total_verified_recoveries_{0};
    std::uint64_t total_unverified_recoveries_{0};
};

} // namespace lob::ingestion::sequence_integrity
