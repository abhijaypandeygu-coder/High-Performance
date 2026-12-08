#include "ingestion/sequence_integrity/duplicate_detector.hpp"

namespace lob::ingestion::sequence_integrity {

DuplicateDetector::DuplicateDetector(std::size_t default_history_capacity)
    : default_history_capacity_(default_history_capacity == 0 ? 1 : default_history_capacity) {}

DuplicateCheckResult DuplicateDetector::check_and_record(
    const SequenceScopeKey& scope,
    std::uint64_t sequence_number,
    const std::string& payload_fingerprint,
    std::uint64_t record_index,
    std::optional<std::int64_t> timestamp_ns,
    const SequencePolicy& policy) {
    DuplicateCheckResult result;
    const std::size_t capacity =
        policy.duplicate_window_size > 0 ? policy.duplicate_window_size : default_history_capacity_;

    auto& history = scopes_[scope];
    auto it = history.entries.find(sequence_number);

    if (it != history.entries.end()) {
        const auto& prev = it->second;
        result.first_seen_record_index = prev.record_index;
        result.first_seen_timestamp_ns = prev.timestamp_ns;
        result.first_seen_fingerprint = prev.payload_fingerprint;

        if (payload_fingerprint.empty() || prev.payload_fingerprint.empty()) {
            result.classification = DuplicateClassification::PotentialDuplicate;
            result.disposition = policy.duplicate_disposition;

            SequenceAnomaly anomaly;
            anomaly.anomaly_id = "dup-" + std::to_string(++anomaly_counter_);
            anomaly.code = "SEQ_POTENTIAL_DUPLICATE";
            anomaly.type = SequenceAnomalyType::PotentialDuplicate;
            anomaly.severity = GapSeverity::Warning;
            anomaly.scope_id = scope.canonical_id();
            anomaly.record_index = record_index;
            anomaly.observed_sequence = sequence_number;
            anomaly.expected_sequence = sequence_number;
            anomaly.message = "Duplicate sequence observed without comparable payload fingerprints";
            anomaly.timestamp_ns = timestamp_ns;
            result.anomaly = std::move(anomaly);
        } else if (prev.payload_fingerprint == payload_fingerprint) {
            result.classification = DuplicateClassification::ExactDuplicate;
            result.disposition = policy.duplicate_disposition;

            SequenceAnomaly anomaly;
            anomaly.anomaly_id = "dup-" + std::to_string(++anomaly_counter_);
            anomaly.code = "SEQ_EXACT_DUPLICATE";
            anomaly.type = SequenceAnomalyType::ExactDuplicate;
            anomaly.severity = GapSeverity::Info;
            anomaly.scope_id = scope.canonical_id();
            anomaly.record_index = record_index;
            anomaly.observed_sequence = sequence_number;
            anomaly.expected_sequence = sequence_number;
            anomaly.message = "Exact duplicate sequence and payload fingerprint detected";
            anomaly.timestamp_ns = timestamp_ns;
            result.anomaly = std::move(anomaly);
        } else {
            result.classification = DuplicateClassification::ConflictingDuplicate;
            result.disposition = policy.conflicting_duplicate_disposition;

            SequenceAnomaly anomaly;
            anomaly.anomaly_id = "dup-" + std::to_string(++anomaly_counter_);
            anomaly.code = "SEQ_CONFLICTING_DUPLICATE";
            anomaly.type = SequenceAnomalyType::ConflictingDuplicate;
            anomaly.severity = GapSeverity::Error;
            anomaly.scope_id = scope.canonical_id();
            anomaly.record_index = record_index;
            anomaly.observed_sequence = sequence_number;
            anomaly.expected_sequence = sequence_number;
            anomaly.message = "Conflicting duplicate: same sequence number with different payload fingerprint";
            anomaly.timestamp_ns = timestamp_ns;
            result.anomaly = std::move(anomaly);
        }
        return result;
    }

    // Evict oldest entries in FIFO order when at or above capacity.
    while (history.entries.size() >= capacity && !history.fifo_order.empty()) {
        const std::uint64_t oldest_seq = history.fifo_order.front();
        history.fifo_order.pop_front();
        if (history.entries.erase(oldest_seq) > 0) {
            ++eviction_count_;
        }
    }

    history.fifo_order.push_back(sequence_number);
    history.entries.emplace(
        sequence_number,
        HistoryEntry{sequence_number, payload_fingerprint, record_index, timestamp_ns});

    result.classification = DuplicateClassification::None;
    result.disposition = SequenceDisposition::Accept;
    return result;
}

void DuplicateDetector::reset_scope(const SequenceScopeKey& scope) {
    scopes_.erase(scope);
}

void DuplicateDetector::reset_all() {
    scopes_.clear();
}

std::size_t DuplicateDetector::tracked_entries(const SequenceScopeKey& scope) const noexcept {
    auto it = scopes_.find(scope);
    if (it == scopes_.end()) {
        return 0;
    }
    return it->second.entries.size();
}

} // namespace lob::ingestion::sequence_integrity
