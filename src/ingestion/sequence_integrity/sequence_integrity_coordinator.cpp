#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"

#include <chrono>
#include <utility>

namespace lob::ingestion::sequence_integrity {

namespace {

int disposition_rank(SequenceDisposition d) noexcept {
    switch (d) {
        case SequenceDisposition::Accept: return 0;
        case SequenceDisposition::AcceptAndFlag: return 1;
        case SequenceDisposition::Exclude: return 2;
        case SequenceDisposition::Quarantine: return 3;
    }
    return 0;
}

} // namespace

SequenceIntegrityCoordinator::SequenceIntegrityCoordinator(
    SequenceIntegrityConfig config,
    SequenceCoordinatorOptions options)
    : config_(std::move(config)),
      options_(std::move(options)),
      fingerprint_generator_(options_.fingerprint_config),
      duplicate_detector_(config_.default_policy.duplicate_window_size),
      gap_detector_(options_.gap_detector_options),
      recovery_manager_(options_.recovery_config),
      interval_tracker_(options_.interval_config),
      metrics_(options_.latency_window_capacity) {}

SequenceDisposition SequenceIntegrityCoordinator::combine_disposition(
    SequenceDisposition current,
    SequenceDisposition candidate) noexcept {
    return disposition_rank(candidate) > disposition_rank(current) ? candidate : current;
}

TimestampDomainSnapshot SequenceIntegrityCoordinator::extract_timestamp_domains(
    const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept {
    TimestampDomainSnapshot snap;
    if (!timestamps.has_value()) {
        return snap;
    }
    if (timestamps->exchange_timestamp.valid && timestamps->exchange_timestamp.epoch_nanoseconds.has_value()) {
        snap.exchange_timestamp_ns = timestamps->exchange_timestamp.epoch_nanoseconds;
    }
    if (timestamps->receive_timestamp.valid && timestamps->receive_timestamp.epoch_nanoseconds.has_value()) {
        snap.receive_timestamp_ns = timestamps->receive_timestamp.epoch_nanoseconds;
    }
    if (timestamps->ingestion_timestamp.valid && timestamps->ingestion_timestamp.epoch_nanoseconds.has_value()) {
        snap.ingestion_timestamp_ns = timestamps->ingestion_timestamp.epoch_nanoseconds;
    }
    return snap;
}

std::optional<std::int64_t> SequenceIntegrityCoordinator::primary_timestamp_ns(
    const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept {
    if (!timestamps.has_value()) {
        return std::nullopt;
    }
    if (timestamps->exchange_timestamp.valid && timestamps->exchange_timestamp.epoch_nanoseconds.has_value()) {
        return timestamps->exchange_timestamp.epoch_nanoseconds;
    }
    if (timestamps->receive_timestamp.valid && timestamps->receive_timestamp.epoch_nanoseconds.has_value()) {
        return timestamps->receive_timestamp.epoch_nanoseconds;
    }
    if (timestamps->ingestion_timestamp.valid && timestamps->ingestion_timestamp.epoch_nanoseconds.has_value()) {
        return timestamps->ingestion_timestamp.epoch_nanoseconds;
    }
    return std::nullopt;
}

void SequenceIntegrityCoordinator::store_anomaly(const SequenceAnomaly& anomaly) {
    if (options_.max_stored_anomalies == 0 || anomalies_.size() < options_.max_stored_anomalies) {
        anomalies_.push_back(anomaly);
    }
}

void SequenceIntegrityCoordinator::store_gap(const SequenceGap& gap) {
    if (options_.max_stored_gaps == 0 || gaps_.size() < options_.max_stored_gaps) {
        gaps_.push_back(gap);
    }
}

SequenceIntegrityEventResult SequenceIntegrityCoordinator::process_record(
    const sources::RawMarketRecord& record,
    const std::optional<timestamps::NormalizedTimestampSet>& timestamps,
    const std::unordered_map<std::string, std::string>& extra_metadata) {
    const auto start_tp = std::chrono::steady_clock::now();

    SequenceIntegrityEventResult result;
    result.record_index = ++record_counter_;

    const SequencePolicy& policy = config_.for_source(record.source_id);
    if (!config_.enabled || !policy.enabled) {
        result.enabled = false;
        result.final_disposition = SequenceDisposition::Accept;
        return result;
    }

    const auto primary_ts = primary_timestamp_ns(timestamps);

    // 1. Parse sequence
    result.parsed_sequence = parser_.parse_record(record, policy);

    // 2. Resolve scope
    auto scope_res = extra_metadata.empty()
        ? scope_resolver_.resolve(record, policy)
        : scope_resolver_.resolve(record, extra_metadata, policy);

    if (!scope_res.ok()) {
        metrics_.record_parse_status(result.parsed_sequence.status);
        metrics_.record_scope_resolution_failure();
        SequenceAnomaly anomaly;
        anomaly.anomaly_id = "coord-anom-" + std::to_string(++local_anomaly_counter_);
        anomaly.code = "SEQ_SCOPE_RESOLUTION_FAILED";
        anomaly.type = SequenceAnomalyType::ScopeResolutionFailed;
        anomaly.severity = GapSeverity::Error;
        anomaly.scope_id = record.source_id;
        anomaly.record_index = result.record_index;
        anomaly.message = scope_res.error().message;
        anomaly.timestamp_ns = primary_ts;
        result.anomalies.push_back(anomaly);
        store_anomaly(anomaly);
        result.final_disposition = SequenceDisposition::Quarantine;
        metrics_.record_disposition(result.final_disposition);
        const auto elapsed_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - start_tp).count());
        metrics_.record_processing_latency_ns(elapsed_ns);
        return result;
    }

    const SequenceScopeKey scope = scope_res.value();
    result.scope = scope;

    // Optional synthetic sequence generation when missing & allowed
    if (!result.parsed_sequence.valid() &&
        result.parsed_sequence.status == SequenceParseStatus::Missing &&
        policy.allow_synthetic_sequence) {
        auto& next_synth = synthetic_seq_by_scope_[scope.canonical_id()];
        next_synth += policy.expected_step;
        result.parsed_sequence = parser_.make_synthetic(next_synth, policy.numeric_type);
    }

    metrics_.record_parse_status(result.parsed_sequence.status);

    // Handle invalid/missing sequence
    if (!result.parsed_sequence.valid()) {
        const bool is_missing = (result.parsed_sequence.status == SequenceParseStatus::Missing ||
                                 result.parsed_sequence.status == SequenceParseStatus::Empty);
        SequenceAnomaly anomaly;
        anomaly.anomaly_id = "coord-anom-" + std::to_string(++local_anomaly_counter_);
        anomaly.code = is_missing ? "SEQ_MISSING" : "SEQ_MALFORMED";
        anomaly.type = is_missing ? SequenceAnomalyType::MissingSequence
                                  : SequenceAnomalyType::MalformedSequence;
        anomaly.severity = GapSeverity::Error;
        anomaly.scope_id = scope.canonical_id();
        anomaly.record_index = result.record_index;
        anomaly.message = result.parsed_sequence.error_message.empty()
            ? ("Sequence parse status: " + to_string(result.parsed_sequence.status))
            : result.parsed_sequence.error_message;
        anomaly.timestamp_ns = primary_ts;
        result.anomalies.push_back(anomaly);
        store_anomaly(anomaly);

        result.continuity = continuity_validator_.on_event(
            scope,
            result.parsed_sequence,
            OrderingClassification::Invalid,
            DuplicateClassification::None,
            false,
            result.record_index);
        if (result.continuity.transitioned) {
            metrics_.record_continuity_transition();
        }

        result.final_disposition = is_missing
            ? policy.missing_sequence_disposition
            : policy.malformed_sequence_disposition;
        metrics_.record_disposition(result.final_disposition);

        const auto elapsed_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - start_tp).count());
        metrics_.record_processing_latency_ns(elapsed_ns);
        return result;
    }

    const std::uint64_t seq = *result.parsed_sequence.value;

    // 3. Fingerprint
    result.payload_fingerprint = fingerprint_generator_.compute_hex(record);

    // 4. Duplicate detection
    result.duplicate = duplicate_detector_.check_and_record(
        scope, seq, result.payload_fingerprint, result.record_index, primary_ts, policy);
    metrics_.record_duplicate(result.duplicate.classification);
    if (result.duplicate.anomaly.has_value()) {
        result.anomalies.push_back(*result.duplicate.anomaly);
        store_anomaly(*result.duplicate.anomaly);
    }
    result.final_disposition = combine_disposition(result.final_disposition, result.duplicate.disposition);

    const bool is_duplicate = (result.duplicate.classification != DuplicateClassification::None);

    // 5. Gap detection & 6. Out-of-order detection (skip advancing detectors on duplicates)
    if (!is_duplicate) {
        result.gap = gap_detector_.evaluate(scope, seq, result.record_index, primary_ts, policy);
        if (result.gap.wraparound_detected) {
            metrics_.record_wraparound();
        }
        if (result.gap.session_reset_applied) {
            metrics_.record_session_reset();
        }
        if (result.gap.gap_detected && result.gap.gap.has_value()) {
            metrics_.record_gap(*result.gap.gap);
            store_gap(*result.gap.gap);
            recovery_manager_.register_gap(scope, *result.gap.gap);
            result.opened_interval = interval_tracker_.open_from_gap(
                scope, *result.gap.gap, extract_timestamp_domains(timestamps));
            metrics_.record_interval_opened();
        }
        if (result.gap.anomaly.has_value()) {
            result.anomalies.push_back(*result.gap.anomaly);
            store_anomaly(*result.gap.anomaly);
        }
        result.final_disposition = combine_disposition(result.final_disposition, result.gap.disposition);

        result.ordering = out_of_order_detector_.evaluate(
            scope, seq, result.record_index, timestamps, policy);
        metrics_.record_ordering(
            result.ordering.classification,
            result.ordering.timestamp_regression.any_regression());
        if (result.ordering.anomaly.has_value()) {
            result.anomalies.push_back(*result.ordering.anomaly);
            store_anomaly(*result.ordering.anomaly);
        }
        result.final_disposition = combine_disposition(result.final_disposition, result.ordering.disposition);
    } else {
        result.ordering.classification = OrderingClassification::Duplicate;
    }

    // 7. Continuity validation
    result.continuity = continuity_validator_.on_event(
        scope,
        result.parsed_sequence,
        result.ordering.classification,
        result.duplicate.classification,
        result.gap.gap_detected,
        result.record_index);
    if (result.continuity.transitioned) {
        metrics_.record_continuity_transition();
    }

    metrics_.record_disposition(result.final_disposition);

    const auto elapsed_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start_tp).count());
    metrics_.record_processing_latency_ns(elapsed_ns);
    return result;
}

RecoveryEvaluationResult SequenceIntegrityCoordinator::process_recovery_marker(
    const SequenceScopeKey& scope,
    RecoveryMarker marker,
    const RecoveryVerificationContext& verification,
    const TimestampDomainSnapshot& timestamps) {
    auto eval = recovery_manager_.record_marker(scope, std::move(marker), verification);
    metrics_.record_recovery_marker(eval.verified);

    // Notify gap detector on reset markers
    if (eval.marker.type == RecoveryMarkerType::SessionStart ||
        eval.marker.type == RecoveryMarkerType::StreamReset ||
        eval.marker.type == RecoveryMarkerType::SequenceReset) {
        gap_detector_.notify_session_reset(scope, eval.marker.sequence_number);
    }

    // Close recovered intervals
    std::uint64_t recovered_intervals = 0;
    for (const auto& gap_id : eval.recovered_gap_ids) {
        recovered_intervals += static_cast<std::uint64_t>(
            interval_tracker_.close_by_gap_id(
                gap_id, IntervalStatus::Recovered, timestamps, eval.note));
    }
    if (recovered_intervals > 0) {
        metrics_.record_interval_recovered(recovered_intervals);
    }

    // Update continuity state
    const auto transition = continuity_validator_.on_recovery_marker(scope, eval.marker);
    if (transition.transitioned) {
        metrics_.record_continuity_transition();
    }

    return eval;
}

std::size_t SequenceIntegrityCoordinator::finalize_run(
    const TimestampDomainSnapshot& end_timestamps,
    const std::string& notes) {
    const std::size_t closed = interval_tracker_.close_all_open_without_recovery(end_timestamps, notes);
    if (closed > 0) {
        metrics_.record_interval_closed_without_recovery(static_cast<std::uint64_t>(closed));
    }
    return closed;
}

SequenceIntegrityReportBundle SequenceIntegrityCoordinator::build_report_bundle() const {
    SequenceIntegrityReportBundle bundle;
    bundle.metrics = metrics_.snapshot();
    bundle.metrics_json = metrics_.to_json();
    bundle.anomalies = anomalies_;
    bundle.gaps = gaps_;
    bundle.recovery_audit = recovery_manager_.audit_history();
    bundle.intervals = interval_tracker_.all_intervals();
    bundle.continuity_summaries = continuity_validator_.all_summaries();
    return bundle;
}

void SequenceIntegrityCoordinator::reset() {
    duplicate_detector_.reset_all();
    gap_detector_.reset_all();
    out_of_order_detector_.reset_all();
    continuity_validator_.reset_all();
    recovery_manager_.reset();
    interval_tracker_.reset();
    metrics_.reset();
    record_counter_ = 0;
    local_anomaly_counter_ = 0;
    synthetic_seq_by_scope_.clear();
    anomalies_.clear();
    gaps_.clear();
}

} // namespace lob::ingestion::sequence_integrity
