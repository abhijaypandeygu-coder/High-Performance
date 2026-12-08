#include "ingestion/sequence_integrity/out_of_order_detector.hpp"

namespace lob::ingestion::sequence_integrity {

TimestampSequenceRegression OutOfOrderDetector::check_timestamp_regression(
    const ScopeState& state,
    const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept {
    TimestampSequenceRegression reg;
    if (!timestamps.has_value()) {
        return reg;
    }

    if (state.highest_seq_exchange_ts_ns.has_value() &&
        timestamps->exchange_timestamp.valid &&
        timestamps->exchange_timestamp.epoch_nanoseconds.has_value()) {
        const std::int64_t delta =
            *timestamps->exchange_timestamp.epoch_nanoseconds - *state.highest_seq_exchange_ts_ns;
        reg.exchange_delta_ns = delta;
        if (delta < 0) {
            reg.exchange_timestamp_regressed = true;
        }
    }

    if (state.highest_seq_receive_ts_ns.has_value() &&
        timestamps->receive_timestamp.valid &&
        timestamps->receive_timestamp.epoch_nanoseconds.has_value()) {
        const std::int64_t delta =
            *timestamps->receive_timestamp.epoch_nanoseconds - *state.highest_seq_receive_ts_ns;
        reg.receive_delta_ns = delta;
        if (delta < 0) {
            reg.receive_timestamp_regressed = true;
        }
    }

    if (state.highest_seq_ingestion_ts_ns.has_value() &&
        timestamps->ingestion_timestamp.valid &&
        timestamps->ingestion_timestamp.epoch_nanoseconds.has_value()) {
        const std::int64_t delta =
            *timestamps->ingestion_timestamp.epoch_nanoseconds - *state.highest_seq_ingestion_ts_ns;
        reg.ingestion_delta_ns = delta;
        if (delta < 0) {
            reg.ingestion_timestamp_regressed = true;
        }
    }

    return reg;
}

void OutOfOrderDetector::update_highest_timestamps(
    ScopeState& state,
    const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept {
    if (!timestamps.has_value()) {
        return;
    }
    if (timestamps->exchange_timestamp.valid &&
        timestamps->exchange_timestamp.epoch_nanoseconds.has_value()) {
        state.highest_seq_exchange_ts_ns = timestamps->exchange_timestamp.epoch_nanoseconds;
    }
    if (timestamps->receive_timestamp.valid &&
        timestamps->receive_timestamp.epoch_nanoseconds.has_value()) {
        state.highest_seq_receive_ts_ns = timestamps->receive_timestamp.epoch_nanoseconds;
    }
    if (timestamps->ingestion_timestamp.valid &&
        timestamps->ingestion_timestamp.epoch_nanoseconds.has_value()) {
        state.highest_seq_ingestion_ts_ns = timestamps->ingestion_timestamp.epoch_nanoseconds;
    }
}

std::optional<std::int64_t> OutOfOrderDetector::primary_timestamp_ns(
    const std::optional<timestamps::NormalizedTimestampSet>& timestamps) noexcept {
    if (!timestamps.has_value()) {
        return std::nullopt;
    }
    if (timestamps->exchange_timestamp.valid &&
        timestamps->exchange_timestamp.epoch_nanoseconds.has_value()) {
        return timestamps->exchange_timestamp.epoch_nanoseconds;
    }
    if (timestamps->receive_timestamp.valid &&
        timestamps->receive_timestamp.epoch_nanoseconds.has_value()) {
        return timestamps->receive_timestamp.epoch_nanoseconds;
    }
    if (timestamps->ingestion_timestamp.valid &&
        timestamps->ingestion_timestamp.epoch_nanoseconds.has_value()) {
        return timestamps->ingestion_timestamp.epoch_nanoseconds;
    }
    return std::nullopt;
}

OrderingCheckResult OutOfOrderDetector::evaluate(
    const SequenceScopeKey& scope,
    std::uint64_t observed_sequence,
    std::uint64_t record_index,
    const std::optional<timestamps::NormalizedTimestampSet>& timestamps,
    const SequencePolicy& policy) {
    OrderingCheckResult result;
    const std::uint64_t step = policy.expected_step > 0 ? policy.expected_step : 1;

    auto& state = scopes_[scope];
    if (!state.initialized) {
        state.initialized = true;
        state.highest_sequence = observed_sequence;
        update_highest_timestamps(state, timestamps);

        result.classification = OrderingClassification::Initial;
        result.disposition = SequenceDisposition::Accept;
        result.highest_accepted_sequence = state.highest_sequence;
        return result;
    }

    result.highest_accepted_sequence = state.highest_sequence;
    result.timestamp_regression = check_timestamp_regression(state, timestamps);

    const std::uint64_t expected_next = state.highest_sequence + step;

    if (observed_sequence == expected_next) {
        state.highest_sequence = observed_sequence;
        update_highest_timestamps(state, timestamps);

        result.classification = OrderingClassification::InOrder;
        result.disposition = SequenceDisposition::Accept;
        result.highest_accepted_sequence = state.highest_sequence;
        return result;
    }

    if (observed_sequence > expected_next) {
        state.highest_sequence = observed_sequence;
        update_highest_timestamps(state, timestamps);

        result.classification = OrderingClassification::GapAdvance;
        result.disposition = policy.gap_disposition;
        result.highest_accepted_sequence = state.highest_sequence;
        return result;
    }

    if (observed_sequence == state.highest_sequence) {
        result.classification = OrderingClassification::Duplicate;
        result.disposition = policy.duplicate_disposition;
        return result;
    }

    // observed_sequence < state.highest_sequence: out-of-order / late arrival.
    // Never reorders events; only classifies and reports diagnostics.
    const std::uint64_t lag = state.highest_sequence - observed_sequence;
    result.sequence_lag = lag;
    const bool within_tolerance = lag <= static_cast<std::uint64_t>(policy.reorder_window_size);
    result.within_reorder_tolerance = within_tolerance;

    result.classification = within_tolerance
                                ? OrderingClassification::OutOfOrder
                                : OrderingClassification::LateArrival;
    result.disposition = policy.out_of_order_disposition;

    SequenceAnomaly anomaly;
    anomaly.anomaly_id = "ooo-" + std::to_string(++anomaly_counter_);
    anomaly.code = within_tolerance ? "SEQ_OUT_OF_ORDER" : "SEQ_LATE_ARRIVAL";
    anomaly.type = SequenceAnomalyType::OutOfOrder;
    anomaly.severity = within_tolerance ? GapSeverity::Warning : GapSeverity::Error;
    anomaly.scope_id = scope.canonical_id();
    anomaly.record_index = record_index;
    anomaly.observed_sequence = observed_sequence;
    anomaly.expected_sequence = expected_next;
    anomaly.timestamp_ns = primary_timestamp_ns(timestamps);
    anomaly.message = within_tolerance
                          ? ("Out-of-order sequence within reorder window (lag=" +
                             std::to_string(lag) + ")")
                          : ("Late arrival sequence outside reorder window (lag=" +
                             std::to_string(lag) + ")");
    if (result.timestamp_regression.any_regression()) {
        anomaly.message += "; timestamp regression detected";
    }
    result.anomaly = std::move(anomaly);

    return result;
}

void OutOfOrderDetector::reset_scope(const SequenceScopeKey& scope) {
    scopes_.erase(scope);
}

void OutOfOrderDetector::reset_all() {
    scopes_.clear();
}

std::optional<std::uint64_t> OutOfOrderDetector::highest_accepted_sequence(
    const SequenceScopeKey& scope) const noexcept {
    auto it = scopes_.find(scope);
    if (it == scopes_.end() || !it->second.initialized) {
        return std::nullopt;
    }
    return it->second.highest_sequence;
}

} // namespace lob::ingestion::sequence_integrity
