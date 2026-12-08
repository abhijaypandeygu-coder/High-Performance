#include "ingestion/sequence_integrity/sequence_gap_detector.hpp"

#include <limits>

namespace lob::ingestion::sequence_integrity {

namespace {
constexpr std::uint64_t kUint32Max = std::numeric_limits<std::uint32_t>::max();
constexpr std::uint64_t kUint64Max = std::numeric_limits<std::uint64_t>::max();
} // namespace

SequenceGapDetector::SequenceGapDetector(GapDetectorOptions options)
    : options_(options) {}

GapClassification SequenceGapDetector::classify_gap(
    std::uint64_t missing_count,
    const SequencePolicy& policy) noexcept {
    if (missing_count == 0) {
        return GapClassification::None;
    }
    if (missing_count >= policy.catastrophic_gap_threshold) {
        return GapClassification::CatastrophicGap;
    }
    if (missing_count >= policy.large_gap_threshold) {
        return GapClassification::LargeGap;
    }
    if (missing_count == 1) {
        return GapClassification::SingleMissing;
    }
    if (missing_count >= policy.burst_gap_threshold) {
        return GapClassification::BurstMissing;
    }
    return GapClassification::BurstMissing;
}

GapSeverity SequenceGapDetector::severity_for_gap(GapClassification classification) noexcept {
    switch (classification) {
        case GapClassification::None:
            return GapSeverity::Info;
        case GapClassification::SingleMissing:
        case GapClassification::BurstMissing:
            return GapSeverity::Warning;
        case GapClassification::LargeGap:
            return GapSeverity::Error;
        case GapClassification::CatastrophicGap:
            return GapSeverity::Critical;
        case GapClassification::Unknown:
            return GapSeverity::Warning;
    }
    return GapSeverity::Warning;
}

bool SequenceGapDetector::is_wraparound(std::uint64_t previous,
                                        std::uint64_t observed,
                                        const SequencePolicy& policy) const noexcept {
    if (!policy.allow_wraparound || observed >= previous) {
        return false;
    }
    if (policy.numeric_type == SequenceNumericType::Uint32) {
        return previous >= options_.wraparound_uint32_high_water &&
               observed <= options_.wraparound_uint32_low_water;
    }
    return previous >= options_.wraparound_uint64_high_water &&
           observed <= options_.wraparound_uint64_low_water;
}

std::uint64_t SequenceGapDetector::next_expected_after(
    std::uint64_t seq,
    const SequencePolicy& policy) const noexcept {
    const std::uint64_t step = policy.expected_step > 0 ? policy.expected_step : 1;
    if (policy.numeric_type == SequenceNumericType::Uint32) {
        if (policy.allow_wraparound) {
            return (seq + step) & kUint32Max;
        }
        return seq + step;
    }
    if (policy.allow_wraparound) {
        return seq + step; // unsigned uint64 wraps modulo 2^64 naturally
    }
    if (kUint64Max - seq < step) {
        return kUint64Max;
    }
    return seq + step;
}

GapCheckResult SequenceGapDetector::evaluate(
    const SequenceScopeKey& scope,
    std::uint64_t observed_sequence,
    std::uint64_t record_index,
    std::optional<std::int64_t> timestamp_ns,
    const SequencePolicy& policy) {
    GapCheckResult result;
    const std::uint64_t step = policy.expected_step > 0 ? policy.expected_step : 1;

    auto& state = scopes_[scope];

    if (state.pending_session_reset) {
        state.pending_session_reset = false;
        result.session_reset_applied = true;
        result.expected_sequence = state.expected_next_sequence;

        SequenceAnomaly reset_anomaly;
        reset_anomaly.anomaly_id = "gap-" + std::to_string(++anomaly_counter_);
        reset_anomaly.code = "SEQ_SESSION_RESET";
        reset_anomaly.type = SequenceAnomalyType::ResetDetected;
        reset_anomaly.severity = GapSeverity::Info;
        reset_anomaly.scope_id = scope.canonical_id();
        reset_anomaly.record_index = record_index;
        reset_anomaly.observed_sequence = observed_sequence;
        reset_anomaly.expected_sequence = state.expected_next_sequence;
        reset_anomaly.message = "Sequence baseline reset applied for new session";
        reset_anomaly.timestamp_ns = timestamp_ns;
        result.anomaly = std::move(reset_anomaly);

        state.initialized = true;
        state.last_highest_sequence = observed_sequence;
        state.expected_next_sequence = next_expected_after(observed_sequence, policy);
        result.disposition = SequenceDisposition::Accept;
        return result;
    }

    if (!state.initialized) {
        state.initialized = true;
        state.last_highest_sequence = observed_sequence;
        state.expected_next_sequence = next_expected_after(observed_sequence, policy);
        result.is_initial = true;
        result.expected_sequence = observed_sequence;
        result.disposition = SequenceDisposition::Accept;
        return result;
    }

    const std::uint64_t expected =
        state.expected_next_sequence.value_or(next_expected_after(state.last_highest_sequence, policy));
    result.expected_sequence = expected;

    // Handle configured wraparound (e.g. uint32 0xFFFFFFFF -> 0).
    if (is_wraparound(state.last_highest_sequence, observed_sequence, policy)) {
        result.wraparound_detected = true;

        std::uint64_t missing_steps = 0;
        if (options_.contiguous_numbering && observed_sequence != expected) {
            if (policy.numeric_type == SequenceNumericType::Uint32) {
                const std::uint64_t dist =
                    ((observed_sequence + (kUint32Max + 1ULL)) - expected) & kUint32Max;
                missing_steps = dist / step;
            } else {
                const std::uint64_t dist = observed_sequence - expected;
                missing_steps = dist / step;
            }
        }

        state.last_highest_sequence = observed_sequence;
        state.expected_next_sequence = next_expected_after(observed_sequence, policy);

        if (missing_steps > 0) {
            result.gap_detected = true;
            const auto classification = classify_gap(missing_steps, policy);
            const auto severity = severity_for_gap(classification);

            SequenceGap gap;
            gap.gap_id = "gap-" + std::to_string(++gap_counter_);
            gap.scope_id = scope.canonical_id();
            gap.expected_start_sequence = expected;
            gap.observed_sequence = observed_sequence;
            gap.missing_count = missing_steps;
            gap.classification = classification;
            gap.status = GapStatus::Open;
            gap.severity = severity;
            gap.detected_at_record_index = record_index;
            gap.detected_at_timestamp_ns = timestamp_ns;
            gap.notes = "Gap detected across sequence wraparound boundary";
            result.gap = std::move(gap);

            SequenceAnomaly anomaly;
            anomaly.anomaly_id = "anom-" + std::to_string(++anomaly_counter_);
            anomaly.code = "SEQ_WRAPAROUND_GAP";
            anomaly.type = SequenceAnomalyType::GapDetected;
            anomaly.severity = severity;
            anomaly.scope_id = scope.canonical_id();
            anomaly.record_index = record_index;
            anomaly.observed_sequence = observed_sequence;
            anomaly.expected_sequence = expected;
            anomaly.message = "Sequence wraparound occurred with missing sequence numbers";
            anomaly.timestamp_ns = timestamp_ns;
            result.anomaly = std::move(anomaly);
            result.disposition = policy.gap_disposition;
        } else {
            SequenceAnomaly anomaly;
            anomaly.anomaly_id = "anom-" + std::to_string(++anomaly_counter_);
            anomaly.code = "SEQ_WRAPAROUND";
            anomaly.type = SequenceAnomalyType::WrapAround;
            anomaly.severity = GapSeverity::Info;
            anomaly.scope_id = scope.canonical_id();
            anomaly.record_index = record_index;
            anomaly.observed_sequence = observed_sequence;
            anomaly.expected_sequence = expected;
            anomaly.message = "Contiguous sequence wraparound detected";
            anomaly.timestamp_ns = timestamp_ns;
            result.anomaly = std::move(anomaly);
            result.disposition = SequenceDisposition::Accept;
        }
        return result;
    }

    // Sequence is lower than expected (handled by DuplicateDetector / OutOfOrderDetector).
    if (observed_sequence < expected) {
        result.disposition = SequenceDisposition::Accept;
        return result;
    }

    // Exact expected next sequence.
    if (observed_sequence == expected) {
        state.last_highest_sequence = observed_sequence;
        state.expected_next_sequence = next_expected_after(observed_sequence, policy);
        result.disposition = SequenceDisposition::Accept;
        return result;
    }

    // observed_sequence > expected
    state.last_highest_sequence = observed_sequence;
    state.expected_next_sequence = next_expected_after(observed_sequence, policy);

    if (!options_.contiguous_numbering) {
        result.disposition = SequenceDisposition::Accept;
        return result;
    }

    const std::uint64_t diff = observed_sequence - expected;
    const std::uint64_t missing_count = (diff + step - 1) / step;
    const auto classification = classify_gap(missing_count, policy);
    const auto severity = severity_for_gap(classification);

    SequenceGap gap;
    gap.gap_id = "gap-" + std::to_string(++gap_counter_);
    gap.scope_id = scope.canonical_id();
    gap.expected_start_sequence = expected;
    gap.observed_sequence = observed_sequence;
    gap.missing_count = missing_count;
    gap.classification = classification;
    gap.status = GapStatus::Open;
    gap.severity = severity;
    gap.detected_at_record_index = record_index;
    gap.detected_at_timestamp_ns = timestamp_ns;
    gap.notes = "Missing sequence interval detected; no synthetic events invented";

    SequenceAnomaly anomaly;
    anomaly.anomaly_id = "anom-" + std::to_string(++anomaly_counter_);
    anomaly.code = "SEQ_GAP_DETECTED";
    anomaly.type = SequenceAnomalyType::GapDetected;
    anomaly.severity = severity;
    anomaly.scope_id = scope.canonical_id();
    anomaly.record_index = record_index;
    anomaly.observed_sequence = observed_sequence;
    anomaly.expected_sequence = expected;
    anomaly.message = "Sequence gap detected: expected " + std::to_string(expected) +
                      ", observed " + std::to_string(observed_sequence) +
                      " (missing " + std::to_string(missing_count) + ")";
    anomaly.timestamp_ns = timestamp_ns;

    result.gap_detected = true;
    result.gap = std::move(gap);
    result.anomaly = std::move(anomaly);
    result.disposition = policy.gap_disposition;
    return result;
}

void SequenceGapDetector::notify_session_reset(
    const SequenceScopeKey& scope,
    std::optional<std::uint64_t> expected_next_sequence) {
    auto& state = scopes_[scope];
    state.pending_session_reset = true;
    state.expected_next_sequence = expected_next_sequence;
}

void SequenceGapDetector::reset_scope(const SequenceScopeKey& scope) {
    scopes_.erase(scope);
}

void SequenceGapDetector::reset_all() {
    scopes_.clear();
}

std::optional<std::uint64_t> SequenceGapDetector::expected_next(
    const SequenceScopeKey& scope) const noexcept {
    auto it = scopes_.find(scope);
    if (it == scopes_.end() || !it->second.initialized) {
        return std::nullopt;
    }
    return it->second.expected_next_sequence;
}

} // namespace lob::ingestion::sequence_integrity
