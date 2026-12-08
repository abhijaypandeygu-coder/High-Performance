#include "ingestion/sequence_integrity/sequence_integrity_metrics.hpp"

#include <algorithm>
#include <cmath>

namespace lob::ingestion::sequence_integrity {

SequenceIntegrityMetrics::SequenceIntegrityMetrics(std::size_t latency_window_capacity)
    : latency_capacity_(latency_window_capacity > 0 ? latency_window_capacity : 1) {
    latency_ring_.reserve(latency_capacity_);
}

void SequenceIntegrityMetrics::record_parse_status(SequenceParseStatus status) noexcept {
    ++counts_.total_records;
    switch (status) {
        case SequenceParseStatus::Parsed: ++counts_.parsed_ok; break;
        case SequenceParseStatus::Missing: ++counts_.parsed_missing; break;
        case SequenceParseStatus::Malformed: ++counts_.parsed_malformed; break;
        case SequenceParseStatus::Overflow: ++counts_.parsed_overflow; break;
        case SequenceParseStatus::Negative: ++counts_.parsed_negative; break;
        case SequenceParseStatus::Fractional: ++counts_.parsed_fractional; break;
        case SequenceParseStatus::Empty: ++counts_.parsed_empty; break;
        case SequenceParseStatus::SyntheticGenerated: ++counts_.parsed_synthetic; break;
    }
}

void SequenceIntegrityMetrics::record_scope_resolution_failure() noexcept {
    ++counts_.scope_resolution_failures;
}

void SequenceIntegrityMetrics::record_duplicate(DuplicateClassification classification) noexcept {
    switch (classification) {
        case DuplicateClassification::None: break;
        case DuplicateClassification::ExactDuplicate: ++counts_.exact_duplicates; break;
        case DuplicateClassification::ConflictingDuplicate: ++counts_.conflicting_duplicates; break;
        case DuplicateClassification::PotentialDuplicate: ++counts_.potential_duplicates; break;
    }
}

void SequenceIntegrityMetrics::record_gap(const SequenceGap& gap) noexcept {
    ++counts_.gaps_detected;
    counts_.total_missing_sequences += gap.missing_count;
    switch (gap.classification) {
        case GapClassification::SingleMissing: ++counts_.single_missing_gaps; break;
        case GapClassification::BurstMissing: ++counts_.burst_missing_gaps; break;
        case GapClassification::LargeGap: ++counts_.large_gaps; break;
        case GapClassification::CatastrophicGap: ++counts_.catastrophic_gaps; break;
        case GapClassification::None:
        case GapClassification::Unknown:
            break;
    }
}

void SequenceIntegrityMetrics::record_wraparound() noexcept {
    ++counts_.wraparounds_detected;
}

void SequenceIntegrityMetrics::record_session_reset() noexcept {
    ++counts_.session_resets_applied;
}

void SequenceIntegrityMetrics::record_ordering(OrderingClassification classification,
                                               bool timestamp_regressed) noexcept {
    switch (classification) {
        case OrderingClassification::InOrder:
        case OrderingClassification::Initial:
        case OrderingClassification::GapAdvance:
            ++counts_.in_order_events;
            break;
        case OrderingClassification::OutOfOrder:
            ++counts_.out_of_order_events;
            break;
        case OrderingClassification::LateArrival:
            ++counts_.late_arrival_events;
            break;
        case OrderingClassification::Duplicate:
        case OrderingClassification::Invalid:
            break;
    }
    if (timestamp_regressed) {
        ++counts_.timestamp_regressions;
    }
}

void SequenceIntegrityMetrics::record_continuity_transition() noexcept {
    ++counts_.continuity_transitions;
}

void SequenceIntegrityMetrics::record_recovery_marker(bool verified) noexcept {
    ++counts_.recovery_markers_recorded;
    if (verified) {
        ++counts_.verified_recoveries;
    } else {
        ++counts_.unverified_recoveries;
    }
}

void SequenceIntegrityMetrics::record_interval_opened() noexcept {
    ++counts_.intervals_opened;
}

void SequenceIntegrityMetrics::record_interval_recovered(std::uint64_t count) noexcept {
    counts_.intervals_recovered += count;
}

void SequenceIntegrityMetrics::record_interval_closed_without_recovery(std::uint64_t count) noexcept {
    counts_.intervals_closed_without_recovery += count;
}

void SequenceIntegrityMetrics::record_disposition(SequenceDisposition disposition) noexcept {
    switch (disposition) {
        case SequenceDisposition::Accept: ++counts_.disposition_accept; break;
        case SequenceDisposition::AcceptAndFlag: ++counts_.disposition_accept_and_flag; break;
        case SequenceDisposition::Quarantine: ++counts_.disposition_quarantine; break;
        case SequenceDisposition::Exclude: ++counts_.disposition_exclude; break;
    }
}

void SequenceIntegrityMetrics::record_processing_latency_ns(std::uint64_t latency_ns) noexcept {
    if (latency_total_samples_ == 0) {
        latency_min_ns_ = latency_ns;
        latency_max_ns_ = latency_ns;
    } else {
        if (latency_ns < latency_min_ns_) {
            latency_min_ns_ = latency_ns;
        }
        if (latency_ns > latency_max_ns_) {
            latency_max_ns_ = latency_ns;
        }
    }
    ++latency_total_samples_;
    latency_sum_ns_ += static_cast<double>(latency_ns);

    if (latency_ring_.size() < latency_capacity_) {
        latency_ring_.push_back(latency_ns);
    } else {
        latency_ring_[latency_write_idx_] = latency_ns;
        latency_write_idx_ = (latency_write_idx_ + 1) % latency_capacity_;
    }
}

LatencyStats SequenceIntegrityMetrics::compute_latency_stats() const {
    LatencyStats stats;
    stats.sample_count = latency_total_samples_;
    if (latency_total_samples_ == 0 || latency_ring_.empty()) {
        return stats;
    }
    stats.min_ns = latency_min_ns_;
    stats.max_ns = latency_max_ns_;
    stats.mean_ns = latency_sum_ns_ / static_cast<double>(latency_total_samples_);

    std::vector<std::uint64_t> sorted = latency_ring_;
    std::sort(sorted.begin(), sorted.end());

    auto percentile = [&sorted](double p) -> std::uint64_t {
        if (sorted.empty()) {
            return 0;
        }
        const double idx = std::ceil(p * static_cast<double>(sorted.size())) - 1.0;
        const auto clamped = static_cast<std::size_t>(
            std::clamp(idx, 0.0, static_cast<double>(sorted.size() - 1)));
        return sorted[clamped];
    };

    stats.p50_ns = percentile(0.50);
    stats.p95_ns = percentile(0.95);
    stats.p99_ns = percentile(0.99);
    return stats;
}

SequenceIntegrityMetricsSnapshot SequenceIntegrityMetrics::snapshot() const {
    SequenceIntegrityMetricsSnapshot snap = counts_;
    snap.latency = compute_latency_stats();
    return snap;
}

nlohmann::json SequenceIntegrityMetrics::to_json() const {
    const auto snap = snapshot();
    return nlohmann::json{
        {"total_records", snap.total_records},
        {"scope_resolution_failures", snap.scope_resolution_failures},
        {"parsing", {
            {"parsed_ok", snap.parsed_ok},
            {"missing", snap.parsed_missing},
            {"malformed", snap.parsed_malformed},
            {"overflow", snap.parsed_overflow},
            {"negative", snap.parsed_negative},
            {"fractional", snap.parsed_fractional},
            {"empty", snap.parsed_empty},
            {"synthetic", snap.parsed_synthetic}
        }},
        {"duplicates", {
            {"exact", snap.exact_duplicates},
            {"conflicting", snap.conflicting_duplicates},
            {"potential", snap.potential_duplicates}
        }},
        {"gaps", {
            {"detected", snap.gaps_detected},
            {"single_missing", snap.single_missing_gaps},
            {"burst_missing", snap.burst_missing_gaps},
            {"large", snap.large_gaps},
            {"catastrophic", snap.catastrophic_gaps},
            {"total_missing_sequences", snap.total_missing_sequences},
            {"wraparounds", snap.wraparounds_detected},
            {"session_resets", snap.session_resets_applied}
        }},
        {"ordering", {
            {"in_order", snap.in_order_events},
            {"out_of_order", snap.out_of_order_events},
            {"late_arrival", snap.late_arrival_events},
            {"timestamp_regressions", snap.timestamp_regressions}
        }},
        {"continuity", {
            {"state_transitions", snap.continuity_transitions}
        }},
        {"recovery", {
            {"markers_recorded", snap.recovery_markers_recorded},
            {"verified_recoveries", snap.verified_recoveries},
            {"unverified_recoveries", snap.unverified_recoveries},
            {"intervals_opened", snap.intervals_opened},
            {"intervals_recovered", snap.intervals_recovered},
            {"intervals_closed_without_recovery", snap.intervals_closed_without_recovery}
        }},
        {"dispositions", {
            {"accept", snap.disposition_accept},
            {"accept_and_flag", snap.disposition_accept_and_flag},
            {"quarantine", snap.disposition_quarantine},
            {"exclude", snap.disposition_exclude}
        }},
        {"latency_ns", {
            {"sample_count", snap.latency.sample_count},
            {"min", snap.latency.min_ns},
            {"max", snap.latency.max_ns},
            {"mean", snap.latency.mean_ns},
            {"p50", snap.latency.p50_ns},
            {"p95", snap.latency.p95_ns},
            {"p99", snap.latency.p99_ns}
        }}
    };
}

void SequenceIntegrityMetrics::reset() {
    counts_ = SequenceIntegrityMetricsSnapshot{};
    latency_ring_.clear();
    latency_write_idx_ = 0;
    latency_total_samples_ = 0;
    latency_min_ns_ = 0;
    latency_max_ns_ = 0;
    latency_sum_ns_ = 0.0;
}

} // namespace lob::ingestion::sequence_integrity
