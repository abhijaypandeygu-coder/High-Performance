#include "ingestion/validation/metrics/validation_metrics.hpp"

#include <algorithm>
#include <cmath>
#include <vector>

namespace lob::ingestion::validation {

void ValidationMetrics::record_validation(const ValidationReport& report, double latency_us) {
    total_validated_++;
    total_latency_us_ += latency_us;

    latency_samples_[sample_write_idx_] = latency_us;
    sample_write_idx_ = (sample_write_idx_ + 1) % kLatencySampleCapacity;
    if (sample_count_ < kLatencySampleCapacity) {
        sample_count_++;
    }

    if (report.status == ValidationStatus::Valid) {
        valid_count_++;
        return;
    }
    if (report.status == ValidationStatus::RequiresReview) {
        review_count_++;
    } else {
        invalid_count_++;
    }

    failures_by_source_[report.source_id]++;
    if (!report.instrument_id.empty()) {
        failures_by_instrument_[report.instrument_id]++;
    }
    if (!report.original_event_action.empty()) {
        failures_by_event_type_[report.original_event_action]++;
    }
    for (const auto& err : report.errors) {
        failures_by_rule_[err.rule_id]++;
        failures_by_field_[err.field_name]++;
    }
}

void ValidationMetrics::record_batch(const BatchValidationReport& batch, double batch_duration_ms) {
    total_batch_time_ms_ += batch_duration_ms;
    batch_records_ += batch.reports.size();
    const double per_rec_us = batch.reports.empty()
        ? 0.0
        : (batch_duration_ms * 1000.0) / static_cast<double>(batch.reports.size());

    for (const auto& rep : batch.reports) {
        record_validation(rep, per_rec_us);
    }
}

void ValidationMetrics::set_quarantine_stats(std::uint64_t quarantined,
                                             std::uint64_t write_failures,
                                             std::uint64_t reprocess_ok,
                                             std::uint64_t reprocess_fail) {
    quarantined_count_ = quarantined;
    quarantine_write_failures_ = write_failures;
    reprocessing_success_count_ = reprocess_ok;
    reprocessing_failure_count_ = reprocess_fail;
}

double ValidationMetrics::pass_rate() const noexcept {
    if (total_validated_ == 0) return 0.0;
    return static_cast<double>(valid_count_) / static_cast<double>(total_validated_);
}

double ValidationMetrics::failure_rate() const noexcept {
    if (total_validated_ == 0) return 0.0;
    return static_cast<double>(invalid_count_) / static_cast<double>(total_validated_);
}

double ValidationMetrics::average_latency_us() const noexcept {
    if (total_validated_ == 0) return 0.0;
    return total_latency_us_ / static_cast<double>(total_validated_);
}

double ValidationMetrics::percentile_latency_us(double p) const {
    if (sample_count_ == 0) return 0.0;
    std::vector<double> sorted(latency_samples_.begin(), latency_samples_.begin() + sample_count_);
    std::sort(sorted.begin(), sorted.end());
    const double clamped = std::max(0.0, std::min(1.0, p));
    const std::size_t idx = static_cast<std::size_t>(std::floor(clamped * static_cast<double>(sorted.size() - 1)));
    return sorted[idx];
}

double ValidationMetrics::throughput_records_per_sec() const noexcept {
    if (total_batch_time_ms_ <= 0.0) return 0.0;
    return static_cast<double>(batch_records_) / (total_batch_time_ms_ / 1000.0);
}

} // namespace lob::ingestion::validation
