#include "ingestion/timestamps/metrics/timestamp_metrics.hpp"

#include <algorithm>
#include <cmath>
#include <vector>

namespace lob::ingestion::timestamps {

void TimestampMetrics::record(const NormalizedTimestampSet& ts_set, double latency_us) {
    total_processed_++;
    total_latency_us_ += latency_us;

    latency_samples_[sample_write_idx_] = latency_us;
    sample_write_idx_ = (sample_write_idx_ + 1) % kLatencySampleCapacity;
    if (sample_count_ < kLatencySampleCapacity) {
        sample_count_++;
    }

    if (ts_set.original_exchange.available) {
        exchange_extracted_++;
    } else {
        missing_exchange_++;
    }

    if (ts_set.original_receive.available) {
        receive_extracted_++;
    } else {
        missing_receive_++;
    }

    if (ts_set.ingestion_timestamp.valid) {
        ingestion_captured_++;
    }

    if (ts_set.diagnostics.valid && ts_set.exchange_timestamp.valid) {
        successful_conversions_++;
    } else {
        failed_conversions_++;
    }

    for (const auto& anom : ts_set.diagnostics.anomalies) {
        if (anom.code == "TS_TIMEZONE_ERROR" || anom.code == "TS_TIMEZONE_NONEXISTENT") {
            timezone_failures_++;
        } else if (anom.code == "TS_TIMEZONE_AMBIGUOUS") {
            ambiguous_timezones_++;
        } else if (anom.code == "TS_UNIT_OVERFLOW") {
            overflow_count_++;
        } else if (anom.code == "TS_FUTURE_SKEW") {
            future_anomalies_++;
        } else if (anom.code == "TS_NEGATIVE_DELIVERY_DELAY") {
            negative_delivery_delays_++;
        } else if (anom.code == "TS_EXCESSIVE_DELIVERY_DELAY") {
            excessive_delivery_delays_++;
        } else if (anom.code == "TS_EXCHANGE_REGRESSION" || anom.code == "TS_RECEIVE_REGRESSION") {
            regression_count_++;
        }
    }
}

double TimestampMetrics::average_latency_us() const noexcept {
    if (total_processed_ == 0) return 0.0;
    return total_latency_us_ / static_cast<double>(total_processed_);
}

double TimestampMetrics::percentile_latency_us(double p) const {
    if (sample_count_ == 0) return 0.0;
    std::vector<double> sorted(latency_samples_.begin(), latency_samples_.begin() + sample_count_);
    std::sort(sorted.begin(), sorted.end());
    const double clamped = std::max(0.0, std::min(1.0, p));
    const std::size_t idx = static_cast<std::size_t>(std::floor(clamped * static_cast<double>(sorted.size() - 1)));
    return sorted[idx];
}

double TimestampMetrics::records_per_second() const noexcept {
    if (total_latency_us_ <= 0.0) return 0.0;
    return static_cast<double>(total_processed_) / (total_latency_us_ / 1e6);
}

} // namespace lob::ingestion::timestamps
