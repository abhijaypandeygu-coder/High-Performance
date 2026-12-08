#pragma once

#include <array>
#include <cstdint>
#include <string>

#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::timestamps {

class TimestampMetrics {
public:
    static constexpr std::size_t kLatencySampleCapacity = 4096;

    void record(const NormalizedTimestampSet& ts_set, double latency_us);

    [[nodiscard]] std::uint64_t total_processed() const noexcept { return total_processed_; }
    [[nodiscard]] std::uint64_t exchange_extracted() const noexcept { return exchange_extracted_; }
    [[nodiscard]] std::uint64_t receive_extracted() const noexcept { return receive_extracted_; }
    [[nodiscard]] std::uint64_t missing_exchange() const noexcept { return missing_exchange_; }
    [[nodiscard]] std::uint64_t missing_receive() const noexcept { return missing_receive_; }
    [[nodiscard]] std::uint64_t ingestion_captured() const noexcept { return ingestion_captured_; }
    [[nodiscard]] std::uint64_t successful_conversions() const noexcept { return successful_conversions_; }
    [[nodiscard]] std::uint64_t failed_conversions() const noexcept { return failed_conversions_; }
    [[nodiscard]] std::uint64_t timezone_failures() const noexcept { return timezone_failures_; }
    [[nodiscard]] std::uint64_t ambiguous_timezones() const noexcept { return ambiguous_timezones_; }
    [[nodiscard]] std::uint64_t overflow_count() const noexcept { return overflow_count_; }
    [[nodiscard]] std::uint64_t future_anomalies() const noexcept { return future_anomalies_; }
    [[nodiscard]] std::uint64_t negative_delivery_delays() const noexcept { return negative_delivery_delays_; }
    [[nodiscard]] std::uint64_t excessive_delivery_delays() const noexcept { return excessive_delivery_delays_; }
    [[nodiscard]] std::uint64_t regression_count() const noexcept { return regression_count_; }

    [[nodiscard]] double average_latency_us() const noexcept;
    [[nodiscard]] double percentile_latency_us(double p) const;
    [[nodiscard]] double records_per_second() const noexcept;

private:
    std::uint64_t total_processed_{0};
    std::uint64_t exchange_extracted_{0};
    std::uint64_t receive_extracted_{0};
    std::uint64_t missing_exchange_{0};
    std::uint64_t missing_receive_{0};
    std::uint64_t ingestion_captured_{0};
    std::uint64_t successful_conversions_{0};
    std::uint64_t failed_conversions_{0};
    std::uint64_t timezone_failures_{0};
    std::uint64_t ambiguous_timezones_{0};
    std::uint64_t overflow_count_{0};
    std::uint64_t future_anomalies_{0};
    std::uint64_t negative_delivery_delays_{0};
    std::uint64_t excessive_delivery_delays_{0};
    std::uint64_t regression_count_{0};

    double total_latency_us_{0.0};
    std::array<double, kLatencySampleCapacity> latency_samples_{};
    std::size_t sample_count_{0};
    std::size_t sample_write_idx_{0};
};

} // namespace lob::ingestion::timestamps
