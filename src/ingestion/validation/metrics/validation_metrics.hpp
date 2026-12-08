#pragma once

#include <array>
#include <cstdint>
#include <string>
#include <unordered_map>

#include "ingestion/validation/engine/validation_report.hpp"

namespace lob::ingestion::validation {

class ValidationMetrics {
public:
    static constexpr std::size_t kLatencySampleCapacity = 4096;

    void record_validation(const ValidationReport& report, double latency_us);
    void record_batch(const BatchValidationReport& batch, double batch_duration_ms);
    void set_quarantine_stats(std::uint64_t quarantined,
                              std::uint64_t write_failures,
                              std::uint64_t reprocess_ok,
                              std::uint64_t reprocess_fail);

    [[nodiscard]] std::uint64_t total_validated() const noexcept { return total_validated_; }
    [[nodiscard]] std::uint64_t valid_count() const noexcept { return valid_count_; }
    [[nodiscard]] std::uint64_t invalid_count() const noexcept { return invalid_count_; }
    [[nodiscard]] std::uint64_t review_count() const noexcept { return review_count_; }

    [[nodiscard]] double pass_rate() const noexcept;
    [[nodiscard]] double failure_rate() const noexcept;
    [[nodiscard]] double average_latency_us() const noexcept;
    [[nodiscard]] double percentile_latency_us(double p) const;
    [[nodiscard]] double throughput_records_per_sec() const noexcept;

    [[nodiscard]] const std::unordered_map<std::string, std::uint64_t>& failures_by_rule() const noexcept {
        return failures_by_rule_;
    }
    [[nodiscard]] const std::unordered_map<std::string, std::uint64_t>& failures_by_field() const noexcept {
        return failures_by_field_;
    }
    [[nodiscard]] const std::unordered_map<std::string, std::uint64_t>& failures_by_event_type() const noexcept {
        return failures_by_event_type_;
    }
    [[nodiscard]] const std::unordered_map<std::string, std::uint64_t>& failures_by_instrument() const noexcept {
        return failures_by_instrument_;
    }
    [[nodiscard]] const std::unordered_map<std::string, std::uint64_t>& failures_by_source() const noexcept {
        return failures_by_source_;
    }

    [[nodiscard]] std::uint64_t quarantined_count() const noexcept { return quarantined_count_; }
    [[nodiscard]] std::uint64_t quarantine_write_failures() const noexcept { return quarantine_write_failures_; }
    [[nodiscard]] std::uint64_t reprocessing_success_count() const noexcept { return reprocessing_success_count_; }
    [[nodiscard]] std::uint64_t reprocessing_failure_count() const noexcept { return reprocessing_failure_count_; }

private:
    std::uint64_t total_validated_{0};
    std::uint64_t valid_count_{0};
    std::uint64_t invalid_count_{0};
    std::uint64_t review_count_{0};

    double total_latency_us_{0.0};
    double total_batch_time_ms_{0.0};
    std::uint64_t batch_records_{0};

    std::array<double, kLatencySampleCapacity> latency_samples_{};
    std::size_t sample_count_{0};
    std::size_t sample_write_idx_{0};

    std::unordered_map<std::string, std::uint64_t> failures_by_rule_;
    std::unordered_map<std::string, std::uint64_t> failures_by_field_;
    std::unordered_map<std::string, std::uint64_t> failures_by_event_type_;
    std::unordered_map<std::string, std::uint64_t> failures_by_instrument_;
    std::unordered_map<std::string, std::uint64_t> failures_by_source_;

    std::uint64_t quarantined_count_{0};
    std::uint64_t quarantine_write_failures_{0};
    std::uint64_t reprocessing_success_count_{0};
    std::uint64_t reprocessing_failure_count_{0};
};

} // namespace lob::ingestion::validation
