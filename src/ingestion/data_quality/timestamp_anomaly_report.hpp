#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::data_quality {

struct TimestampAnomalyDetail {
    std::string anomaly_id;
    std::string source_record_id;
    std::string source_id;
    std::string code;
    timestamps::AnomalySeverity severity{timestamps::AnomalySeverity::Warning};
    std::string message;
};

struct DelayStats {
    std::uint64_t count{0};
    std::uint64_t excluded_count{0};
    std::optional<std::int64_t> min_ns;
    std::optional<std::int64_t> max_ns;
    double mean_ns{0.0};
};

struct TimestampAnomalyReport {
    std::uint64_t total_records{0};
    std::uint64_t exchange_available_count{0};
    std::uint64_t receive_available_count{0};
    std::uint64_t ingestion_available_count{0};
    std::uint64_t missing_timestamp_count{0};
    std::uint64_t parsing_failure_count{0};
    std::uint64_t timezone_anomaly_count{0};
    std::uint64_t timestamp_regression_count{0};
    std::uint64_t total_anomaly_count{0};

    DelayStats feed_delay_stats;
    DelayStats local_ingestion_delay_stats;

    std::unordered_map<std::string, std::uint64_t> anomalies_by_source;
    std::vector<TimestampAnomalyDetail> details;
};

class TimestampAnomalyReportBuilder {
public:
    void add_timestamp_result(const timestamps::NormalizedTimestampSet& ts_set);
    [[nodiscard]] TimestampAnomalyReport build() const;

private:
    std::uint64_t total_records_{0};
    std::uint64_t exchange_avail_{0};
    std::uint64_t receive_avail_{0};
    std::uint64_t ingestion_avail_{0};
    std::uint64_t missing_ts_{0};
    std::uint64_t parse_fail_{0};
    std::uint64_t tz_anom_{0};
    std::uint64_t regression_{0};
    std::uint64_t total_anom_{0};

    DelayStats feed_delay_;
    double feed_delay_sum_{0.0};
    DelayStats local_delay_;
    double local_delay_sum_{0.0};

    std::unordered_map<std::string, std::uint64_t> by_source_;
    std::vector<TimestampAnomalyDetail> details_;
};

} // namespace lob::ingestion::data_quality
