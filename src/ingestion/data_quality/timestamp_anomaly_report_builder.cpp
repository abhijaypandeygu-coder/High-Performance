#include "ingestion/data_quality/timestamp_anomaly_report.hpp"

#include <algorithm>

namespace lob::ingestion::data_quality {

void TimestampAnomalyReportBuilder::add_timestamp_result(const timestamps::NormalizedTimestampSet& ts_set) {
    total_records_++;
    if (ts_set.exchange_timestamp.valid) exchange_avail_++;
    if (ts_set.receive_timestamp.valid) receive_avail_++;
    if (ts_set.ingestion_timestamp.valid) ingestion_avail_++;

    if (ts_set.diagnostics.observed_delivery_delay_ns.has_value()) {
        const std::int64_t d = *ts_set.diagnostics.observed_delivery_delay_ns;
        feed_delay_.count++;
        feed_delay_sum_ += static_cast<double>(d);
        feed_delay_.min_ns = feed_delay_.min_ns.has_value() ? std::min(*feed_delay_.min_ns, d) : d;
        feed_delay_.max_ns = feed_delay_.max_ns.has_value() ? std::max(*feed_delay_.max_ns, d) : d;
    } else {
        feed_delay_.excluded_count++;
    }

    if (ts_set.diagnostics.observed_ingestion_delay_ns.has_value()) {
        const std::int64_t d = *ts_set.diagnostics.observed_ingestion_delay_ns;
        local_delay_.count++;
        local_delay_sum_ += static_cast<double>(d);
        local_delay_.min_ns = local_delay_.min_ns.has_value() ? std::min(*local_delay_.min_ns, d) : d;
        local_delay_.max_ns = local_delay_.max_ns.has_value() ? std::max(*local_delay_.max_ns, d) : d;
    } else {
        local_delay_.excluded_count++;
    }

    for (const auto& a : ts_set.diagnostics.anomalies) {
        if (a.severity == timestamps::AnomalySeverity::Info) {
            continue;
        }
        total_anom_++;
        by_source_[ts_set.source_id]++;

        if (a.code == "TS_MISSING_EXCHANGE" || a.code == "TS_MISSING_REQUIRED_RECEIVE") {
            missing_ts_++;
        } else if (a.code == "TS_UNIT_OVERFLOW" || a.code == "TS_UNIT_CONVERSION_ERROR") {
            parse_fail_++;
        } else if (a.code == "TS_TIMEZONE_ERROR" || a.code == "TS_TIMEZONE_AMBIGUOUS" || a.code == "TS_TIMEZONE_NONEXISTENT") {
            tz_anom_++;
        } else if (a.code == "TS_EXCHANGE_REGRESSION" || a.code == "TS_RECEIVE_REGRESSION") {
            regression_++;
        }

        details_.push_back(TimestampAnomalyDetail{
            "ts_anom_" + std::to_string(details_.size() + 1),
            ts_set.record_id,
            ts_set.source_id,
            a.code,
            a.severity,
            a.message
        });
    }
}

TimestampAnomalyReport TimestampAnomalyReportBuilder::build() const {
    TimestampAnomalyReport rep;
    rep.total_records = total_records_;
    rep.exchange_available_count = exchange_avail_;
    rep.receive_available_count = receive_avail_;
    rep.ingestion_available_count = ingestion_avail_;
    rep.missing_timestamp_count = missing_ts_;
    rep.parsing_failure_count = parse_fail_;
    rep.timezone_anomaly_count = tz_anom_;
    rep.timestamp_regression_count = regression_;
    rep.total_anomaly_count = total_anom_;

    rep.feed_delay_stats = feed_delay_;
    if (feed_delay_.count > 0) {
        rep.feed_delay_stats.mean_ns = feed_delay_sum_ / static_cast<double>(feed_delay_.count);
    }
    rep.local_ingestion_delay_stats = local_delay_;
    if (local_delay_.count > 0) {
        rep.local_ingestion_delay_stats.mean_ns = local_delay_sum_ / static_cast<double>(local_delay_.count);
    }
    rep.anomalies_by_source = by_source_;
    rep.details = details_;
    return rep;
}

} // namespace lob::ingestion::data_quality
