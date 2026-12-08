#include "ingestion/timestamps/validation/timestamp_consistency_validator.hpp"

namespace lob::ingestion::timestamps {

namespace {

AnomalySeverity to_severity(AnomalyPolicy p) {
    switch (p) {
        case AnomalyPolicy::Ignore: return AnomalySeverity::Info;
        case AnomalyPolicy::Info: return AnomalySeverity::Info;
        case AnomalyPolicy::Warn: return AnomalySeverity::Warning;
        case AnomalyPolicy::Error: return AnomalySeverity::Error;
    }
    return AnomalySeverity::Warning;
}

void push_anomaly(TimestampDiagnostics& diag,
                  std::string rule_id,
                  std::string code,
                  AnomalySeverity sev,
                  std::string msg) {
    if (static_cast<int>(sev) > static_cast<int>(diag.max_severity)) {
        diag.max_severity = sev;
    }
    if (sev == AnomalySeverity::Error || sev == AnomalySeverity::Fatal) {
        diag.valid = false;
    }
    diag.anomalies.push_back(TimestampAnomaly{
        std::move(rule_id), std::move(code), sev, std::move(msg)
    });
}

} // namespace

void TimestampConsistencyValidator::validate(NormalizedTimestampSet& ts_set,
                                             const ConsistencyConfig& config,
                                             std::int64_t current_wall_ns,
                                             TimestampRegressionTracker* regression_tracker) {
    auto& diag = ts_set.diagnostics;

    // 1. Exchange timestamp range checks
    if (ts_set.exchange_timestamp.valid && ts_set.exchange_timestamp.epoch_nanoseconds.has_value()) {
        const std::int64_t ex_ns = *ts_set.exchange_timestamp.epoch_nanoseconds;
        const std::int64_t min_ns = config.min_valid_epoch_sec * 1000000000LL;
        if (ex_ns < min_ns) {
            push_anomaly(diag, "TS_RANGE", "TS_HISTORICAL_OUT_OF_RANGE", AnomalySeverity::Warning,
                         "Exchange timestamp precedes configured min_valid_epoch_sec");
        }
        const std::int64_t max_future_ns = current_wall_ns + config.max_future_skew_ms * 1000000LL;
        if (ex_ns > max_future_ns && config.future_skew_policy != AnomalyPolicy::Ignore) {
            push_anomaly(diag, "TS_FUTURE", "TS_FUTURE_SKEW",
                         to_severity(config.future_skew_policy),
                         "Exchange timestamp exceeds current UTC wall clock by more than max_future_skew_ms");
        }

        if (regression_tracker) {
            auto it = regression_tracker->last_exchange_ns.find(ts_set.source_id);
            if (it != regression_tracker->last_exchange_ns.end() && ex_ns < it->second) {
                push_anomaly(diag, "TS_CHRONOLOGY", "TS_EXCHANGE_REGRESSION", AnomalySeverity::Warning,
                             "Exchange timestamp moved backwards relative to previous record from source");
            }
            regression_tracker->last_exchange_ns[ts_set.source_id] = ex_ns;
        }
    }

    // 2. Receive timestamp presence & regression
    if (!ts_set.receive_timestamp.valid) {
        if (ts_set.original_receive.provenance.extraction_status == ExtractionStatus::Missing) {
            push_anomaly(diag, "TS_RECEIVE", "TS_RECEIVE_MISSING_OPTIONAL", AnomalySeverity::Info,
                         "Optional receive timestamp is unavailable");
        }
    } else if (ts_set.receive_timestamp.epoch_nanoseconds.has_value() && regression_tracker) {
        const std::int64_t rx_ns = *ts_set.receive_timestamp.epoch_nanoseconds;
        auto it = regression_tracker->last_receive_ns.find(ts_set.source_id);
        if (it != regression_tracker->last_receive_ns.end() && rx_ns < it->second) {
            push_anomaly(diag, "TS_CHRONOLOGY", "TS_RECEIVE_REGRESSION", AnomalySeverity::Warning,
                         "Receive timestamp moved backwards relative to previous record from source");
        }
        regression_tracker->last_receive_ns[ts_set.source_id] = rx_ns;
    }

    // 3. Exchange vs Receive delivery delay
    if (ts_set.exchange_timestamp.valid && ts_set.exchange_timestamp.epoch_nanoseconds.has_value() &&
        ts_set.receive_timestamp.valid && ts_set.receive_timestamp.epoch_nanoseconds.has_value()) {
        const std::int64_t delay_ns = (*ts_set.receive_timestamp.epoch_nanoseconds -
                                       *ts_set.exchange_timestamp.epoch_nanoseconds) +
                                      config.clock_offset_ns;
        diag.observed_delivery_delay_ns = delay_ns;

        if (delay_ns < 0 && config.negative_delay_policy != AnomalyPolicy::Ignore) {
            push_anomaly(diag, "TS_DELIVERY_DELAY", "TS_NEGATIVE_DELIVERY_DELAY",
                         to_severity(config.negative_delay_policy),
                         "Observed receive timestamp precedes exchange timestamp (delay_ns=" +
                             std::to_string(delay_ns) + ")");
        }

        const std::int64_t max_delay_ns = config.max_observed_delivery_delay_ms * 1000000LL;
        if (delay_ns > max_delay_ns) {
            push_anomaly(diag, "TS_DELIVERY_DELAY", "TS_EXCESSIVE_DELIVERY_DELAY",
                         AnomalySeverity::Warning,
                         "Observed delivery delay exceeds max_observed_delivery_delay_ms");
        }
    }

    // 4. Ingestion delay (never silently substitute exchange time for receive time)
    if (ts_set.ingestion_timestamp.valid && ts_set.ingestion_timestamp.epoch_nanoseconds.has_value()) {
        if (ts_set.receive_timestamp.valid && ts_set.receive_timestamp.epoch_nanoseconds.has_value()) {
            diag.observed_ingestion_delay_ns =
                *ts_set.ingestion_timestamp.epoch_nanoseconds -
                *ts_set.receive_timestamp.epoch_nanoseconds;
        } else if (ts_set.exchange_timestamp.valid && ts_set.exchange_timestamp.epoch_nanoseconds.has_value()) {
            diag.exchange_to_ingestion_delay_ns =
                *ts_set.ingestion_timestamp.epoch_nanoseconds -
                *ts_set.exchange_timestamp.epoch_nanoseconds;
        }
    }
}

} // namespace lob::ingestion::timestamps
