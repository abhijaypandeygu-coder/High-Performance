#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/timestamps/preservation/original_timestamp.hpp"
#include "ingestion/timestamps/preservation/timestamp_history.hpp"

namespace lob::ingestion::timestamps {

enum class AnomalySeverity {
    Info,
    Warning,
    Error,
    Fatal
};

inline std::string to_string(AnomalySeverity sev) {
    switch (sev) {
        case AnomalySeverity::Info: return "INFO";
        case AnomalySeverity::Warning: return "WARNING";
        case AnomalySeverity::Error: return "ERROR";
        case AnomalySeverity::Fatal: return "FATAL";
    }
    return "UNKNOWN";
}

struct TimestampAnomaly {
    std::string rule_id;
    std::string code;
    AnomalySeverity severity{AnomalySeverity::Info};
    std::string message;
};

struct NormalizedTimestamp {
    std::optional<std::int64_t> epoch_nanoseconds;
    bool valid{false};
    sources::TimestampPrecision source_precision{sources::TimestampPrecision::Unknown};
};

struct TimestampDiagnostics {
    bool valid{true};
    AnomalySeverity max_severity{AnomalySeverity::Info};
    std::vector<TimestampAnomaly> anomalies;
    std::optional<std::int64_t> observed_delivery_delay_ns;
    std::optional<std::int64_t> observed_ingestion_delay_ns;
    std::optional<std::int64_t> exchange_to_ingestion_delay_ns;
};

struct NormalizedTimestampSet {
    std::string source_id;
    std::string record_id;
    std::uint64_t record_index{0};

    NormalizedTimestamp exchange_timestamp;
    NormalizedTimestamp receive_timestamp;
    NormalizedTimestamp ingestion_timestamp;

    std::optional<std::int64_t> ingestion_monotonic_ns;
    std::string ingestion_capture_component;

    OriginalTimestamp original_exchange;
    OriginalTimestamp original_receive;

    TimestampTransformationHistory history;
    TimestampDiagnostics diagnostics;
    std::string config_version{"1.0"};
};

} // namespace lob::ingestion::timestamps
