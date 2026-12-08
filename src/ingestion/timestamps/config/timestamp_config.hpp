#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

#include <nlohmann/json.hpp>

#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/timestamps/preservation/timestamp_provenance.hpp"

namespace lob::ingestion::timestamps {

enum class AmbiguousTimezonePolicy {
    Reject,
    PreferEarliest,
    PreferLatest
};

enum class AnomalyPolicy {
    Ignore,
    Info,
    Warn,
    Error
};

struct TimestampFieldConfig {
    bool enabled{true};
    std::string field{"timestamp"};
    TimestampUnit unit{TimestampUnit::Nanoseconds};
    TimestampFormatType format{TimestampFormatType::EpochNumeric};
    std::string timezone{"UTC"};
    ReceiveTimeSemantics semantics{ReceiveTimeSemantics::Unspecified};
    bool required{true};
    bool allow_unit_inference{false};
};

struct SourceTimestampConfig {
    TimestampFieldConfig exchange_timestamp;
    TimestampFieldConfig receive_timestamp;
};

struct ConsistencyConfig {
    std::int64_t max_future_skew_ms{1000};
    std::int64_t max_observed_delivery_delay_ms{5000};
    std::int64_t min_valid_epoch_sec{946684800}; // 2000-01-01T00:00:00Z
    AnomalyPolicy negative_delay_policy{AnomalyPolicy::Warn};
    AnomalyPolicy future_skew_policy{AnomalyPolicy::Error};
    AmbiguousTimezonePolicy ambiguous_timezone_policy{AmbiguousTimezonePolicy::Reject};
    bool allow_negative_epoch{false};
    std::int64_t clock_offset_ns{0};
};

struct TimestampNormalizationConfig {
    std::string config_version{"1.0"};
    std::string canonical_unit{"nanoseconds"};
    std::string canonical_timezone{"UTC"};
    bool capture_local_ingestion_time{true};
    bool preserve_original_timestamp{true};
    bool record_transformation_history{true};

    SourceTimestampConfig default_source_config;
    std::unordered_map<std::string, SourceTimestampConfig> sources;
    ConsistencyConfig consistency;

    [[nodiscard]] const SourceTimestampConfig& for_source(const std::string& source_id) const noexcept {
        auto it = sources.find(source_id);
        if (it != sources.end()) {
            return it->second;
        }
        return default_source_config;
    }
};

class TimestampConfigLoader {
public:
    static sources::Result<TimestampNormalizationConfig> load_from_file(const std::string& file_path);
    static sources::Result<TimestampNormalizationConfig> load_from_json(
        const nlohmann::json& j,
        const std::string& context = "timestamp_normalization.json");
};

} // namespace lob::ingestion::timestamps
