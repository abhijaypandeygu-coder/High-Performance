#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/validation/schema/schema_definition.hpp"

namespace lob::ingestion::validation {

enum class PolicyAction {
    Reject,
    Quarantine,
    RequiresReview
};

struct ValidationSwitches {
    bool required_fields{true};
    bool data_types{true};
    bool price_range{true};
    bool quantity_range{true};
    bool side_validation{true};
    bool event_action_validation{true};
    bool tick_size_validation{true};
    bool lot_size_validation{true};
    bool cross_field_validation{true};
};

struct ValidationPolicies {
    PolicyAction unknown_event_action{PolicyAction::Reject};
    PolicyAction unknown_side{PolicyAction::Reject};
    PolicyAction missing_tick_size{PolicyAction::Reject};
    PolicyAction missing_lot_size{PolicyAction::Reject};
    PolicyAction malformed_record{PolicyAction::Quarantine};
    bool collect_all_errors{true};
    bool require_internal_instrument_id{false};
    bool case_sensitive_aliases{false};
};

struct QuarantineConfig {
    bool enabled{true};
    std::string format{"jsonl"};
    std::string path{"./data/quarantine/"};
    bool preserve_raw_record{true};
    std::uint32_t retention_days{90};
};

struct ValidationConfig {
    std::string schema_version{"1.0"};
    ValidationSwitches switches;
    ValidationPolicies policies;
    QuarantineConfig quarantine;
    std::vector<TimestampFormat> accepted_timestamp_formats{
        TimestampFormat::UnixNanoseconds,
        TimestampFormat::UnixMicroseconds,
        TimestampFormat::UnixMilliseconds,
        TimestampFormat::UnixSeconds
    };
};

class ValidationConfigLoader {
public:
    static sources::Result<ValidationConfig> load_from_file(const std::string& file_path);
    static sources::Result<ValidationConfig> load_from_json(const nlohmann::json& j,
                                                            const std::string& context = "validation.json");
};

} // namespace lob::ingestion::validation
