#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/validation/engine/decimal_value.hpp"
#include "ingestion/validation/engine/validation_report.hpp"

namespace lob::ingestion::validation {

enum class FieldRequirement {
    Required,
    Optional,
    Conditional
};

enum class TimestampFormat {
    UnixSeconds,
    UnixMilliseconds,
    UnixMicroseconds,
    UnixNanoseconds,
    Iso8601
};

struct EventSchema {
    CanonicalEventAction canonical_action{CanonicalEventAction::Unknown};
    std::string action_name;

    FieldRequirement instrument{FieldRequirement::Required};
    FieldRequirement timestamp{FieldRequirement::Required};
    FieldRequirement side{FieldRequirement::Required};
    FieldRequirement price{FieldRequirement::Required};
    FieldRequirement quantity{FieldRequirement::Required};
    FieldRequirement order_id{FieldRequirement::Optional};
    FieldRequirement sequence{FieldRequirement::Optional};

    bool require_positive_quantity{true};
    bool enforce_lot_size{true};
    bool enforce_tick_size{true};
    bool is_aggregate_depth{false};
};

struct InstrumentRule {
    std::string instrument_id;
    std::string asset_class{"EQUITY"};
    std::string rule_version{"1.0"};

    std::string tick_size_str{"0.01"};
    std::optional<DecimalValue> tick_size;

    std::string lot_size_str{"1"};
    std::optional<DecimalValue> lot_size;

    std::optional<DecimalValue> min_price;
    std::optional<DecimalValue> max_price;
    std::optional<DecimalValue> min_quantity;
    std::optional<DecimalValue> max_quantity;

    bool require_positive_price{true};
    bool allow_fractional_quantity{false};
    std::uint8_t max_price_precision{8};
    std::uint8_t max_quantity_precision{4};
};

} // namespace lob::ingestion::validation
