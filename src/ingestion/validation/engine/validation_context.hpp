#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "ingestion/validation/config/validation_config.hpp"
#include "ingestion/validation/engine/decimal_value.hpp"
#include "ingestion/validation/engine/validation_report.hpp"
#include "ingestion/validation/schema/schema_registry.hpp"

namespace lob::ingestion::validation {

struct ValidationContext {
    const ValidationConfig& config;
    const SchemaRegistry& schema_registry;
    std::string run_id{"default_run"};
};

// Mutable per-record state passed through the deterministic 10-stage pipeline
struct RecordValidationState {
    std::uint64_t record_index{0};
    std::string resolved_instrument_id;

    bool event_action_valid{false};
    CanonicalEventAction canonical_action{CanonicalEventAction::Unknown};
    std::string canonical_action_name;
    std::optional<EventSchema> event_schema;

    bool side_valid{false};
    CanonicalSide canonical_side{CanonicalSide::Unknown};

    bool price_parsed{false};
    std::optional<DecimalValue> parsed_price;

    bool quantity_parsed{false};
    std::optional<DecimalValue> parsed_quantity;

    bool timestamp_valid{false};
    std::optional<InstrumentRule> instrument_rule;
    std::optional<std::int64_t> calculated_price_ticks;
};

} // namespace lob::ingestion::validation
