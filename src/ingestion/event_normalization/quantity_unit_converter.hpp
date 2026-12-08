#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/instrument_reference.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/validation/engine/decimal_value.hpp"

namespace lob::ingestion::event_normalization {

struct QuantityUnitResult {
    bool ok{false};
    std::int64_t quantity_units{0};
    validation::DecimalValue normalized_quantity{};
    QuantityRepresentation representation{QuantityRepresentation::Integer};
    std::uint8_t quantity_scale{0};
    bool contract_multiplier_applied{false};
    bool aggregate_exemption_applied{false};
    std::string original_value;
    std::optional<NormalizationError> error;
    std::vector<NormalizationWarning> warnings;
};

class QuantityUnitConverter {
public:
    [[nodiscard]] static QuantityUnitResult convert(
        std::string_view raw_quantity,
        CanonicalEventType event_type,
        const InstrumentReference& instrument,
        const QuantityFieldConfig& config,
        bool is_aggregate = false);

    [[nodiscard]] static QuantityUnitResult convert(
        std::string_view raw_quantity,
        CanonicalEventType event_type,
        const InstrumentReference& instrument,
        const MappingProfile& profile,
        bool is_aggregate = false);

    [[nodiscard]] static QuantityUnitResult convert_integer(
        std::int64_t raw_quantity,
        CanonicalEventType event_type,
        const InstrumentReference& instrument,
        const QuantityFieldConfig& config,
        bool is_aggregate = false);

    [[nodiscard]] static QuantityUnitResult convert_decimal(
        const validation::DecimalValue& quantity,
        CanonicalEventType event_type,
        const InstrumentReference& instrument,
        const QuantityFieldConfig& config,
        std::string_view original_value = {},
        bool is_aggregate = false);

    [[nodiscard]] static std::string units_to_decimal_string(
        std::int64_t quantity_units,
        std::uint8_t quantity_scale);
};

} // namespace lob::ingestion::event_normalization
