#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/validation/engine/decimal_value.hpp"

namespace lob::ingestion::event_normalization {

struct NormalizedPriceResult {
    bool ok{false};
    validation::DecimalValue value{};
    PriceRepresentation representation{PriceRepresentation::DecimalString};
    std::string original_value;
    std::uint8_t original_scale{0};
    std::optional<NormalizationError> error;
    std::vector<NormalizationWarning> warnings;
};

class PriceNormalizer {
public:
    [[nodiscard]] static NormalizedPriceResult normalize(
        std::string_view raw_price,
        const PriceFieldConfig& config);

    [[nodiscard]] static NormalizedPriceResult normalize(
        std::string_view raw_price,
        const MappingProfile& profile);

    [[nodiscard]] static NormalizedPriceResult normalize_integer(
        std::int64_t raw_price,
        const PriceFieldConfig& config);

    [[nodiscard]] static NormalizedPriceResult normalize_scaled_integer(
        std::int64_t scaled_price,
        std::int32_t scale,
        const PriceFieldConfig& config);

    [[nodiscard]] static NormalizedPriceResult normalize_fixed_point(
        std::int64_t fixed_price,
        std::int32_t scale,
        const PriceFieldConfig& config);

    [[nodiscard]] static NormalizedPriceResult normalize_double(
        double raw_price,
        const PriceFieldConfig& config);
};

} // namespace lob::ingestion::event_normalization
