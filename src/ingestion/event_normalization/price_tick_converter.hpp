#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/instrument_reference.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/event_normalization/price_normalizer.hpp"
#include "ingestion/validation/engine/decimal_value.hpp"

namespace lob::ingestion::event_normalization {

struct PriceTickResult {
    bool ok{false};
    std::int64_t price_ticks{0};
    validation::DecimalValue normalized_price{};
    validation::DecimalValue tick_size{};
    std::string original_value;
    std::optional<NormalizationError> error;
    std::vector<NormalizationWarning> warnings;
};

class PriceTickConverter {
public:
    [[nodiscard]] static PriceTickResult convert(
        const validation::DecimalValue& price,
        const InstrumentReference& instrument,
        const PriceFieldConfig& config = {},
        std::string_view original_value = {});

    [[nodiscard]] static PriceTickResult convert(
        const NormalizedPriceResult& normalized_price,
        const InstrumentReference& instrument,
        const PriceFieldConfig& config = {});

    [[nodiscard]] static PriceTickResult normalize_and_convert(
        std::string_view raw_price,
        const InstrumentReference& instrument,
        const PriceFieldConfig& config);

    [[nodiscard]] static PriceTickResult normalize_and_convert(
        std::string_view raw_price,
        const InstrumentReference& instrument,
        const MappingProfile& profile);

    [[nodiscard]] static std::string ticks_to_decimal_string(
        std::int64_t price_ticks,
        const validation::DecimalValue& tick_size);

    [[nodiscard]] static std::optional<std::string> ticks_to_decimal_string(
        std::int64_t price_ticks,
        const InstrumentReference& instrument);
};

} // namespace lob::ingestion::event_normalization
