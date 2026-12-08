#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"

namespace lob::ingestion::event_normalization {

struct NormalizedSideResult {
    bool ok{false};
    SideContext context{SideContext::OrderSide};
    CanonicalSide canonical_side{CanonicalSide::Unknown};
    AggressorSide aggressor_side{AggressorSide::Unknown};
    std::string original_value;
    std::optional<NormalizationError> error;
    std::vector<NormalizationWarning> warnings;
};

class SideNormalizer {
public:
    [[nodiscard]] static NormalizedSideResult normalize_order_side(
        std::string_view raw_side,
        const MappingProfile& profile);

    [[nodiscard]] static NormalizedSideResult normalize_book_side(
        std::string_view raw_side,
        const MappingProfile& profile);

    [[nodiscard]] static NormalizedSideResult normalize_aggressor_side(
        std::string_view raw_aggressor,
        const MappingProfile& profile,
        bool allow_unknown = true);

    [[nodiscard]] static NormalizedSideResult normalize(
        std::string_view raw_value,
        SideContext context,
        const MappingProfile& profile,
        bool allow_unknown_aggressor = true);
};

} // namespace lob::ingestion::event_normalization
