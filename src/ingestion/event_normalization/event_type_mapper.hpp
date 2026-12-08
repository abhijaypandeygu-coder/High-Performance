#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/sources/common/raw_market_record.hpp"

namespace lob::ingestion::event_normalization {

struct EventTypeMappingResult {
    bool ok{false};
    CanonicalEventType event_type{CanonicalEventType::Unknown};
    std::string raw_event_type;
    std::optional<NormalizationError> error;
    std::vector<NormalizationWarning> warnings;
};

class EventTypeMapper {
public:
    [[nodiscard]] static EventTypeMappingResult map(
        std::string_view raw_event_type,
        const MappingProfile& profile);

    [[nodiscard]] static EventTypeMappingResult map_record(
        const sources::RawMarketRecord& record,
        const MappingProfile& profile);
};

} // namespace lob::ingestion::event_normalization
