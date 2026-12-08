#pragma once

#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/instrument_reference.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "ingestion/sources/common/raw_market_record.hpp"

namespace lob::ingestion::event_normalization {

struct CancelOrderMappingResult {
    bool ok{false};
    CancelOrderEvent event{};
    std::vector<NormalizationError> errors;
    std::vector<NormalizationWarning> warnings;
};

class CancelOrderMapper {
public:
    [[nodiscard]] static CancelOrderMappingResult map(
        const sources::RawMarketRecord& record,
        const InstrumentReference& instrument,
        const MappingProfile& profile);
};

} // namespace lob::ingestion::event_normalization
