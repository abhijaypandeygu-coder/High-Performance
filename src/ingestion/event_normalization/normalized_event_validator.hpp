#pragma once

#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/instrument_reference.hpp"
#include "ingestion/event_normalization/mapping_profile.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"

namespace lob::ingestion::event_normalization {

struct EventValidationResult {
    bool ok{false};
    std::vector<NormalizationError> errors;
    std::vector<NormalizationWarning> warnings;
};

class NormalizedEventValidator {
public:
    [[nodiscard]] static EventValidationResult validate(
        const NormalizedMarketEvent& event,
        const InstrumentReference* instrument = nullptr,
        const MappingProfile* profile = nullptr);

    [[nodiscard]] static EventValidationResult validate_payload(
        CanonicalEventType event_type,
        const EventPayload& payload,
        const InstrumentReference* instrument = nullptr,
        const MappingProfile* profile = nullptr);
};

} // namespace lob::ingestion::event_normalization
