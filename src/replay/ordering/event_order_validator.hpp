#pragma once

#include <cstdint>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/event_tie_breaker.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_diagnostics.hpp"
#include "replay/ordering/ordering_policy.hpp"
#include "replay/ordering/source_priority_resolver.hpp"

namespace lob::replay::ordering {

class EventOrderValidator {
public:
    [[nodiscard]] bool validate_pre_order(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const OrderingConfiguration& config,
        const SourcePriorityResolver& priority_resolver,
        OrderingDiagnosticsCollector& diagnostics) const;

    [[nodiscard]] bool validate_post_order(
        const std::vector<OrderingKeyEntry>& ordered_entries,
        const OrderingConfiguration& config,
        const EventTieBreaker& tie_breaker,
        OrderingDiagnosticsCollector& diagnostics) const;
};

} // namespace lob::replay::ordering
