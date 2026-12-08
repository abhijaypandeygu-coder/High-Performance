#pragma once

#include <string>
#include <vector>

#include "replay/ordering/ordering_policy.hpp"

namespace lob::replay::ordering {

class CompositeOrderingPolicy final : public IEventOrderingPolicy {
public:
    [[nodiscard]] std::string name() const override;

    [[nodiscard]] std::vector<OrderingKeyEntry> precompute_keys(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const OrderingConfiguration& config,
        const SourcePriorityResolver& priority_resolver,
        OrderingDiagnosticsCollector& diagnostics) const override;

    [[nodiscard]] bool compare(
        const OrderingKeyEntry& lhs,
        const OrderingKeyEntry& rhs,
        const EventTieBreaker& tie_breaker) const override;
};

} // namespace lob::replay::ordering
