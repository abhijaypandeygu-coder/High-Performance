#pragma once

#include <cstdint>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_policy.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::ordering {

class DeterministicSequenceAssigner {
public:
    explicit DeterministicSequenceAssigner(std::uint64_t initial_ordinal = 0) noexcept;

    [[nodiscard]] std::uint64_t initial_ordinal() const noexcept;

    void assign(std::vector<OrderingDecision>& decisions) const noexcept;

    void assign(
        const std::vector<OrderingKeyEntry>& ordered_entries,
        std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& ordered_events,
        std::vector<OrderingDecision>& decisions) const;

private:
    std::uint64_t initial_ordinal_{0};
};

} // namespace lob::replay::ordering
