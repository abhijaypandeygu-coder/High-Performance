#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::ordering {

struct TieBreakCandidate {
    const lob::ingestion::event_normalization::NormalizedMarketEvent* event{nullptr};
    std::int32_t source_priority{0};
    std::string session_id;
    std::uint64_t input_ordinal{0};
};

struct TieBreakComparison {
    int ordering{0}; // -1: lhs < rhs, 0: equivalent, +1: lhs > rhs
    std::string tie_break_reason;
};

class EventTieBreaker {
public:
    explicit EventTieBreaker(const OrderingConfiguration& config);

    [[nodiscard]] TieBreakComparison compare(
        const TieBreakCandidate& lhs,
        const TieBreakCandidate& rhs) const;

    [[nodiscard]] bool is_less(
        const TieBreakCandidate& lhs,
        const TieBreakCandidate& rhs) const;

private:
    std::vector<TieBreakerType> hierarchy_;
};

} // namespace lob::replay::ordering
