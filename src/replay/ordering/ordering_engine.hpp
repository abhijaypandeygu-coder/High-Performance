#pragma once

#include <cstdint>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/ordering/ordering_config.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::ordering {

class OrderingEngine {
public:
    explicit OrderingEngine(OrderingConfiguration config = {}, std::uint64_t initial_ordinal = 0);

    [[nodiscard]] const OrderingConfiguration& config() const noexcept;
    [[nodiscard]] std::uint64_t initial_ordinal() const noexcept;

    [[nodiscard]] OrderingResult order(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events) const;

private:
    OrderingConfiguration config_;
    std::uint64_t initial_ordinal_{0};
};

} // namespace lob::replay::ordering
