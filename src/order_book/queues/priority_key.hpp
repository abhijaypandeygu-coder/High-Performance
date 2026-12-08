#pragma once

#include <compare>
#include <cstdint>

namespace lob::order_book::queues {

/// Deterministic priority key for FIFO queue ordering.
/// Must be populated from authoritative upstream ordering/event metadata,
/// never from pointer addresses or wall-clock time.
struct PriorityKey {
    std::uint64_t primary_sequence{0};
    std::uint64_t secondary_sequence{0};

    constexpr auto operator<=>(const PriorityKey& other) const noexcept = default;
};

/// Configurable venue priority rules for order modifications/replacements.
struct VenuePriorityPolicy {
    bool retain_priority_on_qty_reduction{true};
    bool retain_priority_on_partial_fill{true};
    bool reset_priority_on_qty_increase{true};
    bool reset_priority_on_price_change{true};
};

} // namespace lob::order_book::queues
