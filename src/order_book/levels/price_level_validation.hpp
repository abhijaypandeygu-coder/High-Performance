#pragma once

#include "order_book/core/price_tick.hpp"
#include "order_book/levels/price_level_state.hpp"
#include "order_book/sides/price_level.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::levels {

/// Validates stored price-level identity, lifecycle state, and consistency
/// with its attached M03.03 order queue.
class PriceLevelValidator {
public:
    static PriceLevelValidationResult validate(
        const sides::PriceLevel& level,
        sides::BookSide expected_side,
        core::PriceTick expected_price);
};

} // namespace lob::order_book::levels
