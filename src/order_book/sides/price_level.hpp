#pragma once

#include <memory>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/levels/price_level_state.hpp"
#include "order_book/queues/order_queue_interface.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::sides {

/// Price level state stored in M03.01 BidSide / AskSide and managed by M03.02 PriceLevelManager.
struct PriceLevel {
    core::PriceTick price{0};
    BookSide side{BookSide::Bid};
    core::Quantity aggregate_quantity{0};
    core::OrderCount order_count{0};
    levels::PriceLevelState state{levels::PriceLevelState::Active};
    std::shared_ptr<queues::IOrderQueue> queue{nullptr};

    bool operator==(const PriceLevel& other) const noexcept {
        return price == other.price &&
               side == other.side &&
               aggregate_quantity == other.aggregate_quantity &&
               order_count == other.order_count &&
               state == other.state;
    }
};

} // namespace lob::order_book::sides
