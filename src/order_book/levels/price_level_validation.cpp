#include "order_book/levels/price_level_validation.hpp"

namespace lob::order_book::levels {

PriceLevelValidationResult PriceLevelValidator::validate(
    const sides::PriceLevel& level,
    sides::BookSide expected_side,
    core::PriceTick expected_price) {
    PriceLevelValidationResult res;
    res.valid = true;
    res.price = expected_price;
    res.side = expected_side;
    res.stored_quantity = level.aggregate_quantity;
    res.stored_order_count = level.order_count;

    if (level.price != expected_price) {
        res.valid = false;
        res.issues.push_back({PriceLevelError::InvalidPrice, "Level price key mismatch"});
    }
    if (level.side != expected_side) {
        res.valid = false;
        res.issues.push_back({PriceLevelError::InvalidSide, "Level side mismatch"});
    }
    if (level.state != PriceLevelState::Active) {
        res.valid = false;
        res.issues.push_back({PriceLevelError::InternalInvariantViolation, "Level is not Active"});
    }

    if (level.queue) {
        res.recomputed_quantity = level.queue->recompute_aggregate_quantity();
        res.recomputed_order_count = static_cast<core::OrderCount>(level.queue->size());

        if (res.stored_quantity != res.recomputed_quantity) {
            res.valid = false;
            res.issues.push_back({
                PriceLevelError::AggregateMismatch,
                "Stored aggregate_quantity does not match recomputed queue quantity"});
        }
        if (res.stored_order_count != res.recomputed_order_count) {
            res.valid = false;
            res.issues.push_back({
                PriceLevelError::QueueMismatch,
                "Stored order_count does not match queue size"});
        }
    } else {
        res.recomputed_quantity = level.aggregate_quantity;
        res.recomputed_order_count = level.order_count;
    }

    if (level.aggregate_quantity > 0 && level.order_count == 0) {
        res.valid = false;
        res.issues.push_back({
            PriceLevelError::InternalInvariantViolation,
            "Positive aggregate_quantity with zero order_count"});
    }

    return res;
}

} // namespace lob::order_book::levels
