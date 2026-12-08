#include "matching_engine/limit_order_matching/limit_order_matcher.hpp"

#include <algorithm>

namespace lob::matching_engine::limit_order_matching {

LimitOrderMatcher::LimitOrderMatcher(
    order_book::validation::InvariantValidationPolicy validation_policy) noexcept
    : validation_policy_(validation_policy) {}

bool LimitOrderMatcher::has_sufficient_fok_liquidity(
    const IncomingLimitOrder& order,
    const order_book::sides::BidSide& bids,
    const order_book::sides::AskSide& asks) const noexcept {
    order_book::core::Quantity available = 0;

    if (order.side == order_book::sides::BookSide::Bid) {
        for (const auto& [price, lvl] : asks) {
            if (price > order.limit_price) {
                break;
            }
            if (__builtin_add_overflow(available, lvl.aggregate_quantity, &available)) {
                return true;
            }
            if (available >= order.original_quantity) {
                return true;
            }
        }
    } else {
        for (const auto& [price, lvl] : bids) {
            if (price < order.limit_price) {
                break;
            }
            if (__builtin_add_overflow(available, lvl.aggregate_quantity, &available)) {
                return true;
            }
            if (available >= order.original_quantity) {
                return true;
            }
        }
    }

    return available >= order.original_quantity;
}

MatchingResult LimitOrderMatcher::match(
    const IncomingLimitOrder& order,
    order_book::sides::BidSide& bids,
    order_book::sides::AskSide& asks,
    order_book::queues::OrderQueueManager& queue_mgr,
    order_book::snapshot::BookStateVersionManager& version_mgr) {
    MatchingResult res;
    res.incoming_order_id = order.order_id;
    res.original_quantity = order.original_quantity;
    res.residual_quantity = order.original_quantity;

    if (order.order_id == 0) {
        res.status = MatchingStatus::RejectedInvalidOrder;
        res.error_message = "Order ID must be non-zero";
        return res;
    }
    if (order.original_quantity == 0) {
        res.status = MatchingStatus::RejectedInvalidOrder;
        res.error_message = "Original quantity must be positive";
        return res;
    }
    if (queue_mgr.index().contains(order.order_id)) {
        res.status = MatchingStatus::RejectedInvalidOrder;
        res.error_message = "Duplicate active order ID";
        return res;
    }
    if (order.tick_size <= 0 || (order.limit_price % order.tick_size) != 0) {
        res.status = MatchingStatus::RejectedInvalidPrice;
        res.error_message = "Limit price is not aligned with tick_size";
        return res;
    }

    if (order.time_in_force == TimeInForce::FOK &&
        !has_sufficient_fok_liquidity(order, bids, asks)) {
        res.status = MatchingStatus::RejectedInsufficientLiquidityFok;
        res.residual_cancelled = true;
        res.error_message = "Insufficient liquidity within limit price for FOK order";
        return res;
    }

    order_book::core::Quantity remaining = order.original_quantity;
    const auto opposing_side = (order.side == order_book::sides::BookSide::Bid)
        ? order_book::sides::BookSide::Ask
        : order_book::sides::BookSide::Bid;

    while (remaining > 0) {
        const auto best_price_opt = (order.side == order_book::sides::BookSide::Bid)
            ? asks.best_ask()
            : bids.best_bid();
        if (!best_price_opt.has_value()) {
            break;
        }

        const auto exec_price = *best_price_opt;
        const bool crosses = (order.side == order_book::sides::BookSide::Bid)
            ? (exec_price <= order.limit_price)
            : (exec_price >= order.limit_price);
        if (!crosses) {
            break;
        }

        const auto head_opt = queue_mgr.level_head(opposing_side, exec_price);
        if (!head_opt.has_value()) {
            res.status = MatchingStatus::InternalError;
            res.error_message = "Best opposing price level has no FIFO head";
            return res;
        }

        const auto resting_handle_opt = queue_mgr.handle_for(head_opt->order_id);
        if (!resting_handle_opt.has_value()) {
            res.status = MatchingStatus::InternalError;
            res.error_message = "Resting head order missing from OrderIndex";
            return res;
        }

        const auto fill_qty = std::min(remaining, head_opt->remaining_quantity);
        const auto fill_res = queue_mgr.apply_fill(*resting_handle_opt, fill_qty);
        if (!fill_res.ok()) {
            res.status = MatchingStatus::InternalError;
            res.error_message = fill_res.message;
            return res;
        }

        version_mgr.commit_mutation();
        remaining -= fill_qty;
        res.executed_quantity += fill_qty;
        res.fills.push_back(PendingFill{
            order.order_id,
            head_opt->order_id,
            order.side,
            exec_price,
            fill_qty,
            next_match_seq_++
        });
    }

    res.residual_quantity = remaining;

    if (remaining == 0) {
        res.status = MatchingStatus::Filled;
    } else if (order.time_in_force == TimeInForce::GTC) {
        const order_book::queues::RestingOrder resting{
            order.order_id,
            order.limit_price,
            order.original_quantity,
            remaining,
            order.side,
            order_book::queues::PriorityKey{order.arrival_sequence, 0}
        };
        const auto ins_res = queue_mgr.insert_order(resting);
        if (!ins_res.ok()) {
            res.status = MatchingStatus::InternalError;
            res.error_message = ins_res.message;
            return res;
        }
        version_mgr.commit_mutation();
        res.rested = true;
        res.resting_handle = ins_res.handle;
        res.status = (res.executed_quantity > 0)
            ? MatchingStatus::PartiallyFilledResting
            : MatchingStatus::Resting;
    } else {
        // IOC (or FOK fallback, though FOK preflight prevents partial execution)
        res.residual_cancelled = true;
        res.status = (res.executed_quantity > 0)
            ? MatchingStatus::PartiallyFilledCancelled
            : MatchingStatus::CancelledNoLiquidity;
    }

    if (order_book::validation::BookInvariantValidator::should_validate_on_mutation(
            validation_policy_, version_mgr.current_version())) {
        order_book::validation::BookInvariantValidator validator;
        const auto val = validator.validate_full(
            bids, asks, queue_mgr, version_mgr.current_version(), order.instrument_id);
        if (!val.valid && validation_policy_.stop_on_critical_failure) {
            res.status = MatchingStatus::InternalError;
            res.error_message = "Post-matching book invariant validation failed";
        }
    }

    return res;
}

} // namespace lob::matching_engine::limit_order_matching
