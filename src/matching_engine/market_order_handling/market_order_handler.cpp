#include "matching_engine/market_order_handling/market_order_handler.hpp"

#include <algorithm>
#include <limits>
#include <optional>

namespace lob::matching_engine::market_order_handling {

MarketOrderHandler::MarketOrderHandler(
    order_book::validation::InvariantValidationPolicy validation_policy) noexcept
    : validation_policy_(validation_policy) {}

MarketExecutionResult MarketOrderHandler::execute(
    const MarketOrderRequest& request,
    order_book::sides::BidSide& bids,
    order_book::sides::AskSide& asks,
    order_book::queues::OrderQueueManager& queue_mgr,
    order_book::snapshot::BookStateVersionManager& version_mgr) {
    MarketExecutionResult res;
    res.incoming_order_id = request.order_id;
    res.instrument_id = request.instrument_id;
    res.side = request.side;
    res.requested_quantity = request.requested_quantity;
    res.remaining_quantity = request.requested_quantity;

    if (request.order_id == 0 || request.requested_quantity == 0) {
        res.status = MarketExecutionStatus::Rejected;
        res.termination_reason = TerminationReason::InvalidRequest;
        res.error_message = "Market order requires non-zero order_id and positive quantity";
        return res;
    }
    if (queue_mgr.index().contains(request.order_id)) {
        res.status = MarketExecutionStatus::Rejected;
        res.termination_reason = TerminationReason::InvalidRequest;
        res.error_message = "Duplicate active order ID";
        return res;
    }

    const auto opposing_side = (request.side == order_book::sides::BookSide::Bid)
        ? order_book::sides::BookSide::Ask
        : order_book::sides::BookSide::Bid;

    order_book::core::Quantity remaining = request.requested_quantity;
    std::optional<order_book::core::PriceTick> last_price;
    __int128 notional_accum = 0;

    while (remaining > 0) {
        const auto best_price_opt = (request.side == order_book::sides::BookSide::Bid)
            ? asks.best_ask()
            : bids.best_bid();
        if (!best_price_opt.has_value()) {
            break;
        }

        const auto exec_price = *best_price_opt;
        const auto head_opt = queue_mgr.level_head(opposing_side, exec_price);
        if (!head_opt.has_value()) {
            res.status = MarketExecutionStatus::Interrupted;
            res.termination_reason = TerminationReason::VenuePolicyStop;
            res.error_message = "Best opposing price level has no FIFO head";
            return res;
        }

        const auto handle_opt = queue_mgr.handle_for(head_opt->order_id);
        if (!handle_opt.has_value()) {
            res.status = MarketExecutionStatus::Interrupted;
            res.termination_reason = TerminationReason::VenuePolicyStop;
            res.error_message = "Resting head order missing from OrderIndex";
            return res;
        }

        const auto fill_qty = std::min(remaining, head_opt->remaining_quantity);
        const bool resting_fully_consumed = (fill_qty == head_opt->remaining_quantity);
        const auto fill_res = queue_mgr.apply_fill(*handle_opt, fill_qty);
        if (!fill_res.ok()) {
            res.status = MarketExecutionStatus::Interrupted;
            res.termination_reason = TerminationReason::VenuePolicyStop;
            res.error_message = fill_res.message;
            return res;
        }

        version_mgr.commit_mutation();
        if (!last_price.has_value() || *last_price != exec_price) {
            ++res.price_levels_consumed;
            last_price = exec_price;
        }
        if (resting_fully_consumed) {
            ++res.resting_orders_consumed;
        }

        notional_accum += static_cast<__int128>(exec_price) * static_cast<__int128>(fill_qty);
        remaining -= fill_qty;
        res.executed_quantity += fill_qty;
        res.fills.push_back(limit_order_matching::PendingFill{
            request.order_id,
            head_opt->order_id,
            request.side,
            exec_price,
            fill_qty,
            next_match_seq_++
        });
    }

    res.fill_count = res.fills.size();
    res.remaining_quantity = remaining;

    if (res.executed_quantity > 0) {
        res.vwap.available = true;
        res.vwap.quantity_denominator = res.executed_quantity;
        if (notional_accum > static_cast<__int128>(std::numeric_limits<std::int64_t>::max()) ||
            notional_accum < static_cast<__int128>(std::numeric_limits<std::int64_t>::min())) {
            res.vwap.overflowed = true;
        } else {
            res.vwap.notional_numerator = static_cast<std::int64_t>(notional_accum);
        }
    }

    if (remaining == 0) {
        res.status = MarketExecutionStatus::Filled;
        res.termination_reason = TerminationReason::QuantityFilled;
    } else if (res.executed_quantity == 0) {
        if (request.remainder_decision == RemainderDecision::RejectIfUnfilled) {
            res.status = MarketExecutionStatus::Rejected;
            res.termination_reason = TerminationReason::NoOpposingLiquidity;
        } else {
            res.cancelled_quantity = remaining;
            res.status = MarketExecutionStatus::Unfilled;
            res.termination_reason = TerminationReason::NoOpposingLiquidity;
        }
    } else {
        res.cancelled_quantity = remaining;
        res.status = MarketExecutionStatus::CancelledRemainder;
        res.termination_reason = TerminationReason::LiquidityExhausted;
    }

    if (order_book::validation::BookInvariantValidator::should_validate_on_mutation(
            validation_policy_, version_mgr.current_version())) {
        order_book::validation::BookInvariantValidator validator;
        const auto val = validator.validate_full(
            bids, asks, queue_mgr, version_mgr.current_version(), request.instrument_id);
        if (!val.valid && validation_policy_.stop_on_critical_failure) {
            res.status = MarketExecutionStatus::Interrupted;
            res.error_message = "Post-market-execution book invariant validation failed";
        }
    }

    return res;
}

} // namespace lob::matching_engine::market_order_handling
