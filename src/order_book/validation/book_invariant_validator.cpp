#include "order_book/validation/book_invariant_validator.hpp"

#include <memory>
#include <unordered_set>

#include "order_book/queues/order_queue.hpp"

namespace lob::order_book::validation {

namespace {

InvariantIssue make_issue(
    InvariantId id,
    InvariantSeverity sev,
    const std::string& inst,
    std::optional<sides::BookSide> side,
    std::optional<core::PriceTick> price,
    std::optional<core::OrderId> order_id,
    std::string expected_val,
    std::string actual_val,
    std::string msg,
    std::uint64_t ver) {
    return InvariantIssue{
        id, sev, inst, side, price, order_id,
        std::move(expected_val), std::move(actual_val), std::move(msg), ver
    };
}

void validate_single_level_impl(
    const sides::PriceLevel& lvl,
    core::PriceTick map_key_price,
    sides::BookSide expected_side,
    const queues::OrderIndex* index,
    std::unordered_set<core::OrderId>& global_seen_orders,
    core::Quantity& side_total_qty,
    bool& side_overflow,
    std::uint64_t ver,
    const std::string& inst,
    InvariantValidationResult& res) {
    if (lvl.price != map_key_price) {
        res.record_fail(make_issue(
            InvariantId::LevelPriceMismatch, InvariantSeverity::Critical, inst, expected_side,
            map_key_price, std::nullopt, std::to_string(map_key_price),
            std::to_string(lvl.price), "Level stored price mismatches map key", ver));
    } else {
        res.record_pass();
    }

    if (lvl.side != expected_side) {
        res.record_fail(make_issue(
            InvariantId::LevelSideMismatch, InvariantSeverity::Critical, inst, expected_side,
            map_key_price, std::nullopt, sides::to_string(expected_side),
            sides::to_string(lvl.side), "Level side mismatches owning side container", ver));
    } else {
        res.record_pass();
    }

    // Empty active level check
    if (lvl.aggregate_quantity == 0 || lvl.order_count == 0 || !lvl.queue || lvl.queue->empty()) {
        res.record_fail(make_issue(
            InvariantId::EmptyActivePriceLevel, InvariantSeverity::Error, inst, expected_side,
            map_key_price, std::nullopt, "non-empty active level",
            "qty=" + std::to_string(lvl.aggregate_quantity) +
                " count=" + std::to_string(lvl.order_count),
            "Active price level is empty or has no queue entries", ver));
    } else {
        res.record_pass();
    }

    if (!lvl.queue) {
        return;
    }

    auto q = std::static_pointer_cast<const queues::OrderQueue>(lvl.queue);
    const std::size_t q_size = q->size();
    if (q_size != lvl.order_count) {
        res.record_fail(make_issue(
            InvariantId::OrderCountMismatch, InvariantSeverity::Error, inst, expected_side,
            map_key_price, std::nullopt, std::to_string(q_size),
            std::to_string(lvl.order_count), "Stored order_count mismatches queue size", ver));
    } else {
        res.record_pass();
    }

    core::Quantity recomputed_qty = 0;
    bool level_overflow = false;
    std::size_t visited = 0;
    const std::size_t max_steps = q_size + 1;
    std::optional<queues::PriorityKey> prev_prio;
    core::OrderId first_id = 0;
    core::OrderId last_id = 0;

    for (const auto& ord : *q) {
        if (++visited > max_steps) {
            res.record_fail(make_issue(
                InvariantId::QueueCycleDetected, InvariantSeverity::Critical, inst, expected_side,
                map_key_price, ord.order_id, std::to_string(q_size),
                std::to_string(visited), "Queue traversal exceeded stored size", ver));
            break;
        }
        if (visited == 1) {
            first_id = ord.order_id;
        }
        last_id = ord.order_id;

        if (ord.remaining_quantity == 0) {
            res.record_fail(make_issue(
                InvariantId::ZeroOrInvalidOrderQuantity, InvariantSeverity::Error, inst,
                expected_side, map_key_price, ord.order_id, "> 0", "0",
                "Active resting order has zero remaining quantity", ver));
        } else {
            res.record_pass();
        }

        if (ord.side != expected_side) {
            res.record_fail(make_issue(
                InvariantId::OrderSideMismatch, InvariantSeverity::Critical, inst, expected_side,
                map_key_price, ord.order_id, sides::to_string(expected_side),
                sides::to_string(ord.side), "Order side mismatches price level side", ver));
        } else {
            res.record_pass();
        }

        if (ord.price != map_key_price) {
            res.record_fail(make_issue(
                InvariantId::OrderPriceMismatch, InvariantSeverity::Critical, inst, expected_side,
                map_key_price, ord.order_id, std::to_string(map_key_price),
                std::to_string(ord.price), "Order price mismatches price level price", ver));
        } else {
            res.record_pass();
        }

        if (!global_seen_orders.insert(ord.order_id).second) {
            res.record_fail(make_issue(
                InvariantId::DuplicateOrderReference, InvariantSeverity::Critical, inst,
                expected_side, map_key_price, ord.order_id, "unique order_id",
                std::to_string(ord.order_id), "Order appears multiple times in book", ver));
        } else {
            res.record_pass();
        }

        if (prev_prio.has_value() && ord.priority < *prev_prio) {
            res.record_fail(make_issue(
                InvariantId::FifoPriorityViolation, InvariantSeverity::Error, inst, expected_side,
                map_key_price, ord.order_id, ">= previous priority",
                "out-of-order priority", "FIFO priority sequence decreased within queue", ver));
        } else {
            res.record_pass();
        }
        prev_prio = ord.priority;

        if (index != nullptr) {
            if (!index->contains(ord.order_id)) {
                res.record_fail(make_issue(
                    InvariantId::OrphanedOrder, InvariantSeverity::Critical, inst, expected_side,
                    map_key_price, ord.order_id, "present in OrderIndex", "missing",
                    "Queued order missing from global OrderIndex", ver));
            } else {
                res.record_pass();
            }
        }

        if (__builtin_add_overflow(recomputed_qty, ord.remaining_quantity, &recomputed_qty)) {
            level_overflow = true;
        }
    }

    if (visited != q_size) {
        res.record_fail(make_issue(
            InvariantId::QueueSizeMismatch, InvariantSeverity::Critical, inst, expected_side,
            map_key_price, std::nullopt, std::to_string(q_size), std::to_string(visited),
            "Queue visited count mismatches stored queue size", ver));
    } else {
        res.record_pass();
    }

    if (q_size > 0) {
        const auto h = q->head();
        const auto t = q->tail();
        if (!h.has_value() || h->order_id != first_id) {
            res.record_fail(make_issue(
                InvariantId::QueueHeadMismatch, InvariantSeverity::Critical, inst, expected_side,
                map_key_price, first_id, std::to_string(first_id),
                h ? std::to_string(h->order_id) : "null", "Queue head mismatch", ver));
        } else {
            res.record_pass();
        }
        if (!t.has_value() || t->order_id != last_id) {
            res.record_fail(make_issue(
                InvariantId::QueueTailMismatch, InvariantSeverity::Critical, inst, expected_side,
                map_key_price, last_id, std::to_string(last_id),
                t ? std::to_string(t->order_id) : "null", "Queue tail mismatch", ver));
        } else {
            res.record_pass();
        }
    }

    if (level_overflow) {
        res.record_fail(make_issue(
            InvariantId::AggregateOverflow, InvariantSeverity::Critical, inst, expected_side,
            map_key_price, std::nullopt, "no uint64 overflow", "overflow",
            "Per-level aggregate quantity overflow during recomputation", ver));
    } else if (recomputed_qty != lvl.aggregate_quantity) {
        res.record_fail(make_issue(
            InvariantId::AggregateDepthMismatch, InvariantSeverity::Error, inst, expected_side,
            map_key_price, std::nullopt, std::to_string(recomputed_qty),
            std::to_string(lvl.aggregate_quantity),
            "Stored aggregate_quantity mismatches sum of queue orders", ver));
    } else {
        res.record_pass();
    }

    if (__builtin_add_overflow(side_total_qty, lvl.aggregate_quantity, &side_total_qty)) {
        side_overflow = true;
    }
}

template <typename Side>
void validate_side_impl(
    const Side& side,
    sides::BookSide expected_side,
    const queues::OrderIndex* index,
    std::unordered_set<core::OrderId>& global_seen_orders,
    std::uint64_t ver,
    const std::string& inst,
    InvariantValidationResult& res) {
    core::Quantity side_total_qty = 0;
    bool side_overflow = false;
    std::optional<core::PriceTick> prev_price;
    std::optional<core::PriceTick> first_price;

    for (const auto& [price, lvl] : side) {
        if (!first_price.has_value()) {
            first_price = price;
        }
        if (prev_price.has_value()) {
            const bool ordered = (expected_side == sides::BookSide::Bid)
                ? (*prev_price > price)
                : (*prev_price < price);
            if (!ordered) {
                res.record_fail(make_issue(
                    expected_side == sides::BookSide::Bid
                        ? InvariantId::BidPriceOrdering
                        : InvariantId::AskPriceOrdering,
                    InvariantSeverity::Critical, inst, expected_side, price, std::nullopt,
                    expected_side == sides::BookSide::Bid ? "< prev" : "> prev",
                    std::to_string(price), "Side price-level ordering violated", ver));
            } else {
                res.record_pass();
            }
        }
        prev_price = price;

        validate_single_level_impl(
            lvl, price, expected_side, index, global_seen_orders,
            side_total_qty, side_overflow, ver, inst, res);
    }

    if (side_overflow) {
        res.record_fail(make_issue(
            InvariantId::AggregateOverflow, InvariantSeverity::Critical, inst, expected_side,
            std::nullopt, std::nullopt, "no uint64 overflow", "overflow",
            "Total side visible depth overflow", ver));
    } else {
        res.record_pass();
    }
}

} // namespace

InvariantValidationResult BookInvariantValidator::validate_full(
    const sides::BidSide& bids,
    const sides::AskSide& asks,
    const queues::OrderQueueManager& queue_mgr,
    std::uint64_t book_state_version,
    const std::string& instrument_id) const {
    InvariantValidationResult res;
    std::unordered_set<core::OrderId> seen_orders;

    validate_side_impl(
        bids, sides::BookSide::Bid, &queue_mgr.index(), seen_orders,
        book_state_version, instrument_id, res);
    validate_side_impl(
        asks, sides::BookSide::Ask, &queue_mgr.index(), seen_orders,
        book_state_version, instrument_id, res);

    // Best bid & best ask consistency
    if (!bids.empty()) {
        const auto bb = bids.best_bid();
        if (!bb.has_value() || *bb != bids.begin()->first) {
            res.record_fail(make_issue(
                InvariantId::BestBidMismatch, InvariantSeverity::Critical, instrument_id,
                sides::BookSide::Bid, bids.begin()->first, std::nullopt,
                std::to_string(bids.begin()->first),
                bb ? std::to_string(*bb) : "null", "Best bid mismatches highest bid",
                book_state_version));
        } else {
            res.record_pass();
        }
    }
    if (!asks.empty()) {
        const auto ba = asks.best_ask();
        if (!ba.has_value() || *ba != asks.begin()->first) {
            res.record_fail(make_issue(
                InvariantId::BestAskMismatch, InvariantSeverity::Critical, instrument_id,
                sides::BookSide::Ask, asks.begin()->first, std::nullopt,
                std::to_string(asks.begin()->first),
                ba ? std::to_string(*ba) : "null", "Best ask mismatches lowest ask",
                book_state_version));
        } else {
            res.record_pass();
        }
    }

    // Validate every entry in OrderIndex resolves to a valid queued order
    for (const auto& [order_id, loc] : queue_mgr.index().entries()) {
        if (!loc.queue || !loc.queue->contains(order_id) ||
            loc.queue->side() != loc.side || loc.queue->price() != loc.price) {
            res.record_fail(make_issue(
                InvariantId::InvalidOrderReference, InvariantSeverity::Critical, instrument_id,
                loc.side, loc.price, order_id, "valid queued order", "missing or mismatched",
                "OrderIndex entry does not match target queue", book_state_version));
        } else {
            res.record_pass();
        }
    }

    return res;
}

InvariantValidationResult BookInvariantValidator::validate_level(
    const sides::BidSide& bids,
    const sides::AskSide& asks,
    sides::BookSide side,
    core::PriceTick price,
    std::uint64_t book_state_version,
    const std::string& instrument_id) const {
    InvariantValidationResult res;
    const sides::PriceLevel* lvl = (side == sides::BookSide::Bid)
        ? bids.find_level(price)
        : asks.find_level(price);
    if (!lvl) {
        res.record_fail(make_issue(
            InvariantId::EmptyActivePriceLevel, InvariantSeverity::Error, instrument_id,
            side, price, std::nullopt, "existing level", "not found",
            "Targeted price level not found", book_state_version));
        return res;
    }

    std::unordered_set<core::OrderId> seen_orders;
    core::Quantity total = 0;
    bool overflow = false;
    validate_single_level_impl(
        *lvl, price, side, nullptr, seen_orders, total, overflow,
        book_state_version, instrument_id, res);
    return res;
}

InvariantValidationResult BookInvariantValidator::validate_order(
    const queues::OrderQueueManager& queue_mgr,
    queues::OrderHandle handle,
    std::uint64_t book_state_version,
    const std::string& instrument_id) const {
    InvariantValidationResult res;
    queues::IndexedOrderLocation loc;
    const auto err = queue_mgr.index().resolve(handle, loc);
    if (err != queues::OrderQueueError::None) {
        res.record_fail(make_issue(
            InvariantId::InvalidOrderReference, InvariantSeverity::Critical, instrument_id,
            std::nullopt, std::nullopt, handle.order_id, "valid active handle",
            queues::to_string(err), "Order handle failed index resolution", book_state_version));
        return res;
    }
    res.record_pass();

    auto view = loc.queue->find(handle.order_id);
    if (!view.has_value() || view->remaining_quantity == 0) {
        res.record_fail(make_issue(
            InvariantId::InvalidOrderReference, InvariantSeverity::Critical, instrument_id,
            loc.side, loc.price, handle.order_id, "positive remaining qty in queue",
            "missing or zero", "Indexed order invalid in queue", book_state_version));
        return res;
    }
    res.record_pass();
    return res;
}

bool BookInvariantValidator::should_validate_on_mutation(
    const InvariantValidationPolicy& policy,
    std::uint64_t mutation_count) noexcept {
    switch (policy.mode) {
        case InvariantValidationMode::Disabled:
            return false;
        case InvariantValidationMode::Targeted:
        case InvariantValidationMode::Full:
            return policy.validate_after_mutation;
        case InvariantValidationMode::Periodic:
            return policy.validate_after_mutation &&
                   policy.periodic_interval > 0 &&
                   (mutation_count % policy.periodic_interval) == 0;
    }
    return false;
}

} // namespace lob::order_book::validation
