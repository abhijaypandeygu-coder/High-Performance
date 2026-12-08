#include "matching_engine/fill_accounting/execution_accounting_engine.hpp"

#include <limits>

namespace lob::matching_engine::fill_accounting {

AccountingError ExecutionAccountingEngine::register_parent_order(
    order_book::core::OrderId parent_order_id,
    order_book::core::Quantity authorized_quantity) {
    if (parent_order_id == 0 || authorized_quantity == 0) {
        return AccountingError::ZeroOrInvalidQuantity;
    }
    if (parents_.find(parent_order_id) != parents_.end()) {
        return AccountingError::DuplicateOrderId;
    }
    ParentExecutionAccounting p;
    p.parent_order_id = parent_order_id;
    p.authorized_quantity = authorized_quantity;
    p.remaining_quantity = authorized_quantity;
    parents_.emplace(parent_order_id, p);
    return AccountingError::None;
}

AccountingError ExecutionAccountingEngine::register_order(
    order_book::core::OrderId order_id,
    order_book::core::Quantity requested_quantity,
    std::optional<order_book::core::OrderId> parent_order_id) {
    if (order_id == 0 || requested_quantity == 0) {
        return AccountingError::ZeroOrInvalidQuantity;
    }
    if (orders_.find(order_id) != orders_.end()) {
        return AccountingError::DuplicateOrderId;
    }
    if (parent_order_id.has_value()) {
        auto pit = parents_.find(*parent_order_id);
        if (pit == parents_.end()) {
            return AccountingError::ParentNotRegistered;
        }
        ++pit->second.child_order_count;
    }

    OrderExecutionAccounting acc;
    acc.order_id = order_id;
    acc.parent_order_id = parent_order_id;
    acc.original_requested_quantity = requested_quantity;
    acc.authorized_quantity = requested_quantity;
    acc.remaining_quantity = requested_quantity;
    orders_.emplace(order_id, std::move(acc));
    return AccountingError::None;
}

FillApplicationResult ExecutionAccountingEngine::apply_fill(const FillRecord& fill) {
    FillApplicationResult res;
    res.fill_id = fill.fill_id;

    if (fill.fill_id == 0 || fill.execution_quantity == 0) {
        res.error = AccountingError::ZeroOrInvalidQuantity;
        res.message = "Fill requires non-zero fill_id and positive execution_quantity";
        return res;
    }
    if (seen_fill_ids_.find(fill.fill_id) != seen_fill_ids_.end()) {
        res.error = AccountingError::DuplicateFillId;
        res.duplicate = true;
        res.message = "Duplicate fill_id rejected";
        return res;
    }

    auto oit = orders_.find(fill.incoming_order_id);
    if (oit == orders_.end()) {
        res.error = AccountingError::OrderNotRegistered;
        res.message = "Order not registered in ExecutionAccountingEngine";
        return res;
    }

    auto& ord = oit->second;
    if (ord.rejected || fill.execution_quantity > ord.remaining_quantity) {
        res.error = AccountingError::OverfillOrder;
        res.updated_filled_quantity = ord.filled_quantity;
        res.updated_remaining_quantity = ord.remaining_quantity;
        res.message = "Fill exceeds order remaining_quantity";
        return res;
    }

    ParentExecutionAccounting* parent_ptr = nullptr;
    const auto effective_parent_id = fill.parent_order_id.has_value()
        ? fill.parent_order_id
        : ord.parent_order_id;
    if (effective_parent_id.has_value()) {
        auto pit = parents_.find(*effective_parent_id);
        if (pit == parents_.end()) {
            res.error = AccountingError::ParentNotRegistered;
            res.message = "Parent order not registered";
            return res;
        }
        parent_ptr = &pit->second;
        if (fill.execution_quantity > parent_ptr->remaining_quantity) {
            res.error = AccountingError::OverfillParent;
            res.updated_filled_quantity = ord.filled_quantity;
            res.updated_remaining_quantity = ord.remaining_quantity;
            res.message = "Fill exceeds parent remaining_quantity";
            return res;
        }
    }

    const __int128 fill_notional =
        static_cast<__int128>(fill.execution_price_ticks) *
        static_cast<__int128>(fill.execution_quantity);

    // Atomic commit
    seen_fill_ids_.insert(fill.fill_id);
    const bool first_fill_for_child = (ord.fill_count == 0);
    ord.filled_quantity += fill.execution_quantity;
    ord.remaining_quantity -= fill.execution_quantity;
    ord.cumulative_notional += fill_notional;
    ++ord.fill_count;
    ord.last_execution_sequence = fill.execution_sequence;
    ord.fills.push_back(fill);

    if (parent_ptr != nullptr) {
        if (first_fill_for_child) {
            ++parent_ptr->filled_child_order_count;
        }
        parent_ptr->filled_quantity += fill.execution_quantity;
        parent_ptr->remaining_quantity -= fill.execution_quantity;
        parent_ptr->cumulative_notional += fill_notional;
        ++parent_ptr->total_fill_count;
    }

    res.accepted = true;
    res.updated_filled_quantity = ord.filled_quantity;
    res.updated_remaining_quantity = ord.remaining_quantity;
    return res;
}

std::vector<FillApplicationResult> ExecutionAccountingEngine::apply_pending_fills(
    order_book::core::OrderId incoming_order_id,
    const std::vector<limit_order_matching::PendingFill>& pending_fills,
    std::uint64_t base_fill_id,
    const std::string& instrument_id,
    std::int64_t simulation_timestamp_ns) {
    std::vector<FillApplicationResult> results;
    results.reserve(pending_fills.size());
    for (std::size_t i = 0; i < pending_fills.size(); ++i) {
        const auto& pf = pending_fills[i];
        FillRecord rec;
        rec.fill_id = base_fill_id + i;
        rec.execution_sequence = pf.matching_sequence;
        rec.incoming_order_id = incoming_order_id;
        rec.resting_order_id = pf.resting_order_id;
        rec.instrument_id = instrument_id;
        rec.side = pf.aggressor_side;
        rec.execution_price_ticks = pf.execution_price;
        rec.execution_quantity = pf.executed_quantity;
        rec.simulation_timestamp_ns = simulation_timestamp_ns;
        results.push_back(apply_fill(rec));
    }
    return results;
}

AccountingError ExecutionAccountingEngine::record_cancellation(
    order_book::core::OrderId order_id,
    order_book::core::Quantity cancelled_quantity) {
    auto it = orders_.find(order_id);
    if (it == orders_.end()) {
        return AccountingError::OrderNotRegistered;
    }
    auto& ord = it->second;
    if (cancelled_quantity > ord.remaining_quantity) {
        return AccountingError::InvalidAmendment;
    }
    ord.cancelled_quantity += cancelled_quantity;
    ord.remaining_quantity -= cancelled_quantity;

    if (ord.parent_order_id.has_value()) {
        auto pit = parents_.find(*ord.parent_order_id);
        if (pit != parents_.end()) {
            pit->second.cancelled_quantity += cancelled_quantity;
            if (pit->second.remaining_quantity >= cancelled_quantity) {
                pit->second.remaining_quantity -= cancelled_quantity;
            }
        }
    }
    return AccountingError::None;
}

AccountingError ExecutionAccountingEngine::record_rejection(order_book::core::OrderId order_id) {
    auto it = orders_.find(order_id);
    if (it == orders_.end()) {
        return AccountingError::OrderNotRegistered;
    }
    auto& ord = it->second;
    if (ord.filled_quantity > 0) {
        return AccountingError::InvalidAmendment;
    }
    const auto rej_qty = ord.remaining_quantity;
    ord.rejected = true;
    ord.remaining_quantity = 0;

    if (ord.parent_order_id.has_value()) {
        auto pit = parents_.find(*ord.parent_order_id);
        if (pit != parents_.end()) {
            pit->second.rejected_quantity += rej_qty;
            if (pit->second.remaining_quantity >= rej_qty) {
                pit->second.remaining_quantity -= rej_qty;
            }
        }
    }
    return AccountingError::None;
}

AccountingError ExecutionAccountingEngine::amend_authorized_quantity(
    order_book::core::OrderId order_id,
    order_book::core::Quantity new_authorized_quantity) {
    auto it = orders_.find(order_id);
    if (it == orders_.end()) {
        return AccountingError::OrderNotRegistered;
    }
    auto& ord = it->second;
    if (new_authorized_quantity < ord.filled_quantity + ord.cancelled_quantity) {
        return AccountingError::InvalidAmendment;
    }
    ord.authorized_quantity = new_authorized_quantity;
    ord.remaining_quantity = new_authorized_quantity - ord.filled_quantity - ord.cancelled_quantity;
    return AccountingError::None;
}

bool ExecutionAccountingEngine::reconcile_order(order_book::core::OrderId order_id) const noexcept {
    auto it = orders_.find(order_id);
    if (it == orders_.end()) {
        return false;
    }
    const auto& ord = it->second;
    order_book::core::Quantity ledger_sum = 0;
    for (const auto& f : ord.fills) {
        ledger_sum += f.execution_quantity;
    }
    if (ledger_sum != ord.filled_quantity) {
        return false;
    }
    if (ord.rejected) {
        return ord.filled_quantity == 0 && ord.remaining_quantity == 0;
    }
    return ord.authorized_quantity ==
           (ord.filled_quantity + ord.cancelled_quantity + ord.remaining_quantity);
}

bool ExecutionAccountingEngine::is_fill_applied(std::uint64_t fill_id) const noexcept {
    return seen_fill_ids_.find(fill_id) != seen_fill_ids_.end();
}

std::optional<OrderExecutionAccounting> ExecutionAccountingEngine::get_order(
    order_book::core::OrderId order_id) const {
    auto it = orders_.find(order_id);
    if (it == orders_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<ParentExecutionAccounting> ExecutionAccountingEngine::get_parent(
    order_book::core::OrderId parent_order_id) const {
    auto it = parents_.find(parent_order_id);
    if (it == parents_.end()) {
        return std::nullopt;
    }
    return it->second;
}

} // namespace lob::matching_engine::fill_accounting
