#pragma once

#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "matching_engine/fill_accounting/fill_accounting_types.hpp"
#include "matching_engine/limit_order_matching/matching_types.hpp"

namespace lob::matching_engine::fill_accounting {

/// Overfill-safe, idempotent execution accounting engine for partial fills,
/// multi-fills, exact VWAP/notional tracking, and parent-child aggregation.
class ExecutionAccountingEngine {
public:
    AccountingError register_parent_order(
        order_book::core::OrderId parent_order_id,
        order_book::core::Quantity authorized_quantity);

    AccountingError register_order(
        order_book::core::OrderId order_id,
        order_book::core::Quantity requested_quantity,
        std::optional<order_book::core::OrderId> parent_order_id = std::nullopt);

    /// Atomically validates and applies a single fill record.
    FillApplicationResult apply_fill(const FillRecord& fill);

    /// Applies PendingFills produced by M04.01 or M04.02 using deterministic fill IDs.
    std::vector<FillApplicationResult> apply_pending_fills(
        order_book::core::OrderId incoming_order_id,
        const std::vector<limit_order_matching::PendingFill>& pending_fills,
        std::uint64_t base_fill_id,
        const std::string& instrument_id = {},
        std::int64_t simulation_timestamp_ns = 0);

    AccountingError record_cancellation(
        order_book::core::OrderId order_id,
        order_book::core::Quantity cancelled_quantity);

    AccountingError record_rejection(order_book::core::OrderId order_id);

    AccountingError amend_authorized_quantity(
        order_book::core::OrderId order_id,
        order_book::core::Quantity new_authorized_quantity);

    bool reconcile_order(order_book::core::OrderId order_id) const noexcept;
    bool is_fill_applied(std::uint64_t fill_id) const noexcept;

    std::optional<OrderExecutionAccounting> get_order(
        order_book::core::OrderId order_id) const;
    std::optional<ParentExecutionAccounting> get_parent(
        order_book::core::OrderId parent_order_id) const;

private:
    std::unordered_map<order_book::core::OrderId, OrderExecutionAccounting> orders_;
    std::unordered_map<order_book::core::OrderId, ParentExecutionAccounting> parents_;
    std::unordered_set<std::uint64_t> seen_fill_ids_;
};

} // namespace lob::matching_engine::fill_accounting
