#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"
#include "order_book/sides/side_types.hpp"

namespace lob::order_book::validation {

enum class InvariantId : std::uint8_t {
    ZeroOrInvalidOrderQuantity = 0,
    EmptyActivePriceLevel,
    InvalidOrderReference,
    DuplicateOrderReference,
    AggregateDepthMismatch,
    AggregateOverflow,
    BidPriceOrdering,
    AskPriceOrdering,
    BestBidMismatch,
    BestAskMismatch,
    QueueHeadMismatch,
    QueueTailMismatch,
    QueueSizeMismatch,
    QueueCycleDetected,
    FifoPriorityViolation,
    OrderSideMismatch,
    OrderPriceMismatch,
    LevelSideMismatch,
    LevelPriceMismatch,
    OrphanedOrder,
    OrderCountMismatch
};

enum class InvariantSeverity : std::uint8_t {
    Warning = 0,
    Error = 1,
    Critical = 2
};

enum class InvariantValidationMode : std::uint8_t {
    Disabled = 0,
    Targeted = 1,
    Full = 2,
    Periodic = 3
};

struct InvariantIssue {
    InvariantId invariant_id{InvariantId::AggregateDepthMismatch};
    InvariantSeverity severity{InvariantSeverity::Error};
    std::string instrument_id;
    std::optional<sides::BookSide> side;
    std::optional<core::PriceTick> price_ticks;
    std::optional<core::OrderId> order_id;
    std::string expected_value;
    std::string actual_value;
    std::string message;
    std::uint64_t book_state_version{0};
};

struct InvariantValidationResult {
    bool valid{true};
    std::size_t checks_performed{0};
    std::size_t checks_passed{0};
    std::size_t checks_failed{0};
    std::vector<InvariantIssue> issues;

    void record_pass() noexcept {
        ++checks_performed;
        ++checks_passed;
    }

    void record_fail(InvariantIssue issue) {
        valid = false;
        ++checks_performed;
        ++checks_failed;
        issues.push_back(std::move(issue));
    }
};

struct InvariantValidationPolicy {
    InvariantValidationMode mode{InvariantValidationMode::Disabled};
    std::uint64_t periodic_interval{1000};
    bool validate_after_mutation{false};
    bool validate_after_restore{true};
    bool stop_on_critical_failure{true};
};

} // namespace lob::order_book::validation
