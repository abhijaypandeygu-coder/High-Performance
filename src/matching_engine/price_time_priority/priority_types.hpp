#pragma once

#include <cstdint>
#include <string>

#include "order_book/core/quantity.hpp"
#include "order_book/queues/priority_key.hpp"

namespace lob::matching_engine::price_time_priority {

enum class PriorityMethod : std::uint8_t {
    PriceTime = 0,
    ProRata = 1,
    SizeTime = 2,
    VenueCustom = 3
};

enum class ModificationEventType : std::uint8_t {
    NewOrder = 0,
    PartialFill,
    FullFill,
    QuantityDecrease,
    QuantityIncrease,
    PriceModification,
    CancelAndReplace,
    Rejected
};

enum class PriorityDisposition : std::uint8_t {
    AssignNew = 0,
    Preserve,
    Reset,
    Remove,
    None
};

struct PriorityPolicyConfig {
    std::string venue_id{"LOCAL_SIM"};
    std::string policy_id{"STANDARD_PRICE_TIME"};
    std::uint32_t policy_version{1};
    PriorityMethod method{PriorityMethod::PriceTime};
    order_book::queues::VenuePriorityPolicy modification_rules{};
    bool tie_break_by_order_id{true};
    std::string instrument_id;
    std::string config_fingerprint;
};

struct PriorityComparisonResult {
    order_book::core::OrderId higher_order_id{0};
    order_book::core::OrderId lower_order_id{0};
    bool is_tie{false};
    bool tie_broken_by_order_id{false};
    std::string applied_policy_id;
    std::uint32_t applied_policy_version{1};
};

struct PriorityAssignmentResult {
    bool ok{true};
    order_book::core::OrderId order_id{0};
    order_book::queues::PriorityKey assigned_key{};
    std::uint64_t epoch{0};
    PriorityDisposition disposition{PriorityDisposition::AssignNew};
    std::string policy_id;
    std::string error_message;
};

} // namespace lob::matching_engine::price_time_priority
