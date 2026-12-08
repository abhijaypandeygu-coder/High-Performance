#pragma once

#include <cstdint>
#include <string>

#include "matching_engine/venue_policy/venue_policy_types.hpp"
#include "matching_engine/venue_policy/venue_profile.hpp"
#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"

namespace lob::matching_engine::venue_policy {

/// Deterministic venue-policy evaluation engine covering:
/// - Order-type & TIF eligibility + expiration checks
/// - Exact integer-tick price-band validation
/// - Fill-time Self-Trade Prevention (STP)
/// - Instrument-override resolution & safe profile activation
class VenuePolicyEngine {
public:
    explicit VenuePolicyEngine(VenueProfile profile = {});

    /// Validates and activates a candidate profile atomically.
    /// Returns false and preserves the active profile if candidate is invalid.
    bool activate_profile(const VenueProfile& candidate, std::string& error_out);

    const VenueProfile& active_profile() const noexcept { return active_profile_; }

    /// Submission-time validation (order type, TIF, quantity, session, price band).
    PolicyDecision validate_submission(const PolicyOrderContext& ctx);

    /// Checks whether a resting order has expired under GTD or DAY rules.
    PolicyDecision check_expiration(const PolicyOrderContext& ctx);

    /// Fill-time Self-Trade Prevention evaluation before committing a fill.
    PolicyDecision evaluate_stp(
        const PolicyOrderContext& aggressor,
        const PolicyOrderContext& resting,
        order_book::core::Quantity candidate_fill_qty);

    /// Execution-time price-band validation (e.g., for market orders).
    PolicyDecision validate_execution_price(
        const std::string& instrument_id,
        order_book::core::PriceTick exec_price,
        std::int64_t sim_timestamp_ns,
        order_book::core::OrderId order_id = 0);

private:
    PolicyDecision make_decision(
        order_book::core::OrderId order_id,
        order_book::core::OrderId resting_id,
        const std::string& instrument_id,
        PolicyDecisionAction action,
        PolicyReasonCode reason,
        std::string message,
        std::int64_t sim_ts,
        std::optional<StpAction> stp_act = std::nullopt,
        order_book::core::Quantity prevented_qty = 0) noexcept;

    const PriceBandConfig& resolve_price_band(const std::string& instrument_id) const noexcept;
    const StpConfig& resolve_stp(const std::string& instrument_id) const noexcept;
    const QuantityConstraints& resolve_qty(const std::string& instrument_id) const noexcept;

    VenueProfile active_profile_;
    std::uint64_t next_decision_id_{1};
};

} // namespace lob::matching_engine::venue_policy
