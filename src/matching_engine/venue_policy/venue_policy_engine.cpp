#include "matching_engine/venue_policy/venue_policy_engine.hpp"

#include <algorithm>

namespace lob::matching_engine::venue_policy {

VenuePolicyEngine::VenuePolicyEngine(VenueProfile profile)
    : active_profile_(std::move(profile)) {
    if (active_profile_.config_fingerprint.empty()) {
        active_profile_.config_fingerprint = VenueProfileLoader::compute_fingerprint(active_profile_);
    }
}

bool VenuePolicyEngine::activate_profile(const VenueProfile& candidate, std::string& error_out) {
    if (candidate.schema_version != kVenuePolicySchemaVersion) {
        error_out = "Unsupported schema_version";
        return false;
    }
    if (candidate.venue_id.empty()) {
        error_out = "venue_id cannot be empty";
        return false;
    }
    if (candidate.matching_priority.method != price_time_priority::PriorityMethod::PriceTime) {
        error_out = "Unsupported matching priority method";
        return false;
    }
    if (candidate.price_band.lower_band_percent >= 100) {
        error_out = "lower_band_percent must be < 100";
        return false;
    }

    active_profile_ = candidate;
    if (active_profile_.config_fingerprint.empty()) {
        active_profile_.config_fingerprint = VenueProfileLoader::compute_fingerprint(active_profile_);
    }
    return true;
}

const PriceBandConfig& VenuePolicyEngine::resolve_price_band(
    const std::string& instrument_id) const noexcept {
    auto it = active_profile_.instrument_overrides.find(instrument_id);
    if (it != active_profile_.instrument_overrides.end() && it->second.price_band.has_value()) {
        return *it->second.price_band;
    }
    return active_profile_.price_band;
}

const StpConfig& VenuePolicyEngine::resolve_stp(const std::string& instrument_id) const noexcept {
    auto it = active_profile_.instrument_overrides.find(instrument_id);
    if (it != active_profile_.instrument_overrides.end() && it->second.stp.has_value()) {
        return *it->second.stp;
    }
    return active_profile_.stp;
}

const QuantityConstraints& VenuePolicyEngine::resolve_qty(
    const std::string& instrument_id) const noexcept {
    auto it = active_profile_.instrument_overrides.find(instrument_id);
    if (it != active_profile_.instrument_overrides.end() && it->second.quantity_constraints.has_value()) {
        return *it->second.quantity_constraints;
    }
    return active_profile_.quantity_constraints;
}

PolicyDecision VenuePolicyEngine::make_decision(
    order_book::core::OrderId order_id,
    order_book::core::OrderId resting_id,
    const std::string& instrument_id,
    PolicyDecisionAction action,
    PolicyReasonCode reason,
    std::string message,
    std::int64_t sim_ts,
    std::optional<StpAction> stp_act,
    order_book::core::Quantity prevented_qty) noexcept {
    return PolicyDecision{
        next_decision_id_++,
        order_id,
        resting_id,
        instrument_id,
        active_profile_.venue_id,
        active_profile_.configuration_version,
        action,
        stp_act,
        reason,
        std::move(message),
        prevented_qty,
        sim_ts
    };
}

PolicyDecision VenuePolicyEngine::validate_submission(const PolicyOrderContext& ctx) {
    // 1. Order type check
    const auto& ots = active_profile_.supported_order_types;
    if (std::find(ots.begin(), ots.end(), ctx.order_type) == ots.end()) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                             PolicyReasonCode::UnsupportedOrderType,
                             "Order type not supported by venue", ctx.simulation_timestamp_ns);
    }

    // 2. TIF check
    const auto& tifs = active_profile_.supported_tif;
    if (std::find(tifs.begin(), tifs.end(), ctx.tif) == tifs.end()) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                             PolicyReasonCode::UnsupportedTif,
                             "TIF not supported by venue", ctx.simulation_timestamp_ns);
    }

    if (ctx.tif == VenueTif::GTD) {
        if (!ctx.expiration_timestamp_ns.has_value()) {
            return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                                 PolicyReasonCode::MissingGtdExpiry,
                                 "GTD order missing expiration timestamp", ctx.simulation_timestamp_ns);
        }
        if (*ctx.expiration_timestamp_ns <= ctx.simulation_timestamp_ns) {
            return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                                 PolicyReasonCode::ExpiredOrder,
                                 "GTD expiration timestamp already passed", ctx.simulation_timestamp_ns);
        }
    }

    if (ctx.tif == VenueTif::DAY && active_profile_.session.enabled && ctx.session_id.empty()) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                             PolicyReasonCode::MissingDaySession,
                             "DAY order missing session_id", ctx.simulation_timestamp_ns);
    }

    // 3. Session check
    if (active_profile_.session.enabled && !active_profile_.session.allow_matching) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                             PolicyReasonCode::SessionClosed,
                             "Venue session is closed", ctx.simulation_timestamp_ns);
    }

    // 4. Quantity constraints
    const auto& qc = resolve_qty(ctx.instrument_id);
    if (ctx.quantity < qc.min_quantity) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                             PolicyReasonCode::QuantityBelowMin,
                             "Quantity below venue minimum", ctx.simulation_timestamp_ns);
    }
    if (qc.max_quantity > 0 && ctx.quantity > qc.max_quantity) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Reject,
                             PolicyReasonCode::QuantityAboveMax,
                             "Quantity above venue maximum", ctx.simulation_timestamp_ns);
    }

    // 5. Price band check for limit orders
    if (ctx.order_type == VenueOrderType::Limit && ctx.limit_price.has_value()) {
        auto pb_dec = validate_execution_price(
            ctx.instrument_id, *ctx.limit_price, ctx.simulation_timestamp_ns, ctx.order_id);
        if (!pb_dec.allowed()) {
            return pb_dec;
        }
    }

    return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Allow,
                         PolicyReasonCode::None, {}, ctx.simulation_timestamp_ns);
}

PolicyDecision VenuePolicyEngine::check_expiration(const PolicyOrderContext& ctx) {
    if (ctx.tif == VenueTif::GTD && ctx.expiration_timestamp_ns.has_value() &&
        ctx.simulation_timestamp_ns >= *ctx.expiration_timestamp_ns) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Expire,
                             PolicyReasonCode::ExpiredOrder,
                             "GTD order expired", ctx.simulation_timestamp_ns);
    }
    if (ctx.tif == VenueTif::DAY && active_profile_.session.enabled &&
        ctx.session_id != active_profile_.session.active_session_id) {
        return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Expire,
                             PolicyReasonCode::ExpiredOrder,
                             "DAY order expired at session boundary", ctx.simulation_timestamp_ns);
    }
    return make_decision(ctx.order_id, 0, ctx.instrument_id, PolicyDecisionAction::Allow,
                         PolicyReasonCode::None, {}, ctx.simulation_timestamp_ns);
}

PolicyDecision VenuePolicyEngine::evaluate_stp(
    const PolicyOrderContext& aggressor,
    const PolicyOrderContext& resting,
    order_book::core::Quantity candidate_fill_qty) {
    const auto& stp = resolve_stp(aggressor.instrument_id);
    if (!stp.enabled || stp.action == StpAction::Allow) {
        return make_decision(aggressor.order_id, resting.order_id, aggressor.instrument_id,
                             PolicyDecisionAction::Allow, PolicyReasonCode::None, {},
                             aggressor.simulation_timestamp_ns);
    }

    bool same_owner = false;
    switch (stp.identity_scope) {
        case StpIdentityScope::Account:
            same_owner = !aggressor.identity.account_id.empty() &&
                         aggressor.identity.account_id == resting.identity.account_id;
            break;
        case StpIdentityScope::Trader:
            same_owner = !aggressor.identity.trader_id.empty() &&
                         aggressor.identity.trader_id == resting.identity.trader_id;
            break;
        case StpIdentityScope::Strategy:
            same_owner = !aggressor.identity.strategy_id.empty() &&
                         aggressor.identity.strategy_id == resting.identity.strategy_id;
            break;
        case StpIdentityScope::AccountAndTrader:
            same_owner = !aggressor.identity.account_id.empty() &&
                         !aggressor.identity.trader_id.empty() &&
                         aggressor.identity.account_id == resting.identity.account_id &&
                         aggressor.identity.trader_id == resting.identity.trader_id;
            break;
    }

    if (!same_owner) {
        return make_decision(aggressor.order_id, resting.order_id, aggressor.instrument_id,
                             PolicyDecisionAction::Allow, PolicyReasonCode::None, {},
                             aggressor.simulation_timestamp_ns);
    }

    PolicyDecisionAction act = PolicyDecisionAction::Cancel;
    switch (stp.action) {
        case StpAction::CancelAggressing: act = PolicyDecisionAction::Cancel; break;
        case StpAction::CancelResting: act = PolicyDecisionAction::CancelResting; break;
        case StpAction::CancelBoth: act = PolicyDecisionAction::CancelBoth; break;
        case StpAction::DecrementBoth: act = PolicyDecisionAction::DecrementBoth; break;
        case StpAction::Allow: act = PolicyDecisionAction::Allow; break;
    }

    return make_decision(aggressor.order_id, resting.order_id, aggressor.instrument_id,
                         act, PolicyReasonCode::SelfTradePrevented,
                         "Self-trade prevented under venue STP policy",
                         aggressor.simulation_timestamp_ns, stp.action, candidate_fill_qty);
}

PolicyDecision VenuePolicyEngine::validate_execution_price(
    const std::string& instrument_id,
    order_book::core::PriceTick exec_price,
    std::int64_t sim_timestamp_ns,
    order_book::core::OrderId order_id) {
    const auto& pb = resolve_price_band(instrument_id);
    if (!pb.enabled) {
        return make_decision(order_id, 0, instrument_id, PolicyDecisionAction::Allow,
                             PolicyReasonCode::None, {}, sim_timestamp_ns);
    }

    std::optional<order_book::core::PriceTick> lower = pb.absolute_lower_ticks;
    std::optional<order_book::core::PriceTick> upper = pb.absolute_upper_ticks;

    if (pb.lower_band_percent > 0 || pb.upper_band_percent > 0) {
        if (!pb.reference_price_ticks.has_value()) {
            if (pb.missing_reference_policy == MissingReferencePolicy::Disabled) {
                return make_decision(order_id, 0, instrument_id, PolicyDecisionAction::Allow,
                                     PolicyReasonCode::None, {}, sim_timestamp_ns);
            }
            return make_decision(order_id, 0, instrument_id, PolicyDecisionAction::Reject,
                                 PolicyReasonCode::MissingReferencePrice,
                                 "Price band reference price unavailable", sim_timestamp_ns);
        }
        const __int128 ref = *pb.reference_price_ticks;
        if (pb.lower_band_percent > 0 && !lower.has_value()) {
            lower = static_cast<order_book::core::PriceTick>(
                (ref * (100 - static_cast<__int128>(pb.lower_band_percent))) / 100);
        }
        if (pb.upper_band_percent > 0 && !upper.has_value()) {
            upper = static_cast<order_book::core::PriceTick>(
                (ref * (100 + static_cast<__int128>(pb.upper_band_percent))) / 100);
        }
    }

    if (lower.has_value()) {
        const bool ok = (pb.boundary_policy == PriceBandBoundaryPolicy::Inclusive)
            ? (exec_price >= *lower)
            : (exec_price > *lower);
        if (!ok) {
            return make_decision(order_id, 0, instrument_id, PolicyDecisionAction::Reject,
                                 PolicyReasonCode::PriceBandLowerViolation,
                                 "Price below venue lower price band", sim_timestamp_ns);
        }
    }
    if (upper.has_value()) {
        const bool ok = (pb.boundary_policy == PriceBandBoundaryPolicy::Inclusive)
            ? (exec_price <= *upper)
            : (exec_price < *upper);
        if (!ok) {
            return make_decision(order_id, 0, instrument_id, PolicyDecisionAction::Reject,
                                 PolicyReasonCode::PriceBandUpperViolation,
                                 "Price above venue upper price band", sim_timestamp_ns);
        }
    }

    return make_decision(order_id, 0, instrument_id, PolicyDecisionAction::Allow,
                         PolicyReasonCode::None, {}, sim_timestamp_ns);
}

} // namespace lob::matching_engine::venue_policy
