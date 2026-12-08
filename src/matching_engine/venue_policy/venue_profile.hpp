#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "matching_engine/price_time_priority/priority_types.hpp"
#include "matching_engine/venue_policy/venue_policy_types.hpp"
#include "order_book/core/price_tick.hpp"
#include "order_book/core/quantity.hpp"

namespace lob::matching_engine::venue_policy {

inline constexpr std::uint32_t kVenuePolicySchemaVersion = 1;

struct StpConfig {
    bool enabled{false};
    StpIdentityScope identity_scope{StpIdentityScope::Account};
    StpAction action{StpAction::CancelAggressing};
};

struct PriceBandConfig {
    bool enabled{false};
    std::optional<order_book::core::PriceTick> reference_price_ticks;
    std::string reference_source{"CONFIGURED_REFERENCE"};
    std::uint32_t reference_version{1};
    std::optional<order_book::core::PriceTick> absolute_lower_ticks;
    std::optional<order_book::core::PriceTick> absolute_upper_ticks;
    std::uint32_t lower_band_percent{0};
    std::uint32_t upper_band_percent{0};
    PriceBandBoundaryPolicy boundary_policy{PriceBandBoundaryPolicy::Inclusive};
    MissingReferencePolicy missing_reference_policy{MissingReferencePolicy::Reject};
    bool enforce_on_execution{true};
};

struct SessionConfig {
    bool enabled{false};
    std::string active_session_id{"REGULAR"};
    bool allow_matching{true};
};

struct QuantityConstraints {
    order_book::core::Quantity min_quantity{1};
    order_book::core::Quantity max_quantity{0}; // 0 = unbounded
};

struct InstrumentPolicyOverride {
    std::string instrument_id;
    std::optional<PriceBandConfig> price_band;
    std::optional<StpConfig> stp;
    std::optional<QuantityConstraints> quantity_constraints;
};

struct VenueProfile {
    std::uint32_t schema_version{kVenuePolicySchemaVersion};
    std::string venue_id{"SIM_EXCHANGE_A"};
    std::string venue_name{"Simulated Exchange A"};
    std::uint32_t configuration_version{1};
    bool active{true};

    std::vector<VenueOrderType> supported_order_types{VenueOrderType::Limit, VenueOrderType::Market};
    std::vector<VenueTif> supported_tif{
        VenueTif::GTC, VenueTif::IOC, VenueTif::FOK, VenueTif::DAY, VenueTif::GTD};

    StpConfig stp;
    PriceBandConfig price_band;
    SessionConfig session;
    QuantityConstraints quantity_constraints;
    price_time_priority::PriorityPolicyConfig matching_priority;
    std::unordered_map<std::string, InstrumentPolicyOverride> instrument_overrides;
    std::string config_fingerprint;
};

struct ProfileLoadResult {
    bool ok{false};
    VenueProfile profile;
    std::string error_message;
};

class VenueProfileLoader {
public:
    static ProfileLoadResult load_from_file(const std::filesystem::path& path);
    static ProfileLoadResult parse_json_string(const std::string& json_text);
    static std::string compute_fingerprint(const VenueProfile& profile);
};

} // namespace lob::matching_engine::venue_policy
