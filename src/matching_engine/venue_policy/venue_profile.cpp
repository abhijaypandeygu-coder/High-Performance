#include "matching_engine/venue_policy/venue_profile.hpp"

#include <fstream>
#include <nlohmann/json.hpp>
#include <sstream>

#include "ingestion/data_quality/sha256.hpp"

namespace lob::matching_engine::venue_policy {

namespace {

std::optional<VenueOrderType> parse_order_type(const std::string& s) {
    if (s == "LIMIT") return VenueOrderType::Limit;
    if (s == "MARKET") return VenueOrderType::Market;
    if (s == "STOP") return VenueOrderType::Stop;
    if (s == "STOP_LIMIT") return VenueOrderType::StopLimit;
    if (s == "PEGGED") return VenueOrderType::Pegged;
    if (s == "ICEBERG") return VenueOrderType::Iceberg;
    if (s == "AUCTION_LIMIT") return VenueOrderType::AuctionLimit;
    return std::nullopt;
}

std::optional<VenueTif> parse_tif(const std::string& s) {
    if (s == "GTC") return VenueTif::GTC;
    if (s == "IOC") return VenueTif::IOC;
    if (s == "FOK") return VenueTif::FOK;
    if (s == "DAY") return VenueTif::DAY;
    if (s == "GTD") return VenueTif::GTD;
    return std::nullopt;
}

std::optional<StpIdentityScope> parse_stp_scope(const std::string& s) {
    if (s == "ACCOUNT") return StpIdentityScope::Account;
    if (s == "TRADER") return StpIdentityScope::Trader;
    if (s == "STRATEGY") return StpIdentityScope::Strategy;
    if (s == "ACCOUNT_AND_TRADER") return StpIdentityScope::AccountAndTrader;
    return std::nullopt;
}

std::optional<StpAction> parse_stp_action(const std::string& s) {
    if (s == "CANCEL_AGGRESSING") return StpAction::CancelAggressing;
    if (s == "CANCEL_RESTING") return StpAction::CancelResting;
    if (s == "CANCEL_BOTH") return StpAction::CancelBoth;
    if (s == "DECREMENT_BOTH") return StpAction::DecrementBoth;
    if (s == "ALLOW") return StpAction::Allow;
    return std::nullopt;
}

} // namespace

std::string VenueProfileLoader::compute_fingerprint(const VenueProfile& profile) {
    nlohmann::json j;
    j["schema_version"] = profile.schema_version;
    j["venue_id"] = profile.venue_id;
    j["configuration_version"] = profile.configuration_version;
    j["stp_enabled"] = profile.stp.enabled;
    j["stp_scope"] = static_cast<int>(profile.stp.identity_scope);
    j["stp_action"] = static_cast<int>(profile.stp.action);
    j["pb_enabled"] = profile.price_band.enabled;
    j["pb_lower_pct"] = profile.price_band.lower_band_percent;
    j["pb_upper_pct"] = profile.price_band.upper_band_percent;
    j["pb_boundary"] = static_cast<int>(profile.price_band.boundary_policy);
    j["pb_missing"] = static_cast<int>(profile.price_band.missing_reference_policy);
    j["session_enabled"] = profile.session.enabled;
    j["session_id"] = profile.session.active_session_id;
    j["priority_method"] = static_cast<int>(profile.matching_priority.method);
    return ingestion::data_quality::Sha256::hash_string(j.dump());
}

ProfileLoadResult VenueProfileLoader::load_from_file(const std::filesystem::path& path) {
    if (!std::filesystem::exists(path)) {
        return {false, {}, "Venue profile file not found: " + path.string()};
    }
    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) {
        return {false, {}, "Unable to open venue profile file"};
    }
    std::ostringstream ss;
    ss << in.rdbuf();
    return parse_json_string(ss.str());
}

ProfileLoadResult VenueProfileLoader::parse_json_string(const std::string& json_text) {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(json_text);
    } catch (const std::exception& e) {
        return {false, {}, std::string("JSON parse error: ") + e.what()};
    }

    if (!j.is_object()) {
        return {false, {}, "Venue profile root must be an object"};
    }
    if (!j.contains("schema_version") || !j["schema_version"].is_number_unsigned() ||
        j["schema_version"].get<std::uint32_t>() != kVenuePolicySchemaVersion) {
        return {false, {}, "Missing or unsupported schema_version"};
    }
    if (!j.contains("venue_id") || !j["venue_id"].is_string() ||
        j["venue_id"].get<std::string>().empty()) {
        return {false, {}, "Missing or invalid venue_id"};
    }
    if (!j.contains("configuration_version") || !j["configuration_version"].is_number_unsigned()) {
        return {false, {}, "Missing or invalid configuration_version"};
    }

    VenueProfile p;
    p.schema_version = j["schema_version"].get<std::uint32_t>();
    p.venue_id = j["venue_id"].get<std::string>();
    p.configuration_version = j["configuration_version"].get<std::uint32_t>();
    if (j.contains("venue_name") && j["venue_name"].is_string()) {
        p.venue_name = j["venue_name"].get<std::string>();
    }

    if (j.contains("supported_order_types")) {
        if (!j["supported_order_types"].is_array()) {
            return {false, {}, "supported_order_types must be an array"};
        }
        p.supported_order_types.clear();
        for (const auto& item : j["supported_order_types"]) {
            if (!item.is_string()) return {false, {}, "Invalid order type entry"};
            auto ot = parse_order_type(item.get<std::string>());
            if (!ot.has_value()) {
                return {false, {}, "Unknown order type: " + item.get<std::string>()};
            }
            p.supported_order_types.push_back(*ot);
        }
    }

    if (j.contains("supported_tif")) {
        if (!j["supported_tif"].is_array()) {
            return {false, {}, "supported_tif must be an array"};
        }
        p.supported_tif.clear();
        for (const auto& item : j["supported_tif"]) {
            if (!item.is_string()) return {false, {}, "Invalid TIF entry"};
            auto tif = parse_tif(item.get<std::string>());
            if (!tif.has_value()) {
                return {false, {}, "Unknown TIF: " + item.get<std::string>()};
            }
            p.supported_tif.push_back(*tif);
        }
    }

    if (j.contains("self_trade_prevention")) {
        const auto& s = j["self_trade_prevention"];
        if (!s.is_object()) return {false, {}, "self_trade_prevention must be an object"};
        p.stp.enabled = s.value("enabled", false);
        if (s.contains("identity_scope")) {
            auto sc = parse_stp_scope(s["identity_scope"].get<std::string>());
            if (!sc.has_value()) return {false, {}, "Invalid STP identity_scope"};
            p.stp.identity_scope = *sc;
        }
        if (s.contains("action")) {
            auto act = parse_stp_action(s["action"].get<std::string>());
            if (!act.has_value()) return {false, {}, "Invalid STP action"};
            p.stp.action = *act;
        }
    }

    if (j.contains("price_band")) {
        const auto& pb = j["price_band"];
        if (!pb.is_object()) return {false, {}, "price_band must be an object"};
        p.price_band.enabled = pb.value("enabled", false);
        p.price_band.lower_band_percent = pb.value("lower_band_percent", 0u);
        p.price_band.upper_band_percent = pb.value("upper_band_percent", 0u);
        if (p.price_band.lower_band_percent >= 100) {
            return {false, {}, "lower_band_percent must be < 100"};
        }
        if (pb.contains("reference_price_ticks") && pb["reference_price_ticks"].is_number_integer()) {
            p.price_band.reference_price_ticks = pb["reference_price_ticks"].get<order_book::core::PriceTick>();
        }
        if (pb.contains("boundary_policy")) {
            const auto b = pb["boundary_policy"].get<std::string>();
            if (b == "INCLUSIVE") p.price_band.boundary_policy = PriceBandBoundaryPolicy::Inclusive;
            else if (b == "EXCLUSIVE") p.price_band.boundary_policy = PriceBandBoundaryPolicy::Exclusive;
            else return {false, {}, "Invalid price_band boundary_policy"};
        }
        if (pb.contains("missing_reference_policy")) {
            const auto m = pb["missing_reference_policy"].get<std::string>();
            if (m == "REJECT") p.price_band.missing_reference_policy = MissingReferencePolicy::Reject;
            else if (m == "DISABLED") p.price_band.missing_reference_policy = MissingReferencePolicy::Disabled;
            else if (m == "PAUSE_MATCHING") p.price_band.missing_reference_policy = MissingReferencePolicy::PauseMatching;
            else return {false, {}, "Invalid missing_reference_policy"};
        }
    }

    if (j.contains("matching")) {
        const auto& m = j["matching"];
        if (!m.is_object()) return {false, {}, "matching must be an object"};
        if (m.contains("priority")) {
            const auto pr = m["priority"].get<std::string>();
            if (pr == "PRICE_TIME") {
                p.matching_priority.method = price_time_priority::PriorityMethod::PriceTime;
            } else {
                return {false, {}, "Unsupported matching priority: " + pr};
            }
        }
        p.matching_priority.modification_rules.reset_priority_on_qty_increase =
            m.value("quantity_increase_resets_priority", true);
        p.matching_priority.modification_rules.reset_priority_on_price_change =
            m.value("price_change_resets_priority", true);
    }

    if (j.contains("session")) {
        const auto& ses = j["session"];
        if (!ses.is_object()) return {false, {}, "session must be an object"};
        p.session.enabled = ses.value("enabled", false);
        p.session.active_session_id = ses.value("active_session_id", std::string("REGULAR"));
        p.session.allow_matching = ses.value("allow_matching", true);
    }

    p.config_fingerprint = compute_fingerprint(p);
    return {true, std::move(p), {}};
}

} // namespace lob::matching_engine::venue_policy
