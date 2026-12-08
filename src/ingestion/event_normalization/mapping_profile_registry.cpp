#include "ingestion/event_normalization/mapping_profile_registry.hpp"

#include <fstream>
#include <sstream>

namespace lob::ingestion::event_normalization {

namespace {

std::string upper_trimmed(std::string_view sv) {
    return MappingProfile::normalize_key(sv, true);
}

std::optional<CanonicalEventType> parse_event_type(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "ADDORDER" || k == "ADD_ORDER" || k == "ADD") return CanonicalEventType::AddOrder;
    if (k == "CANCELORDER" || k == "CANCEL_ORDER" || k == "CANCEL") return CanonicalEventType::CancelOrder;
    if (k == "MODIFYORDER" || k == "MODIFY_ORDER" || k == "MODIFY") return CanonicalEventType::ModifyOrder;
    if (k == "TRADE") return CanonicalEventType::Trade;
    if (k == "DEPTHSNAPSHOT" || k == "DEPTH_SNAPSHOT" || k == "SNAPSHOT") return CanonicalEventType::DepthSnapshot;
    if (k == "UNKNOWN") return CanonicalEventType::Unknown;
    return std::nullopt;
}

std::optional<CanonicalSide> parse_canonical_side(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "BUY") return CanonicalSide::Buy;
    if (k == "SELL") return CanonicalSide::Sell;
    if (k == "UNKNOWN") return CanonicalSide::Unknown;
    return std::nullopt;
}

std::optional<AggressorSide> parse_aggressor_side(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "BUYERINITIATED" || k == "BUYER_INITIATED" || k == "BUY") return AggressorSide::BuyerInitiated;
    if (k == "SELLERINITIATED" || k == "SELLER_INITIATED" || k == "SELL") return AggressorSide::SellerInitiated;
    if (k == "UNKNOWN") return AggressorSide::Unknown;
    return std::nullopt;
}

std::optional<TradeCondition> parse_trade_condition(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "REGULAR") return TradeCondition::Regular;
    if (k == "AUCTION") return TradeCondition::Auction;
    if (k == "CROSS") return TradeCondition::Cross;
    if (k == "BLOCK") return TradeCondition::Block;
    if (k == "SPECIALCONDITION" || k == "SPECIAL_CONDITION") return TradeCondition::SpecialCondition;
    if (k == "CORRECTION") return TradeCondition::Correction;
    if (k == "CANCELLATION" || k == "CANCEL") return TradeCondition::Cancellation;
    if (k == "UNKNOWN") return TradeCondition::Unknown;
    return std::nullopt;
}

std::optional<CancellationSemantics> parse_cancel_semantics(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "FULL") return CancellationSemantics::Full;
    if (k == "PARTIAL") return CancellationSemantics::Partial;
    if (k == "LEVELREDUCTION" || k == "LEVEL_REDUCTION") return CancellationSemantics::LevelReduction;
    if (k == "UNKNOWN") return CancellationSemantics::Unknown;
    return std::nullopt;
}

std::optional<ModificationSemantics> parse_modify_semantics(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "INPLACE" || k == "IN_PLACE") return ModificationSemantics::InPlace;
    if (k == "CANCELREPLACE" || k == "CANCEL_REPLACE") return ModificationSemantics::CancelReplace;
    if (k == "PRIORITYLOSING" || k == "PRIORITY_LOSING") return ModificationSemantics::PriorityLosing;
    if (k == "PROVIDERSPECIFIC" || k == "PROVIDER_SPECIFIC") return ModificationSemantics::ProviderSpecific;
    if (k == "UNKNOWN") return ModificationSemantics::Unknown;
    return std::nullopt;
}

std::optional<PriceRepresentation> parse_price_representation(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "DECIMALSTRING" || k == "DECIMAL_STRING") return PriceRepresentation::DecimalString;
    if (k == "INTEGER") return PriceRepresentation::Integer;
    if (k == "SCALEDINTEGER" || k == "SCALED_INTEGER") return PriceRepresentation::ScaledInteger;
    if (k == "FIXEDPOINT" || k == "FIXED_POINT") return PriceRepresentation::FixedPoint;
    if (k == "DOUBLEUPSTREAM" || k == "DOUBLE_UPSTREAM") return PriceRepresentation::DoubleUpstream;
    return std::nullopt;
}

std::optional<QuantityRepresentation> parse_quantity_representation(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "INTEGER") return QuantityRepresentation::Integer;
    if (k == "DECIMALSTRING" || k == "DECIMAL_STRING") return QuantityRepresentation::DecimalString;
    if (k == "SCALEDINTEGER" || k == "SCALED_INTEGER") return QuantityRepresentation::ScaledInteger;
    if (k == "LOTBASED" || k == "LOT_BASED") return QuantityRepresentation::LotBased;
    if (k == "CONTRACT") return QuantityRepresentation::Contract;
    return std::nullopt;
}

std::optional<ConversionPolicy> parse_conversion_policy(std::string_view sv) {
    const std::string k = upper_trimmed(sv);
    if (k == "EXACT") return ConversionPolicy::Exact;
    if (k == "STRICTGRID" || k == "STRICT_GRID") return ConversionPolicy::StrictGrid;
    return std::nullopt;
}

template <typename EnumT>
sources::Result<std::unordered_map<std::string, EnumT>> normalize_alias_map(
    const std::unordered_map<std::string, EnumT>& raw_map,
    bool case_insensitive,
    bool reject_unknown,
    EnumT unknown_val,
    const std::string& map_name,
    const std::string& profile_id,
    const std::string& context) {
    std::unordered_map<std::string, EnumT> normalized;
    normalized.reserve(raw_map.size());
    for (const auto& [raw_key, target] : raw_map) {
        const std::string key = MappingProfile::normalize_key(raw_key, case_insensitive);
        if (key.empty()) {
            sources::SourceError err;
            err.code = "INVALID_MAPPING_PROFILE";
            err.category = sources::ErrorCategory::Configuration;
            err.severity = sources::ErrorSeverity::ConfigurationIntervention;
            err.context = context;
            err.message = "Profile '" + profile_id + "' has empty alias key in " + map_name;
            return sources::Result<std::unordered_map<std::string, EnumT>>::failure(std::move(err));
        }
        if (reject_unknown && target == unknown_val) {
            sources::SourceError err;
            err.code = "INVALID_MAPPING_PROFILE";
            err.category = sources::ErrorCategory::Configuration;
            err.severity = sources::ErrorSeverity::ConfigurationIntervention;
            err.context = context;
            err.message = "Profile '" + profile_id + "' maps alias '" + raw_key + "' to Unknown in " + map_name;
            return sources::Result<std::unordered_map<std::string, EnumT>>::failure(std::move(err));
        }
        auto [it, inserted] = normalized.emplace(key, target);
        if (!inserted && it->second != target) {
            sources::SourceError err;
            err.code = "INVALID_MAPPING_PROFILE";
            err.category = sources::ErrorCategory::Configuration;
            err.severity = sources::ErrorSeverity::ConfigurationIntervention;
            err.context = context;
            err.message = "Profile '" + profile_id + "' has conflicting alias '" + raw_key + "' in " + map_name;
            return sources::Result<std::unordered_map<std::string, EnumT>>::failure(std::move(err));
        }
    }
    return sources::Result<std::unordered_map<std::string, EnumT>>::success(std::move(normalized));
}

} // namespace

std::string MappingProfileRegistry::make_scope_key(
    const std::string& source_id,
    const std::string& provider_id,
    const std::string& feed_id) {
    return source_id + "|" + provider_id + "|" + feed_id;
}

sources::SourceError MappingProfileRegistry::make_config_error(
    const std::string& code,
    const std::string& context,
    const std::string& message) {
    sources::SourceError err;
    err.code = code;
    err.category = sources::ErrorCategory::Configuration;
    err.severity = sources::ErrorSeverity::ConfigurationIntervention;
    err.context = context;
    err.message = message;
    return err;
}

sources::Result<void> MappingProfileRegistry::load_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return sources::Result<void>::failure(make_config_error(
            "MAPPING_PROFILE_FILE_OPEN_FAILED",
            file_path,
            "Failed to open mapping profile config file: " + file_path));
    }

    nlohmann::json parsed;
    try {
        ifs >> parsed;
    } catch (const std::exception& ex) {
        return sources::Result<void>::failure(make_config_error(
            "MAPPING_PROFILE_JSON_PARSE_ERROR",
            file_path,
            std::string("Failed to parse JSON: ") + ex.what()));
    }

    return load_from_json(parsed, file_path);
}

sources::Result<void> MappingProfileRegistry::load_from_json(
    const nlohmann::json& j,
    const std::string& context) {
    if (!j.is_object()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE",
            context,
            "Root JSON element must be an object"));
    }

    if (!j.contains("profiles") || !j["profiles"].is_array() || j["profiles"].empty()) {
        return sources::Result<void>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE",
            context,
            "Configuration must contain a non-empty 'profiles' array"));
    }

    MappingProfileRegistry staged;
    if (j.contains("config_version") && j["config_version"].is_string()) {
        staged.config_version_ = j["config_version"].get<std::string>();
    } else if (j.contains("version") && j["version"].is_string()) {
        staged.config_version_ = j["version"].get<std::string>();
    }

    for (std::size_t idx = 0; idx < j["profiles"].size(); ++idx) {
        auto parsed_profile = parse_profile(j["profiles"][idx], context + "[profiles][" + std::to_string(idx) + "]");
        if (!parsed_profile.ok()) {
            return sources::Result<void>::failure(parsed_profile.error());
        }
        auto reg = staged.register_profile(std::move(parsed_profile).value());
        if (!reg.ok()) {
            return reg;
        }
    }

    *this = std::move(staged);
    return sources::Result<void>::success();
}

sources::Result<MappingProfile> MappingProfileRegistry::parse_profile(
    const nlohmann::json& item,
    const std::string& context) {
    if (!item.is_object()) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "Profile entry must be a JSON object"));
    }

    MappingProfile p;
    if (item.contains("profile_id") && item["profile_id"].is_string()) {
        p.profile_id = item["profile_id"].get<std::string>();
    }
    if (item.contains("version") && item["version"].is_string()) {
        p.version = item["version"].get<std::string>();
    }
    if (item.contains("source_id") && item["source_id"].is_string()) {
        p.source_id = item["source_id"].get<std::string>();
    }
    if (item.contains("provider_id") && item["provider_id"].is_string()) {
        p.provider_id = item["provider_id"].get<std::string>();
    }
    if (item.contains("feed_id") && item["feed_id"].is_string()) {
        p.feed_id = item["feed_id"].get<std::string>();
    }
    if (item.contains("case_insensitive_matching") && item["case_insensitive_matching"].is_boolean()) {
        p.case_insensitive_matching = item["case_insensitive_matching"].get<bool>();
    }
    if (item.contains("allow_aggregate_add_orders") && item["allow_aggregate_add_orders"].is_boolean()) {
        p.allow_aggregate_add_orders = item["allow_aggregate_add_orders"].get<bool>();
    }
    if (item.contains("is_l3_feed") && item["is_l3_feed"].is_boolean()) {
        p.is_l3_feed = item["is_l3_feed"].get<bool>();
    }

    if (item.contains("event_actions")) {
        if (!item["event_actions"].is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'event_actions' must be an object"));
        }
        for (const auto& [k, v] : item["event_actions"].items()) {
            if (!v.is_string()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "event_actions value for '" + k + "' must be a string"));
            }
            const auto parsed = parse_event_type(v.get<std::string>());
            if (!parsed.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown CanonicalEventType '" + v.get<std::string>() + "'"));
            }
            const std::string norm_k = MappingProfile::normalize_key(k, p.case_insensitive_matching);
            auto [it, inserted] = p.event_actions.emplace(norm_k, *parsed);
            if (!inserted && it->second != *parsed) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Conflicting event_actions alias '" + k + "'"));
            }
        }
    }

    if (item.contains("side_mapping")) {
        if (!item["side_mapping"].is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'side_mapping' must be an object"));
        }
        for (const auto& [k, v] : item["side_mapping"].items()) {
            if (!v.is_string()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "side_mapping value for '" + k + "' must be a string"));
            }
            const auto parsed = parse_canonical_side(v.get<std::string>());
            if (!parsed.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown CanonicalSide '" + v.get<std::string>() + "'"));
            }
            const std::string norm_k = MappingProfile::normalize_key(k, p.case_insensitive_matching);
            auto [it, inserted] = p.side_mapping.emplace(norm_k, *parsed);
            if (!inserted && it->second != *parsed) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Conflicting side_mapping alias '" + k + "'"));
            }
        }
    }

    if (item.contains("book_side_mapping")) {
        if (!item["book_side_mapping"].is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'book_side_mapping' must be an object"));
        }
        for (const auto& [k, v] : item["book_side_mapping"].items()) {
            if (!v.is_string()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "book_side_mapping value for '" + k + "' must be a string"));
            }
            const auto parsed = parse_canonical_side(v.get<std::string>());
            if (!parsed.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown CanonicalSide '" + v.get<std::string>() + "'"));
            }
            const std::string norm_k = MappingProfile::normalize_key(k, p.case_insensitive_matching);
            auto [it, inserted] = p.book_side_mapping.emplace(norm_k, *parsed);
            if (!inserted && it->second != *parsed) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Conflicting book_side_mapping alias '" + k + "'"));
            }
        }
    }

    if (item.contains("aggressor_side_mapping")) {
        if (!item["aggressor_side_mapping"].is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'aggressor_side_mapping' must be an object"));
        }
        for (const auto& [k, v] : item["aggressor_side_mapping"].items()) {
            if (!v.is_string()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "aggressor_side_mapping value for '" + k + "' must be a string"));
            }
            const auto parsed = parse_aggressor_side(v.get<std::string>());
            if (!parsed.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown AggressorSide '" + v.get<std::string>() + "'"));
            }
            const std::string norm_k = MappingProfile::normalize_key(k, p.case_insensitive_matching);
            auto [it, inserted] = p.aggressor_side_mapping.emplace(norm_k, *parsed);
            if (!inserted && it->second != *parsed) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Conflicting aggressor_side_mapping alias '" + k + "'"));
            }
        }
    }

    if (item.contains("trade_condition_mapping")) {
        if (!item["trade_condition_mapping"].is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'trade_condition_mapping' must be an object"));
        }
        for (const auto& [k, v] : item["trade_condition_mapping"].items()) {
            if (!v.is_string()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "trade_condition_mapping value for '" + k + "' must be a string"));
            }
            const auto parsed = parse_trade_condition(v.get<std::string>());
            if (!parsed.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown TradeCondition '" + v.get<std::string>() + "'"));
            }
            const std::string norm_k = MappingProfile::normalize_key(k, p.case_insensitive_matching);
            auto [it, inserted] = p.trade_condition_mapping.emplace(norm_k, *parsed);
            if (!inserted && it->second != *parsed) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Conflicting trade_condition_mapping alias '" + k + "'"));
            }
        }
    }

    if (item.contains("cancellation_semantics_mapping")) {
        if (!item["cancellation_semantics_mapping"].is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'cancellation_semantics_mapping' must be an object"));
        }
        for (const auto& [k, v] : item["cancellation_semantics_mapping"].items()) {
            if (!v.is_string()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "cancellation_semantics_mapping value for '" + k + "' must be a string"));
            }
            const auto parsed = parse_cancel_semantics(v.get<std::string>());
            if (!parsed.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown CancellationSemantics '" + v.get<std::string>() + "'"));
            }
            const std::string norm_k = MappingProfile::normalize_key(k, p.case_insensitive_matching);
            auto [it, inserted] = p.cancellation_semantics_mapping.emplace(norm_k, *parsed);
            if (!inserted && it->second != *parsed) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Conflicting cancellation_semantics_mapping alias '" + k + "'"));
            }
        }
    }

    if (item.contains("modification_semantics_mapping")) {
        if (!item["modification_semantics_mapping"].is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'modification_semantics_mapping' must be an object"));
        }
        for (const auto& [k, v] : item["modification_semantics_mapping"].items()) {
            if (!v.is_string()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "modification_semantics_mapping value for '" + k + "' must be a string"));
            }
            const auto parsed = parse_modify_semantics(v.get<std::string>());
            if (!parsed.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown ModificationSemantics '" + v.get<std::string>() + "'"));
            }
            const std::string norm_k = MappingProfile::normalize_key(k, p.case_insensitive_matching);
            auto [it, inserted] = p.modification_semantics_mapping.emplace(norm_k, *parsed);
            if (!inserted && it->second != *parsed) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Conflicting modification_semantics_mapping alias '" + k + "'"));
            }
        }
    }

    if (item.contains("price_config")) {
        const auto& pc = item["price_config"];
        if (!pc.is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'price_config' must be an object"));
        }
        if (pc.contains("representation") && pc["representation"].is_string()) {
            const auto rep = parse_price_representation(pc["representation"].get<std::string>());
            if (!rep.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown PriceRepresentation '" + pc["representation"].get<std::string>() + "'"));
            }
            p.price_config.representation = *rep;
        }
        if (pc.contains("scale") && pc["scale"].is_number_integer()) {
            p.price_config.scale = pc["scale"].get<std::int32_t>();
        }
        if (pc.contains("policy") && pc["policy"].is_string()) {
            const auto pol = parse_conversion_policy(pc["policy"].get<std::string>());
            if (!pol.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown ConversionPolicy '" + pc["policy"].get<std::string>() + "'"));
            }
            p.price_config.policy = *pol;
        }
        if (pc.contains("max_decimal_places") && pc["max_decimal_places"].is_number_unsigned()) {
            p.price_config.max_decimal_places = pc["max_decimal_places"].get<std::uint8_t>();
        }
        if (pc.contains("allow_negative_prices") && pc["allow_negative_prices"].is_boolean()) {
            p.price_config.allow_negative_prices = pc["allow_negative_prices"].get<bool>();
        }
    }

    if (item.contains("quantity_config")) {
        const auto& qc = item["quantity_config"];
        if (!qc.is_object()) {
            return sources::Result<MappingProfile>::failure(make_config_error(
                "INVALID_MAPPING_PROFILE", context, "'quantity_config' must be an object"));
        }
        if (qc.contains("representation") && qc["representation"].is_string()) {
            const auto rep = parse_quantity_representation(qc["representation"].get<std::string>());
            if (!rep.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown QuantityRepresentation '" + qc["representation"].get<std::string>() + "'"));
            }
            p.quantity_config.representation = *rep;
        }
        if (qc.contains("scale") && qc["scale"].is_number_integer()) {
            p.quantity_config.scale = qc["scale"].get<std::int32_t>();
        }
        if (qc.contains("policy") && qc["policy"].is_string()) {
            const auto pol = parse_conversion_policy(qc["policy"].get<std::string>());
            if (!pol.has_value()) {
                return sources::Result<MappingProfile>::failure(make_config_error(
                    "INVALID_MAPPING_PROFILE", context, "Unknown ConversionPolicy '" + qc["policy"].get<std::string>() + "'"));
            }
            p.quantity_config.policy = *pol;
        }
        if (qc.contains("apply_contract_multiplier") && qc["apply_contract_multiplier"].is_boolean()) {
            p.quantity_config.apply_contract_multiplier = qc["apply_contract_multiplier"].get<bool>();
        }
        if (qc.contains("allow_zero_quantity_on_cancel") && qc["allow_zero_quantity_on_cancel"].is_boolean()) {
            p.quantity_config.allow_zero_quantity_on_cancel = qc["allow_zero_quantity_on_cancel"].get<bool>();
        }
    }

    if (item.contains("fields") && item["fields"].is_object()) {
        const auto& f = item["fields"];
        auto assign_if = [&f](const char* key, std::string& dest) {
            if (f.contains(key) && f[key].is_string()) {
                dest = f[key].get<std::string>();
            }
        };
        assign_if("event_type_field", p.fields.event_type_field);
        assign_if("side_field", p.fields.side_field);
        assign_if("aggressor_side_field", p.fields.aggressor_side_field);
        assign_if("price_field", p.fields.price_field);
        assign_if("quantity_field", p.fields.quantity_field);
        assign_if("order_id_field", p.fields.order_id_field);
        assign_if("trade_id_field", p.fields.trade_id_field);
        assign_if("trade_condition_field", p.fields.trade_condition_field);
        assign_if("cancel_semantics_field", p.fields.cancel_semantics_field);
        assign_if("modify_semantics_field", p.fields.modify_semantics_field);
        assign_if("previous_price_field", p.fields.previous_price_field);
        assign_if("previous_quantity_field", p.fields.previous_quantity_field);
        assign_if("remaining_quantity_field", p.fields.remaining_quantity_field);
        assign_if("snapshot_type_field", p.fields.snapshot_type_field);
        assign_if("snapshot_completeness_field", p.fields.snapshot_completeness_field);
        assign_if("bids_field", p.fields.bids_field);
        assign_if("asks_field", p.fields.asks_field);
    }

    return sources::Result<MappingProfile>::success(std::move(p));
}

sources::Result<MappingProfile> MappingProfileRegistry::validate_and_normalize_profile(
    MappingProfile profile,
    const std::string& context) {
    if (profile.profile_id.empty()) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "MappingProfile 'profile_id' must not be empty"));
    }
    if (profile.version.empty()) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "MappingProfile '" + profile.profile_id + "' must have a non-empty 'version'"));
    }
    if (profile.event_actions.empty()) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "MappingProfile '" + profile.profile_id + "' must define non-empty 'event_actions'"));
    }
    if (profile.side_mapping.empty()) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "MappingProfile '" + profile.profile_id + "' must define non-empty 'side_mapping'"));
    }
    if (profile.price_config.scale < 0 || profile.price_config.scale > 12) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "MappingProfile '" + profile.profile_id + "' has out-of-range price_config.scale"));
    }
    if (profile.price_config.max_decimal_places > 12) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "MappingProfile '" + profile.profile_id + "' has max_decimal_places > 12"));
    }
    if (profile.quantity_config.scale < 0 || profile.quantity_config.scale > 12) {
        return sources::Result<MappingProfile>::failure(make_config_error(
            "INVALID_MAPPING_PROFILE", context, "MappingProfile '" + profile.profile_id + "' has out-of-range quantity_config.scale"));
    }

    auto norm_actions = normalize_alias_map(
        profile.event_actions, profile.case_insensitive_matching, true, CanonicalEventType::Unknown,
        "event_actions", profile.profile_id, context);
    if (!norm_actions.ok()) return sources::Result<MappingProfile>::failure(norm_actions.error());
    profile.event_actions = std::move(norm_actions).value();

    auto norm_sides = normalize_alias_map(
        profile.side_mapping, profile.case_insensitive_matching, true, CanonicalSide::Unknown,
        "side_mapping", profile.profile_id, context);
    if (!norm_sides.ok()) return sources::Result<MappingProfile>::failure(norm_sides.error());
    profile.side_mapping = std::move(norm_sides).value();

    auto norm_book_sides = normalize_alias_map(
        profile.book_side_mapping, profile.case_insensitive_matching, true, CanonicalSide::Unknown,
        "book_side_mapping", profile.profile_id, context);
    if (!norm_book_sides.ok()) return sources::Result<MappingProfile>::failure(norm_book_sides.error());
    profile.book_side_mapping = std::move(norm_book_sides).value();

    auto norm_aggressor = normalize_alias_map(
        profile.aggressor_side_mapping, profile.case_insensitive_matching, false, AggressorSide::Unknown,
        "aggressor_side_mapping", profile.profile_id, context);
    if (!norm_aggressor.ok()) return sources::Result<MappingProfile>::failure(norm_aggressor.error());
    profile.aggressor_side_mapping = std::move(norm_aggressor).value();

    auto norm_trade_cond = normalize_alias_map(
        profile.trade_condition_mapping, profile.case_insensitive_matching, false, TradeCondition::Unknown,
        "trade_condition_mapping", profile.profile_id, context);
    if (!norm_trade_cond.ok()) return sources::Result<MappingProfile>::failure(norm_trade_cond.error());
    profile.trade_condition_mapping = std::move(norm_trade_cond).value();

    auto norm_cancel = normalize_alias_map(
        profile.cancellation_semantics_mapping, profile.case_insensitive_matching, false, CancellationSemantics::Unknown,
        "cancellation_semantics_mapping", profile.profile_id, context);
    if (!norm_cancel.ok()) return sources::Result<MappingProfile>::failure(norm_cancel.error());
    profile.cancellation_semantics_mapping = std::move(norm_cancel).value();

    auto norm_modify = normalize_alias_map(
        profile.modification_semantics_mapping, profile.case_insensitive_matching, false, ModificationSemantics::Unknown,
        "modification_semantics_mapping", profile.profile_id, context);
    if (!norm_modify.ok()) return sources::Result<MappingProfile>::failure(norm_modify.error());
    profile.modification_semantics_mapping = std::move(norm_modify).value();

    return sources::Result<MappingProfile>::success(std::move(profile));
}

sources::Result<void> MappingProfileRegistry::register_profile(MappingProfile profile) {
    auto validated = validate_and_normalize_profile(std::move(profile), "MappingProfileRegistry::register_profile");
    if (!validated.ok()) {
        return sources::Result<void>::failure(validated.error());
    }
    MappingProfile clean = std::move(validated).value();

    if (profiles_by_id_.find(clean.profile_id) != profiles_by_id_.end()) {
        return sources::Result<void>::failure(make_config_error(
            "DUPLICATE_MAPPING_PROFILE",
            "MappingProfileRegistry::register_profile",
            "Duplicate mapping profile_id: '" + clean.profile_id + "'"));
    }

    const std::string scope_key = make_scope_key(clean.source_id, clean.provider_id, clean.feed_id);
    if (scope_to_profile_id_.find(scope_key) != scope_to_profile_id_.end()) {
        return sources::Result<void>::failure(make_config_error(
            "DUPLICATE_MAPPING_PROFILE_SCOPE",
            "MappingProfileRegistry::register_profile",
            "Duplicate mapping profile scope (source_id='" + clean.source_id +
                "', provider_id='" + clean.provider_id + "', feed_id='" + clean.feed_id + "')"));
    }

    const std::string id = clean.profile_id;
    scope_to_profile_id_.emplace(scope_key, id);
    profiles_by_id_.emplace(id, std::move(clean));
    return sources::Result<void>::success();
}

std::optional<MappingProfile> MappingProfileRegistry::resolve(
    const std::string& source_id,
    const std::string& provider_id,
    const std::string& feed_id) const {
    const std::vector<std::string> candidates = {
        make_scope_key(source_id, provider_id, feed_id),
        make_scope_key(source_id, provider_id, ""),
        make_scope_key(source_id, "", feed_id),
        make_scope_key(source_id, "", ""),
        make_scope_key("", provider_id, feed_id),
        make_scope_key("", provider_id, ""),
        make_scope_key("", "", "")
    };

    for (const auto& key : candidates) {
        auto it = scope_to_profile_id_.find(key);
        if (it != scope_to_profile_id_.end()) {
            auto pit = profiles_by_id_.find(it->second);
            if (pit != profiles_by_id_.end()) {
                return pit->second;
            }
        }
    }
    return std::nullopt;
}

const MappingProfile* MappingProfileRegistry::find_by_id(const std::string& profile_id) const noexcept {
    auto it = profiles_by_id_.find(profile_id);
    if (it == profiles_by_id_.end()) {
        return nullptr;
    }
    return &it->second;
}

void MappingProfileRegistry::clear() {
    profiles_by_id_.clear();
    scope_to_profile_id_.clear();
}

} // namespace lob::ingestion::event_normalization
