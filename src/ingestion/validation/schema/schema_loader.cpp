#include "ingestion/validation/schema/schema_registry.hpp"

#include <fstream>

namespace lob::ingestion::validation {

namespace {

sources::SourceError make_loader_error(std::string code,
                                       const std::string& context,
                                       std::string message) {
    return sources::SourceError{
        std::move(code),
        sources::ErrorCategory::Configuration,
        sources::ErrorSeverity::ConfigurationIntervention,
        "",
        context,
        std::nullopt,
        std::nullopt,
        std::move(message)
    };
}

FieldRequirement parse_req(const std::string& s) {
    if (s == "optional") return FieldRequirement::Optional;
    if (s == "conditional") return FieldRequirement::Conditional;
    return FieldRequirement::Required;
}

CanonicalEventAction parse_action_enum(const std::string& s) {
    if (s == "ADD") return CanonicalEventAction::Add;
    if (s == "CANCEL") return CanonicalEventAction::Cancel;
    if (s == "MODIFY") return CanonicalEventAction::Modify;
    if (s == "TRADE") return CanonicalEventAction::Trade;
    if (s == "SNAPSHOT") return CanonicalEventAction::Snapshot;
    return CanonicalEventAction::Custom;
}

} // namespace

sources::Result<void> SchemaRegistry::load_event_schemas_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return sources::Result<void>::failure(make_loader_error(
            "EVENT_SCHEMA_FILE_NOT_FOUND", file_path,
            "Unable to open event schema file: " + file_path));
    }

    nlohmann::json j;
    try {
        ifs >> j;
    } catch (const nlohmann::json::exception& ex) {
        return sources::Result<void>::failure(make_loader_error(
            "EVENT_SCHEMA_JSON_ERROR", file_path,
            std::string("JSON parse error: ") + ex.what()));
    }
    return load_event_schemas_from_json(j, file_path);
}

sources::Result<void> SchemaRegistry::load_event_schemas_from_json(const nlohmann::json& j,
                                                                   const std::string& context) {
    if (!j.is_object()) {
        return sources::Result<void>::failure(make_loader_error(
            "EVENT_SCHEMA_INVALID_ROOT", context, "Event schema JSON must be an object"));
    }

    if (j.contains("schema_version") && j["schema_version"].is_string()) {
        schema_version_ = j["schema_version"].get<std::string>();
    }

    if (j.contains("events") && j["events"].is_array()) {
        for (const auto& ev : j["events"]) {
            if (!ev.is_object() || !ev.contains("action") || !ev["action"].is_string()) {
                return sources::Result<void>::failure(make_loader_error(
                    "EVENT_SCHEMA_INVALID_ENTRY", context, "Event schema entry missing 'action'"));
            }
            EventSchema schema;
            schema.action_name = ev["action"].get<std::string>();
            schema.canonical_action = parse_action_enum(schema.action_name);
            schema.instrument = parse_req(ev.value("instrument", std::string{"required"}));
            schema.timestamp = parse_req(ev.value("timestamp", std::string{"required"}));
            schema.side = parse_req(ev.value("side", std::string{"required"}));
            schema.price = parse_req(ev.value("price", std::string{"required"}));
            schema.quantity = parse_req(ev.value("quantity", std::string{"required"}));
            schema.order_id = parse_req(ev.value("order_id", std::string{"optional"}));
            schema.sequence = parse_req(ev.value("sequence", std::string{"optional"}));
            schema.require_positive_quantity = ev.value("require_positive_quantity", true);
            schema.enforce_lot_size = ev.value("enforce_lot_size", true);
            schema.enforce_tick_size = ev.value("enforce_tick_size", true);
            schema.is_aggregate_depth = ev.value("is_aggregate_depth", false);
            register_event_schema(std::move(schema));
        }
    }

    if (j.contains("event_aliases") && j["event_aliases"].is_array()) {
        for (const auto& item : j["event_aliases"]) {
            const std::string src = item.value("source_id", std::string{});
            const std::string alias = item.value("alias", std::string{});
            const std::string target = item.value("canonical", std::string{});
            if (alias.empty() || target.empty()) {
                return sources::Result<void>::failure(make_loader_error(
                    "EVENT_ALIAS_INVALID", context, "Event alias requires 'alias' and 'canonical'"));
            }
            auto res = register_event_alias(src, alias, target);
            if (!res.ok()) return res;
        }
    }

    if (j.contains("side_aliases") && j["side_aliases"].is_array()) {
        for (const auto& item : j["side_aliases"]) {
            const std::string src = item.value("source_id", std::string{});
            const std::string alias = item.value("alias", std::string{});
            const std::string target = item.value("canonical", std::string{});
            if (alias.empty() || (target != "BUY" && target != "SELL")) {
                return sources::Result<void>::failure(make_loader_error(
                    "SIDE_ALIAS_INVALID", context, "Side alias requires 'alias' and canonical BUY/SELL"));
            }
            auto res = register_side_alias(src, alias, target == "BUY" ? CanonicalSide::Buy : CanonicalSide::Sell);
            if (!res.ok()) return res;
        }
    }

    return sources::Result<void>::success();
}

sources::Result<void> SchemaRegistry::load_instrument_rules_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return sources::Result<void>::failure(make_loader_error(
            "INSTRUMENT_RULES_FILE_NOT_FOUND", file_path,
            "Unable to open instrument rules file: " + file_path));
    }

    nlohmann::json j;
    try {
        ifs >> j;
    } catch (const nlohmann::json::exception& ex) {
        return sources::Result<void>::failure(make_loader_error(
            "INSTRUMENT_RULES_JSON_ERROR", file_path,
            std::string("JSON parse error: ") + ex.what()));
    }
    return load_instrument_rules_from_json(j, file_path);
}

sources::Result<void> SchemaRegistry::load_instrument_rules_from_json(const nlohmann::json& j,
                                                                      const std::string& context) {
    if (!j.is_object() || !j.contains("rules") || !j["rules"].is_array()) {
        return sources::Result<void>::failure(make_loader_error(
            "INSTRUMENT_RULES_INVALID_SCHEMA", context,
            "Instrument rules JSON must contain a 'rules' array"));
    }

    if (j.contains("rule_version") && j["rule_version"].is_string()) {
        instrument_rule_version_ = j["rule_version"].get<std::string>();
    }

    for (const auto& item : j["rules"]) {
        if (!item.is_object() || !item.contains("instrument_id") || !item["instrument_id"].is_string()) {
            return sources::Result<void>::failure(make_loader_error(
                "INSTRUMENT_RULE_MISSING_ID", context, "Instrument rule requires 'instrument_id'"));
        }

        InstrumentRule rule;
        rule.instrument_id = item["instrument_id"].get<std::string>();
        rule.asset_class = item.value("asset_class", std::string{"EQUITY"});
        rule.rule_version = item.value("rule_version", instrument_rule_version_);
        rule.tick_size_str = item.value("tick_size", std::string{"0.01"});
        rule.lot_size_str = item.value("lot_size", std::string{"1"});
        rule.require_positive_price = item.value("require_positive_price", true);
        rule.allow_fractional_quantity = item.value("allow_fractional_quantity", false);
        rule.max_price_precision = item.value("max_price_precision", std::uint8_t{8});
        rule.max_quantity_precision = item.value("max_quantity_precision", std::uint8_t{4});

        auto parse_opt_dec = [&](const char* key, std::optional<DecimalValue>& out) -> sources::Result<void> {
            if (!item.contains(key)) return sources::Result<void>::success();
            if (!item[key].is_string()) {
                return sources::Result<void>::failure(make_loader_error(
                    "INSTRUMENT_RULE_INVALID_DECIMAL_TYPE", context,
                    std::string("Field '") + key + "' must be a decimal string"));
            }
            auto [dec, err] = DecimalValue::parse(item[key].get<std::string>());
            if (err != DecimalParseError::None || !dec.has_value()) {
                return sources::Result<void>::failure(make_loader_error(
                    "INSTRUMENT_RULE_INVALID_DECIMAL", context,
                    std::string("Invalid decimal for '") + key + "': " + item[key].get<std::string>()));
            }
            out = dec;
            return sources::Result<void>::success();
        };

        for (auto& [k, target] : {
                 std::pair{"min_price", &rule.min_price},
                 std::pair{"max_price", &rule.max_price},
                 std::pair{"min_quantity", &rule.min_quantity},
                 std::pair{"max_quantity", &rule.max_quantity}
             }) {
            auto r = parse_opt_dec(k, *target);
            if (!r.ok()) return r;
        }

        register_instrument_rule(std::move(rule));
    }

    return sources::Result<void>::success();
}

} // namespace lob::ingestion::validation
