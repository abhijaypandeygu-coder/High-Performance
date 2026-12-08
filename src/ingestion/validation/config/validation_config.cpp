#include "ingestion/validation/config/validation_config.hpp"

#include <fstream>
#include <optional>

namespace lob::ingestion::validation {

namespace {

sources::SourceError make_val_cfg_error(std::string code,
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

std::optional<PolicyAction> parse_policy_action(const std::string& s) {
    if (s == "reject") return PolicyAction::Reject;
    if (s == "quarantine") return PolicyAction::Quarantine;
    if (s == "requires_review" || s == "review") return PolicyAction::RequiresReview;
    return std::nullopt;
}

std::optional<TimestampFormat> parse_ts_format(const std::string& s) {
    if (s == "unix_seconds" || s == "seconds") return TimestampFormat::UnixSeconds;
    if (s == "unix_milliseconds" || s == "milliseconds") return TimestampFormat::UnixMilliseconds;
    if (s == "unix_microseconds" || s == "microseconds") return TimestampFormat::UnixMicroseconds;
    if (s == "unix_nanoseconds" || s == "nanoseconds") return TimestampFormat::UnixNanoseconds;
    if (s == "iso8601") return TimestampFormat::Iso8601;
    return std::nullopt;
}

} // namespace

sources::Result<ValidationConfig> ValidationConfigLoader::load_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
            "VALIDATION_CONFIG_FILE_NOT_FOUND", file_path,
            "Unable to open validation config file: " + file_path));
    }

    nlohmann::json j;
    try {
        ifs >> j;
    } catch (const nlohmann::json::exception& ex) {
        return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
            "VALIDATION_CONFIG_JSON_ERROR", file_path,
            std::string("JSON parse error: ") + ex.what()));
    }

    return load_from_json(j, file_path);
}

sources::Result<ValidationConfig> ValidationConfigLoader::load_from_json(const nlohmann::json& j,
                                                                         const std::string& context) {
    if (!j.is_object()) {
        return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
            "VALIDATION_CONFIG_INVALID_ROOT", context,
            "Validation configuration must be a JSON object"));
    }

    ValidationConfig cfg;
    if (!j.contains("schema_version") || !j["schema_version"].is_string() ||
        j["schema_version"].get<std::string>().empty()) {
        return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
            "VALIDATION_CONFIG_MISSING_VERSION", context,
            "Missing required string field 'schema_version'"));
    }
    cfg.schema_version = j["schema_version"].get<std::string>();

    if (j.contains("validation")) {
        if (!j["validation"].is_object()) {
            return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
                "VALIDATION_CONFIG_INVALID_SWITCHES", context,
                "'validation' must be a JSON object"));
        }
        const auto& v = j["validation"];
        cfg.switches.required_fields = v.value("required_fields", true);
        cfg.switches.data_types = v.value("data_types", true);
        cfg.switches.price_range = v.value("price_range", true);
        cfg.switches.quantity_range = v.value("quantity_range", true);
        cfg.switches.side_validation = v.value("side_validation", true);
        cfg.switches.event_action_validation = v.value("event_action_validation", true);
        cfg.switches.tick_size_validation = v.value("tick_size_validation", true);
        cfg.switches.lot_size_validation = v.value("lot_size_validation", true);
        cfg.switches.cross_field_validation = v.value("cross_field_validation", true);
    }

    if (j.contains("policies")) {
        if (!j["policies"].is_object()) {
            return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
                "VALIDATION_CONFIG_INVALID_POLICIES", context,
                "'policies' must be a JSON object"));
        }
        const auto& p = j["policies"];
        auto parse_pol = [&](const char* key, PolicyAction& out) -> sources::Result<void> {
            if (!p.contains(key)) return sources::Result<void>::success();
            if (!p[key].is_string()) {
                return sources::Result<void>::failure(make_val_cfg_error(
                    "VALIDATION_CONFIG_INVALID_POLICY_TYPE", context,
                    std::string("Policy '") + key + "' must be a string"));
            }
            auto act = parse_policy_action(p[key].get<std::string>());
            if (!act.has_value()) {
                return sources::Result<void>::failure(make_val_cfg_error(
                    "VALIDATION_CONFIG_INVALID_POLICY_VALUE", context,
                    std::string("Invalid policy value for '") + key + "': " + p[key].get<std::string>()));
            }
            out = *act;
            return sources::Result<void>::success();
        };

        for (auto& [k, target] : {
                 std::pair{"unknown_event_action", &cfg.policies.unknown_event_action},
                 std::pair{"unknown_side", &cfg.policies.unknown_side},
                 std::pair{"missing_tick_size", &cfg.policies.missing_tick_size},
                 std::pair{"missing_lot_size", &cfg.policies.missing_lot_size},
                 std::pair{"malformed_record", &cfg.policies.malformed_record}
             }) {
            auto r = parse_pol(k, *target);
            if (!r.ok()) return sources::Result<ValidationConfig>::failure(r.error());
        }

        cfg.policies.collect_all_errors = p.value("collect_all_errors", true);
        cfg.policies.require_internal_instrument_id = p.value("require_internal_instrument_id", false);
        cfg.policies.case_sensitive_aliases = p.value("case_sensitive_aliases", false);
    }

    if (j.contains("quarantine")) {
        if (!j["quarantine"].is_object()) {
            return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
                "VALIDATION_CONFIG_INVALID_QUARANTINE", context,
                "'quarantine' must be a JSON object"));
        }
        const auto& q = j["quarantine"];
        cfg.quarantine.enabled = q.value("enabled", true);
        cfg.quarantine.format = q.value("format", std::string{"jsonl"});
        cfg.quarantine.path = q.value("path", std::string{"./data/quarantine/"});
        cfg.quarantine.preserve_raw_record = q.value("preserve_raw_record", true);
        cfg.quarantine.retention_days = q.value("retention_days", std::uint32_t{90});

        if (cfg.quarantine.format != "jsonl" && cfg.quarantine.format != "parquet") {
            return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
                "VALIDATION_CONFIG_UNSUPPORTED_QUARANTINE_FORMAT", context,
                "Unsupported quarantine format: " + cfg.quarantine.format));
        }
    }

    if (j.contains("accepted_timestamp_formats")) {
        if (!j["accepted_timestamp_formats"].is_array() || j["accepted_timestamp_formats"].empty()) {
            return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
                "VALIDATION_CONFIG_INVALID_TS_FORMATS", context,
                "'accepted_timestamp_formats' must be a non-empty array"));
        }
        cfg.accepted_timestamp_formats.clear();
        for (const auto& item : j["accepted_timestamp_formats"]) {
            if (!item.is_string()) {
                return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
                    "VALIDATION_CONFIG_INVALID_TS_FORMAT_ITEM", context,
                    "Timestamp format entries must be strings"));
            }
            auto fmt = parse_ts_format(item.get<std::string>());
            if (!fmt.has_value()) {
                return sources::Result<ValidationConfig>::failure(make_val_cfg_error(
                    "VALIDATION_CONFIG_UNKNOWN_TS_FORMAT", context,
                    "Unknown timestamp format: " + item.get<std::string>()));
            }
            cfg.accepted_timestamp_formats.push_back(*fmt);
        }
    }

    return sources::Result<ValidationConfig>::success(std::move(cfg));
}

} // namespace lob::ingestion::validation
