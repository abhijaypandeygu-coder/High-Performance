#include "ingestion/timestamps/config/timestamp_config.hpp"

#include <fstream>
#include <optional>

namespace lob::ingestion::timestamps {

namespace {

sources::SourceError make_ts_cfg_error(std::string code,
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

std::optional<TimestampUnit> parse_unit(const std::string& s) {
    if (s == "seconds" || s == "s") return TimestampUnit::Seconds;
    if (s == "milliseconds" || s == "ms") return TimestampUnit::Milliseconds;
    if (s == "microseconds" || s == "us") return TimestampUnit::Microseconds;
    if (s == "nanoseconds" || s == "ns") return TimestampUnit::Nanoseconds;
    if (s == "unknown") return TimestampUnit::Unknown;
    return std::nullopt;
}

std::optional<TimestampFormatType> parse_format(const std::string& s) {
    if (s == "epoch_numeric" || s == "numeric" || s == "unix") return TimestampFormatType::EpochNumeric;
    if (s == "ISO8601" || s == "iso8601") return TimestampFormatType::Iso8601;
    return std::nullopt;
}

std::optional<ReceiveTimeSemantics> parse_semantics(const std::string& s) {
    if (s == "unspecified") return ReceiveTimeSemantics::Unspecified;
    if (s == "provider_gateway_receive") return ReceiveTimeSemantics::ProviderGatewayReceive;
    if (s == "client_network_receive") return ReceiveTimeSemantics::ClientNetworkReceive;
    if (s == "feed_handler_receive") return ReceiveTimeSemantics::FeedHandlerReceive;
    if (s == "local_application_receive") return ReceiveTimeSemantics::LocalApplicationReceive;
    return std::nullopt;
}

std::optional<AmbiguousTimezonePolicy> parse_ambig_policy(const std::string& s) {
    if (s == "reject") return AmbiguousTimezonePolicy::Reject;
    if (s == "prefer_earliest") return AmbiguousTimezonePolicy::PreferEarliest;
    if (s == "prefer_latest") return AmbiguousTimezonePolicy::PreferLatest;
    return std::nullopt;
}

std::optional<AnomalyPolicy> parse_anom_policy(const std::string& s) {
    if (s == "ignore") return AnomalyPolicy::Ignore;
    if (s == "info") return AnomalyPolicy::Info;
    if (s == "warn" || s == "warning") return AnomalyPolicy::Warn;
    if (s == "error") return AnomalyPolicy::Error;
    return std::nullopt;
}

sources::Result<TimestampFieldConfig> parse_field_cfg(const nlohmann::json& j,
                                                      bool default_enabled,
                                                      bool default_required,
                                                      const std::string& context) {
    TimestampFieldConfig fc;
    fc.enabled = j.value("enabled", default_enabled);
    fc.field = j.value("field", std::string{"timestamp"});
    fc.timezone = j.value("timezone", std::string{"UTC"});
    fc.required = j.value("required", default_required);
    fc.allow_unit_inference = j.value("allow_unit_inference", false);

    if (j.contains("unit")) {
        auto u = parse_unit(j["unit"].get<std::string>());
        if (!u.has_value()) {
            return sources::Result<TimestampFieldConfig>::failure(make_ts_cfg_error(
                "TS_CONFIG_INVALID_UNIT", context,
                "Invalid timestamp unit: " + j["unit"].get<std::string>()));
        }
        fc.unit = *u;
    }

    if (j.contains("format")) {
        auto f = parse_format(j["format"].get<std::string>());
        if (!f.has_value()) {
            return sources::Result<TimestampFieldConfig>::failure(make_ts_cfg_error(
                "TS_CONFIG_INVALID_FORMAT", context,
                "Invalid timestamp format: " + j["format"].get<std::string>()));
        }
        fc.format = *f;
    }

    if (j.contains("semantics")) {
        auto sem = parse_semantics(j["semantics"].get<std::string>());
        if (!sem.has_value()) {
            return sources::Result<TimestampFieldConfig>::failure(make_ts_cfg_error(
                "TS_CONFIG_INVALID_SEMANTICS", context,
                "Invalid receive_timestamp semantics: " + j["semantics"].get<std::string>()));
        }
        fc.semantics = *sem;
    }

    return sources::Result<TimestampFieldConfig>::success(std::move(fc));
}

} // namespace

sources::Result<TimestampNormalizationConfig> TimestampConfigLoader::load_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return sources::Result<TimestampNormalizationConfig>::failure(make_ts_cfg_error(
            "TS_CONFIG_FILE_NOT_FOUND", file_path,
            "Unable to open timestamp config file: " + file_path));
    }

    nlohmann::json j;
    try {
        ifs >> j;
    } catch (const nlohmann::json::exception& ex) {
        return sources::Result<TimestampNormalizationConfig>::failure(make_ts_cfg_error(
            "TS_CONFIG_JSON_ERROR", file_path,
            std::string("JSON parse error: ") + ex.what()));
    }
    return load_from_json(j, file_path);
}

sources::Result<TimestampNormalizationConfig> TimestampConfigLoader::load_from_json(
    const nlohmann::json& j,
    const std::string& context) {
    if (!j.is_object()) {
        return sources::Result<TimestampNormalizationConfig>::failure(make_ts_cfg_error(
            "TS_CONFIG_INVALID_ROOT", context, "Timestamp config must be a JSON object"));
    }

    TimestampNormalizationConfig cfg;
    cfg.default_source_config.receive_timestamp.enabled = false;
    cfg.default_source_config.receive_timestamp.required = false;
    cfg.default_source_config.receive_timestamp.field = "receive_timestamp";

    if (j.contains("timestamp_normalization") && j["timestamp_normalization"].is_object()) {
        const auto& tn = j["timestamp_normalization"];
        cfg.config_version = tn.value("config_version", std::string{"1.0"});
        cfg.canonical_unit = tn.value("canonical_unit", std::string{"nanoseconds"});
        cfg.canonical_timezone = tn.value("canonical_timezone", std::string{"UTC"});
        cfg.capture_local_ingestion_time = tn.value("capture_local_ingestion_time", true);
        cfg.preserve_original_timestamp = tn.value("preserve_original_timestamp", true);
        cfg.record_transformation_history = tn.value("record_transformation_history", true);
    }

    if (j.contains("sources") && j["sources"].is_object()) {
        for (auto it = j["sources"].begin(); it != j["sources"].end(); ++it) {
            if (!it.value().is_object()) {
                return sources::Result<TimestampNormalizationConfig>::failure(make_ts_cfg_error(
                    "TS_CONFIG_INVALID_SOURCE", context,
                    "Source timestamp config must be an object for: " + it.key()));
            }
            SourceTimestampConfig sc = cfg.default_source_config;
            if (it.value().contains("exchange_timestamp")) {
                auto ex = parse_field_cfg(it.value()["exchange_timestamp"], true, true, context);
                if (!ex.ok()) return sources::Result<TimestampNormalizationConfig>::failure(ex.error());
                sc.exchange_timestamp = std::move(ex.value());
            }
            if (it.value().contains("receive_timestamp")) {
                auto rx = parse_field_cfg(it.value()["receive_timestamp"], false, false, context);
                if (!rx.ok()) return sources::Result<TimestampNormalizationConfig>::failure(rx.error());
                sc.receive_timestamp = std::move(rx.value());
            }
            cfg.sources[it.key()] = std::move(sc);
        }
    }

    if (j.contains("consistency") && j["consistency"].is_object()) {
        const auto& c = j["consistency"];
        cfg.consistency.max_future_skew_ms = c.value("max_future_skew_ms", std::int64_t{1000});
        cfg.consistency.max_observed_delivery_delay_ms = c.value("max_observed_delivery_delay_ms", std::int64_t{5000});
        cfg.consistency.min_valid_epoch_sec = c.value("min_valid_epoch_sec", std::int64_t{946684800});
        cfg.consistency.allow_negative_epoch = c.value("allow_negative_epoch", false);
        cfg.consistency.clock_offset_ns = c.value("clock_offset_ns", std::int64_t{0});

        if (c.contains("negative_delay_policy")) {
            auto p = parse_anom_policy(c["negative_delay_policy"].get<std::string>());
            if (!p.has_value()) {
                return sources::Result<TimestampNormalizationConfig>::failure(make_ts_cfg_error(
                    "TS_CONFIG_INVALID_POLICY", context, "Invalid negative_delay_policy"));
            }
            cfg.consistency.negative_delay_policy = *p;
        }
        if (c.contains("future_skew_policy")) {
            auto p = parse_anom_policy(c["future_skew_policy"].get<std::string>());
            if (!p.has_value()) {
                return sources::Result<TimestampNormalizationConfig>::failure(make_ts_cfg_error(
                    "TS_CONFIG_INVALID_POLICY", context, "Invalid future_skew_policy"));
            }
            cfg.consistency.future_skew_policy = *p;
        }
        if (c.contains("ambiguous_timezone_policy")) {
            auto p = parse_ambig_policy(c["ambiguous_timezone_policy"].get<std::string>());
            if (!p.has_value()) {
                return sources::Result<TimestampNormalizationConfig>::failure(make_ts_cfg_error(
                    "TS_CONFIG_INVALID_AMBIG_POLICY", context, "Invalid ambiguous_timezone_policy"));
            }
            cfg.consistency.ambiguous_timezone_policy = *p;
        }
    }

    return sources::Result<TimestampNormalizationConfig>::success(std::move(cfg));
}

} // namespace lob::ingestion::timestamps
