#include "ingestion/sources/config/source_config.hpp"

#include <filesystem>
#include <fstream>
#include <unordered_set>

namespace lob::ingestion::sources {

namespace {

ErrorHandlingPolicy parse_error_policy(const std::string& value) {
    if (value == "fail_fast") return ErrorHandlingPolicy::FailFast;
    if (value == "record_audit_only") return ErrorHandlingPolicy::RecordAuditOnly;
    return ErrorHandlingPolicy::QuarantineAndContinue;
}

TimestampPrecision parse_timestamp_precision(const std::string& value) {
    if (value == "seconds" || value == "s") return TimestampPrecision::Seconds;
    if (value == "milliseconds" || value == "ms") return TimestampPrecision::Milliseconds;
    if (value == "microseconds" || value == "us") return TimestampPrecision::Microseconds;
    if (value == "nanoseconds" || value == "ns") return TimestampPrecision::Nanoseconds;
    return TimestampPrecision::Nanoseconds;
}

SourceError make_config_error(std::string code, std::string source_id, std::string context, std::string message) {
    return SourceError{
        std::move(code),
        ErrorCategory::Configuration,
        ErrorSeverity::ConfigurationIntervention,
        std::move(source_id),
        std::move(context),
        std::nullopt,
        std::nullopt,
        std::move(message)
    };
}

} // namespace

Result<SourceConfig> SourceConfigLoader::parse_source(const nlohmann::json& j) {
    if (!j.is_object()) {
        return Result<SourceConfig>::failure(make_config_error(
            "CONFIG_INVALID_OBJECT", "", "source_config", "Source configuration entry must be a JSON object"));
    }

    SourceConfig cfg;
    if (!j.contains("source_id") || !j["source_id"].is_string() || j["source_id"].get<std::string>().empty()) {
        return Result<SourceConfig>::failure(make_config_error(
            "CONFIG_MISSING_SOURCE_ID", "", "source_config", "Missing or empty required field 'source_id'"));
    }
    cfg.source_id = j["source_id"].get<std::string>();

    if (!j.contains("type") || !j["type"].is_string()) {
        return Result<SourceConfig>::failure(make_config_error(
            "CONFIG_MISSING_TYPE", cfg.source_id, "source_config", "Missing required field 'type'"));
    }
    auto parsed_type = parse_source_type(j["type"].get<std::string>());
    if (!parsed_type.has_value()) {
        return Result<SourceConfig>::failure(make_config_error(
            "CONFIG_INVALID_TYPE", cfg.source_id, "source_config",
            "Unsupported source type: " + j["type"].get<std::string>()));
    }
    cfg.type = *parsed_type;

    cfg.name = j.value("name", cfg.source_id);
    cfg.enabled = j.value("enabled", true);
    cfg.path = j.value("path", std::string{});
    cfg.batch_size = j.value("batch_size", std::size_t{10000});
    cfg.priority = j.value("priority", 100);
    cfg.instrument_mapping_path = j.value("instrument_mapping", std::string{});
    cfg.error_policy = parse_error_policy(j.value("error_policy", std::string{"quarantine_and_continue"}));

    if (j.contains("instruments") && j["instruments"].is_array()) {
        for (const auto& inst : j["instruments"]) {
            if (inst.is_string()) {
                cfg.instruments.push_back(inst.get<std::string>());
            }
        }
    }

    if (j.contains("column_mapping") && j["column_mapping"].is_object()) {
        for (auto it = j["column_mapping"].begin(); it != j["column_mapping"].end(); ++it) {
            if (it.value().is_string()) {
                cfg.column_mapping[it.key()] = it.value().get<std::string>();
            }
        }
    }

    if (cfg.type == SourceType::Csv) {
        const auto& csv_j = j.contains("csv") && j["csv"].is_object() ? j["csv"] : j;
        if (csv_j.contains("delimiter") && csv_j["delimiter"].is_string() && !csv_j["delimiter"].get<std::string>().empty()) {
            cfg.csv.delimiter = csv_j["delimiter"].get<std::string>()[0];
        }
        if (csv_j.contains("quote_char") && csv_j["quote_char"].is_string() && !csv_j["quote_char"].get<std::string>().empty()) {
            cfg.csv.quote_char = csv_j["quote_char"].get<std::string>()[0];
        }
        if (csv_j.contains("escape_char") && csv_j["escape_char"].is_string() && !csv_j["escape_char"].get<std::string>().empty()) {
            cfg.csv.escape_char = csv_j["escape_char"].get<std::string>()[0];
        }
        cfg.csv.has_header = csv_j.value("has_header", true);
        cfg.csv.encoding = csv_j.value("encoding", std::string{"utf-8"});
        cfg.csv.recursive = csv_j.value("recursive", false);
    } else if (cfg.type == SourceType::Parquet) {
        const auto& pq_j = j.contains("parquet") && j["parquet"].is_object() ? j["parquet"] : j;
        cfg.parquet.partitioned = pq_j.value("partitioned", false);
        cfg.parquet.timestamp_precision = parse_timestamp_precision(pq_j.value("timestamp_precision", std::string{"ns"}));
    } else if (cfg.type == SourceType::Synthetic) {
        const auto& syn_j = j.contains("synthetic") && j["synthetic"].is_object() ? j["synthetic"] : j;
        cfg.synthetic.seed = syn_j.value("seed", std::uint64_t{42});
        cfg.synthetic.event_count = syn_j.value("event_count", std::uint64_t{10000});
        cfg.synthetic.scenario = syn_j.value("scenario", std::string{"normal"});
        cfg.synthetic.instrument = syn_j.value("instrument", std::string{"SYNTH"});
        cfg.synthetic.initial_price_ticks = syn_j.value("initial_price_ticks", std::int64_t{10000});
        cfg.synthetic.tick_size = syn_j.value("tick_size", 0.01);
        cfg.synthetic.lot_size = syn_j.value("lot_size", std::int64_t{1});
        cfg.synthetic.spread_ticks = syn_j.value("spread_ticks", std::int64_t{2});
        cfg.synthetic.buy_ratio = syn_j.value("buy_ratio", 0.5);
        cfg.synthetic.volatility = syn_j.value("volatility", 0.001);
        cfg.synthetic.arrival_rate_per_sec = syn_j.value("arrival_rate_per_sec", 1000.0);
        cfg.synthetic.session_duration_sec = syn_j.value("session_duration_sec", 60.0);
        cfg.synthetic.invalid_data_mode = syn_j.value("invalid_data_mode", false);
    } else if (cfg.type == SourceType::ExternalProvider) {
        const auto& prov_j = j.contains("provider") && j["provider"].is_object() ? j["provider"] : j;
        cfg.provider.provider_name = prov_j.value("provider_name", std::string{"mock"});
        cfg.provider.api_key_env = prov_j.value("api_key_env", std::string{});
        cfg.provider.api_secret_env = prov_j.value("api_secret_env", std::string{});
        cfg.provider.endpoint = prov_j.value("endpoint", std::string{});
        cfg.provider.streaming = prov_j.value("streaming", false);
        cfg.provider.max_reconnect_attempts = prov_j.value("max_reconnect_attempts", std::uint32_t{3});
        cfg.provider.reconnect_backoff_ms = prov_j.value("reconnect_backoff_ms", std::uint32_t{500});
        cfg.provider.rate_limit_per_sec = prov_j.value("rate_limit_per_sec", std::uint32_t{10});
        cfg.provider.timeout_ms = prov_j.value("timeout_ms", std::uint32_t{5000});
        cfg.provider.start_date = prov_j.value("start_date", std::string{});
        cfg.provider.end_date = prov_j.value("end_date", std::string{});
    }

    cfg.extra_config = j;
    return Result<SourceConfig>::success(std::move(cfg));
}

Result<MultiSourceConfig> SourceConfigLoader::load_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return Result<MultiSourceConfig>::failure(make_config_error(
            "CONFIG_FILE_NOT_FOUND", "", file_path, "Unable to open configuration file: " + file_path));
    }

    nlohmann::json j;
    try {
        ifs >> j;
    } catch (const nlohmann::json::exception& ex) {
        return Result<MultiSourceConfig>::failure(make_config_error(
            "CONFIG_JSON_PARSE_ERROR", "", file_path, std::string("JSON parse error: ") + ex.what()));
    }

    return load_from_json(j);
}

Result<MultiSourceConfig> SourceConfigLoader::load_from_json(const nlohmann::json& j) {
    if (!j.is_object() || !j.contains("sources") || !j["sources"].is_array()) {
        return Result<MultiSourceConfig>::failure(make_config_error(
            "CONFIG_MISSING_SOURCES_ARRAY", "", "sources", "Configuration must contain a 'sources' array"));
    }

    MultiSourceConfig multi;
    for (const auto& item : j["sources"]) {
        auto parsed = parse_source(item);
        if (!parsed.ok()) {
            return Result<MultiSourceConfig>::failure(parsed.error());
        }
        multi.sources.push_back(std::move(parsed.value()));
    }

    auto validation = validate_multi_source(multi);
    if (!validation.ok()) {
        return Result<MultiSourceConfig>::failure(validation.error());
    }

    return Result<MultiSourceConfig>::success(std::move(multi));
}

Result<void> SourceConfigLoader::validate_source(const SourceConfig& config) {
    if (config.source_id.empty()) {
        return Result<void>::failure(make_config_error(
            "CONFIG_EMPTY_SOURCE_ID", "", "source_config", "source_id cannot be empty"));
    }
    if (config.batch_size == 0) {
        return Result<void>::failure(make_config_error(
            "CONFIG_INVALID_BATCH_SIZE", config.source_id, "batch_size", "batch_size must be greater than 0"));
    }
    if (config.enabled && (config.type == SourceType::Csv || config.type == SourceType::Parquet)) {
        if (config.path.empty()) {
            return Result<void>::failure(make_config_error(
                "CONFIG_MISSING_PATH", config.source_id, "path", "File/dataset path is required for CSV/Parquet sources"));
        }
    }
    if (config.type == SourceType::Synthetic) {
        if (config.synthetic.tick_size <= 0.0 || config.synthetic.lot_size <= 0) {
            return Result<void>::failure(make_config_error(
                "CONFIG_INVALID_SYNTHETIC_CONSTRAINTS", config.source_id, "synthetic",
                "Synthetic tick_size and lot_size must be positive"));
        }
        if (config.synthetic.buy_ratio < 0.0 || config.synthetic.buy_ratio > 1.0) {
            return Result<void>::failure(make_config_error(
                "CONFIG_INVALID_BUY_RATIO", config.source_id, "synthetic.buy_ratio",
                "buy_ratio must be in [0.0, 1.0]"));
        }
    }
    return Result<void>::success();
}

Result<void> SourceConfigLoader::validate_multi_source(const MultiSourceConfig& config) {
    std::unordered_set<std::string> seen_ids;
    std::unordered_set<std::string> seen_paths;

    for (const auto& src : config.sources) {
        auto res = validate_source(src);
        if (!res.ok()) {
            return res;
        }
        if (!seen_ids.insert(src.source_id).second) {
            return Result<void>::failure(make_config_error(
                "CONFIG_DUPLICATE_SOURCE_ID", src.source_id, "sources",
                "Duplicate source_id detected: " + src.source_id));
        }
        if (src.enabled && !src.path.empty()) {
            std::string normalized = std::filesystem::path(src.path).lexically_normal().string();
            if (!seen_paths.insert(normalized).second) {
                return Result<void>::failure(make_config_error(
                    "CONFIG_DUPLICATE_DATASET_PATH", src.source_id, src.path,
                    "Duplicate enabled dataset path detected: " + src.path));
            }
        }
    }
    return Result<void>::success();
}

} // namespace lob::ingestion::sources
