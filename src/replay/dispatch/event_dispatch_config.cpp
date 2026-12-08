#include "replay/dispatch/event_dispatch_config.hpp"

#include <nlohmann/json.hpp>

#include <fstream>
#include <optional>
#include <sstream>

namespace lob::replay::dispatch {

namespace {

using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

SourceError make_source_error(ErrorCategory category, std::string code, std::string message) {
    SourceError err;
    err.code = std::move(code);
    err.category = category;
    err.severity = ErrorSeverity::ConfigurationIntervention;
    err.context = "EventDispatchConfig";
    err.message = std::move(message);
    return err;
}

std::optional<ErrorPolicy> parse_error_policy(const std::string& value) {
    if (value == "FailFast") return ErrorPolicy::FailFast;
    if (value == "QuarantineAndContinue") return ErrorPolicy::QuarantineAndContinue;
    if (value == "SkipAndLog") return ErrorPolicy::SkipAndLog;
    return std::nullopt;
}

std::optional<BackPressurePolicy> parse_back_pressure_policy(const std::string& value) {
    if (value == "Block") return BackPressurePolicy::Block;
    if (value == "SlowDown") return BackPressurePolicy::SlowDown;
    if (value == "FailFast") return BackPressurePolicy::FailFast;
    return std::nullopt;
}

std::optional<HandlerExecutionMode> parse_execution_mode(const std::string& value) {
    if (value == "Synchronous") return HandlerExecutionMode::Synchronous;
    return std::nullopt;
}

} // namespace

Result<EventDispatchConfig> EventDispatchConfig::load_from_json(const std::string& path) {
    std::ifstream ifs(path);
    if (!ifs.is_open()) {
        return Result<EventDispatchConfig>::failure(
            make_source_error(ErrorCategory::FileAccess, "FILE_NOT_FOUND",
                              "Failed to open event dispatch config file: " + path));
    }
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return load_from_json_string(oss.str());
}

Result<EventDispatchConfig> EventDispatchConfig::load_from_json_string(const std::string& json_text) {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(json_text);
    } catch (const nlohmann::json::exception& ex) {
        return Result<EventDispatchConfig>::failure(
            make_source_error(ErrorCategory::Parsing, "INVALID_JSON",
                              std::string("Invalid JSON in event dispatch config: ") + ex.what()));
    }

    if (!j.is_object()) {
        return Result<EventDispatchConfig>::failure(
            make_source_error(ErrorCategory::Schema, "SCHEMA_MISMATCH",
                              "Event dispatch config root must be a JSON object"));
    }

    EventDispatchConfig config;
    try {
        if (j.contains("error_policy")) {
            const auto raw = j.at("error_policy").get<std::string>();
            const auto parsed = parse_error_policy(raw);
            if (!parsed.has_value()) {
                return Result<EventDispatchConfig>::failure(
                    make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                                      "Unknown error_policy: " + raw));
            }
            config.error_policy = *parsed;
        }
        if (j.contains("back_pressure_policy")) {
            const auto raw = j.at("back_pressure_policy").get<std::string>();
            const auto parsed = parse_back_pressure_policy(raw);
            if (!parsed.has_value()) {
                return Result<EventDispatchConfig>::failure(
                    make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                                      "Unknown back_pressure_policy: " + raw));
            }
            config.back_pressure_policy = *parsed;
        }
        if (j.contains("execution_mode")) {
            const auto raw = j.at("execution_mode").get<std::string>();
            const auto parsed = parse_execution_mode(raw);
            if (!parsed.has_value()) {
                return Result<EventDispatchConfig>::failure(
                    make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                                      "Unknown execution_mode: " + raw));
            }
            config.execution_mode = *parsed;
        }
        if (j.contains("high_watermark_queue_depth")) {
            const auto raw = j.at("high_watermark_queue_depth").get<std::int64_t>();
            if (raw < 0) {
                return Result<EventDispatchConfig>::failure(
                    make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                                      "high_watermark_queue_depth must be >= 0"));
            }
            config.high_watermark_queue_depth = static_cast<std::uint64_t>(raw);
        }
        if (j.contains("low_watermark_queue_depth")) {
            const auto raw = j.at("low_watermark_queue_depth").get<std::int64_t>();
            if (raw < 0) {
                return Result<EventDispatchConfig>::failure(
                    make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                                      "low_watermark_queue_depth must be >= 0"));
            }
            config.low_watermark_queue_depth = static_cast<std::uint64_t>(raw);
        }
        if (j.contains("max_handler_execution_ns")) {
            const auto raw = j.at("max_handler_execution_ns").get<std::int64_t>();
            if (raw < 0) {
                return Result<EventDispatchConfig>::failure(
                    make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                                      "max_handler_execution_ns must be >= 0"));
            }
            config.max_handler_execution_ns = static_cast<std::uint64_t>(raw);
        }
        if (j.contains("allow_unhandled_events")) {
            config.allow_unhandled_events = j.at("allow_unhandled_events").get<bool>();
        }
        if (j.contains("enable_validation")) {
            config.enable_validation = j.at("enable_validation").get<bool>();
        }
        if (j.contains("quarantine_directory")) {
            config.quarantine_directory = j.at("quarantine_directory").get<std::string>();
        }
        if (j.contains("run_id")) {
            config.run_id = j.at("run_id").get<std::string>();
        }
        if (j.contains("fail_on_duplicate_handler_id")) {
            config.fail_on_duplicate_handler_id = j.at("fail_on_duplicate_handler_id").get<bool>();
        }
    } catch (const nlohmann::json::exception& ex) {
        return Result<EventDispatchConfig>::failure(
            make_source_error(ErrorCategory::Schema, "SCHEMA_MISMATCH",
                              std::string("Event dispatch config field error: ") + ex.what()));
    }

    const auto validation = config.validate();
    if (!validation.ok()) {
        return Result<EventDispatchConfig>::failure(validation.error());
    }

    return Result<EventDispatchConfig>::success(std::move(config));
}

Result<void> EventDispatchConfig::validate() const {
    if (high_watermark_queue_depth == 0) {
        return Result<void>::failure(
            make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                              "high_watermark_queue_depth must be > 0"));
    }
    if (low_watermark_queue_depth >= high_watermark_queue_depth) {
        return Result<void>::failure(
            make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                              "low_watermark_queue_depth must be < high_watermark_queue_depth"));
    }
    if (max_handler_execution_ns == 0) {
        return Result<void>::failure(
            make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                              "max_handler_execution_ns must be > 0"));
    }
    if (error_policy == ErrorPolicy::QuarantineAndContinue && quarantine_directory.empty()) {
        return Result<void>::failure(
            make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                              "quarantine_directory must not be empty when error_policy is QuarantineAndContinue"));
    }
    if (run_id.empty()) {
        return Result<void>::failure(
            make_source_error(ErrorCategory::Configuration, "INVALID_CONFIG",
                              "run_id must not be empty"));
    }
    return Result<void>::success();
}

std::string EventDispatchConfig::to_json() const {
    nlohmann::json j = {
        {"error_policy", to_string(error_policy)},
        {"back_pressure_policy", to_string(back_pressure_policy)},
        {"execution_mode", to_string(execution_mode)},
        {"high_watermark_queue_depth", high_watermark_queue_depth},
        {"low_watermark_queue_depth", low_watermark_queue_depth},
        {"max_handler_execution_ns", max_handler_execution_ns},
        {"allow_unhandled_events", allow_unhandled_events},
        {"enable_validation", enable_validation},
        {"quarantine_directory", quarantine_directory},
        {"run_id", run_id},
        {"fail_on_duplicate_handler_id", fail_on_duplicate_handler_id}
    };
    return j.dump(2);
}

} // namespace lob::replay::dispatch
