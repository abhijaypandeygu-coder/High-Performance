#include "replay/checkpointing/checkpoint_config.hpp"

#include "ingestion/data_quality/sha256.hpp"

#include <nlohmann/json.hpp>

#include <fstream>
#include <sstream>
#include <string>

namespace lob::replay::checkpointing {

namespace {

using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::SourceError;

CheckpointConfigLoader::ResultConfig make_error(ErrorCategory category, std::string code, std::string message) {
    return CheckpointConfigLoader::ResultConfig::failure(
        SourceError{std::move(code), category, ErrorSeverity::FatalSource, std::move(message)});
}

std::optional<CheckpointIntervalMode> parse_interval_mode(const std::string& value) {
    if (value == "EventCount") return CheckpointIntervalMode::EventCount;
    if (value == "SimulationTime") return CheckpointIntervalMode::SimulationTime;
    if (value == "Manual") return CheckpointIntervalMode::Manual;
    return std::nullopt;
}

std::optional<CheckpointFailurePolicy> parse_failure_policy(const std::string& value) {
    if (value == "ContinueAndLog") return CheckpointFailurePolicy::ContinueAndLog;
    if (value == "PauseAndReport") return CheckpointFailurePolicy::PauseAndReport;
    if (value == "StopReplay") return CheckpointFailurePolicy::StopReplay;
    return std::nullopt;
}

} // namespace

CheckpointConfigLoader::ResultConfig CheckpointConfigLoader::load_from_file(const std::string& path) {
    std::ifstream ifs(path);
    if (!ifs.is_open()) {
        return make_error(ErrorCategory::FileAccess, "FILE_NOT_FOUND", "Failed to open checkpoint config file: " + path);
    }
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return load_from_json_string(oss.str());
}

CheckpointConfigLoader::ResultConfig CheckpointConfigLoader::load_from_json_string(const std::string& json_text) {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(json_text);
    } catch (const nlohmann::json::exception& ex) {
        return make_error(ErrorCategory::Parsing, "INVALID_JSON", std::string("Invalid JSON in checkpoint config: ") + ex.what());
    }

    if (!j.is_object()) {
        return make_error(ErrorCategory::Schema, "SCHEMA_MISMATCH", "Checkpoint config root must be a JSON object");
    }

    CheckpointConfig config;
    try {
        if (j.contains("enabled")) {
            config.enabled = j.at("enabled").get<bool>();
        }
        if (j.contains("checkpoint_dir")) {
            config.checkpoint_dir = j.at("checkpoint_dir").get<std::string>();
        }
        if (j.contains("interval_mode")) {
            const auto mode_str = j.at("interval_mode").get<std::string>();
            const auto parsed = parse_interval_mode(mode_str);
            if (!parsed.has_value()) {
                return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "Unknown interval_mode: " + mode_str);
            }
            config.interval_mode = *parsed;
        }
        if (j.contains("event_interval")) {
            const auto raw = j.at("event_interval").get<std::int64_t>();
            if (raw <= 0) {
                return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "event_interval must be > 0");
            }
            config.event_interval = static_cast<std::uint64_t>(raw);
        }
        if (j.contains("simulation_time_interval_ns")) {
            const auto raw = j.at("simulation_time_interval_ns").get<std::int64_t>();
            if (raw <= 0) {
                return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "simulation_time_interval_ns must be > 0");
            }
            config.simulation_time_interval_ns = static_cast<std::uint64_t>(raw);
        }
        if (j.contains("max_retained_checkpoints")) {
            const auto raw = j.at("max_retained_checkpoints").get<std::int64_t>();
            if (raw < 0) {
                return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "max_retained_checkpoints must be >= 0");
            }
            config.max_retained_checkpoints = static_cast<std::uint32_t>(raw);
        }
        if (j.contains("verify_on_write")) {
            config.verify_on_write = j.at("verify_on_write").get<bool>();
        }
        if (j.contains("verify_on_restore")) {
            config.verify_on_restore = j.at("verify_on_restore").get<bool>();
        }
        if (j.contains("strict_compatibility")) {
            config.strict_compatibility = j.at("strict_compatibility").get<bool>();
        }
        if (j.contains("failure_policy")) {
            const auto policy_str = j.at("failure_policy").get<std::string>();
            const auto parsed = parse_failure_policy(policy_str);
            if (!parsed.has_value()) {
                return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "Unknown failure_policy: " + policy_str);
            }
            config.failure_policy = *parsed;
        }
    } catch (const nlohmann::json::exception& ex) {
        return make_error(ErrorCategory::Schema, "SCHEMA_MISMATCH", std::string("Checkpoint config field error: ") + ex.what());
    }

    return validate(std::move(config));
}

CheckpointConfigLoader::ResultConfig CheckpointConfigLoader::validate(CheckpointConfig config) {
    if (config.enabled && config.checkpoint_dir.empty()) {
        return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "checkpoint_dir must not be empty when checkpointing is enabled");
    }
    if (config.event_interval == 0) {
        return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "event_interval must be > 0");
    }
    if (config.simulation_time_interval_ns == 0) {
        return make_error(ErrorCategory::Configuration, "INVALID_CONFIG", "simulation_time_interval_ns must be > 0");
    }

    config.fingerprint_sha256 = compute_fingerprint(config);
    return ResultConfig::success(std::move(config));
}

std::string CheckpointConfigLoader::compute_fingerprint(const CheckpointConfig& config) {
    nlohmann::json canonical{
        {"enabled", config.enabled},
        {"checkpoint_dir", config.checkpoint_dir},
        {"interval_mode", to_string(config.interval_mode)},
        {"event_interval", config.event_interval},
        {"simulation_time_interval_ns", config.simulation_time_interval_ns},
        {"max_retained_checkpoints", config.max_retained_checkpoints},
        {"verify_on_write", config.verify_on_write},
        {"verify_on_restore", config.verify_on_restore},
        {"strict_compatibility", config.strict_compatibility},
        {"failure_policy", to_string(config.failure_policy)}
    };
    return lob::ingestion::data_quality::Sha256::hash_string(canonical.dump());
}

} // namespace lob::replay::checkpointing
