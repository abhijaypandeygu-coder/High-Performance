#include "replay/clock/replay_clock_config.hpp"

#include "ingestion/data_quality/sha256.hpp"

#include <nlohmann/json.hpp>

#include <fstream>
#include <sstream>

namespace lob::replay::clock {

namespace {

using lob::ingestion::data_quality::Sha256;
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

SourceError make_config_error(const std::string& code, const std::string& message) {
    return SourceError{
        .code = code,
        .category = ErrorCategory::Configuration,
        .severity = ErrorSeverity::ConfigurationIntervention,
        .source_id = "replay_clock_config",
        .context = "replay_clock_config_loader",
        .message = message
    };
}

template <typename Enum>
Result<Enum> parse_enum(const std::string& value, const std::string& field);

template <>
Result<ReplayMode> parse_enum<ReplayMode>(const std::string& value, const std::string&) {
    if (value == "RealTime") return Result<ReplayMode>::success(ReplayMode::RealTime);
    if (value == "Accelerated") return Result<ReplayMode>::success(ReplayMode::Accelerated);
    if (value == "SlowMotion") return Result<ReplayMode>::success(ReplayMode::SlowMotion);
    if (value == "Step") return Result<ReplayMode>::success(ReplayMode::Step);
    if (value == "MaxThroughput") return Result<ReplayMode>::success(ReplayMode::MaxThroughput);
    return Result<ReplayMode>::failure(
        make_config_error("REPLAY_CLOCK_INVALID_MODE", "Unknown replay mode: " + value));
}

template <>
Result<SimulationTimePolicy> parse_enum<SimulationTimePolicy>(const std::string& value, const std::string&) {
    if (value == "EventTimeFollowing") {
        return Result<SimulationTimePolicy>::success(SimulationTimePolicy::EventTimeFollowing);
    }
    if (value == "ExplicitInitialization") {
        return Result<SimulationTimePolicy>::success(SimulationTimePolicy::ExplicitInitialization);
    }
    if (value == "ControlledManual") {
        return Result<SimulationTimePolicy>::success(SimulationTimePolicy::ControlledManual);
    }
    return Result<SimulationTimePolicy>::failure(
        make_config_error("REPLAY_CLOCK_INVALID_SIM_POLICY", "Unknown simulation_time_policy: " + value));
}

template <>
Result<MissingTimestampPolicy> parse_enum<MissingTimestampPolicy>(const std::string& value, const std::string&) {
    if (value == "Reject") return Result<MissingTimestampPolicy>::success(MissingTimestampPolicy::Reject);
    if (value == "Skip") return Result<MissingTimestampPolicy>::success(MissingTimestampPolicy::Skip);
    if (value == "HoldLastValid") {
        return Result<MissingTimestampPolicy>::success(MissingTimestampPolicy::HoldLastValid);
    }
    if (value == "Fallback") return Result<MissingTimestampPolicy>::success(MissingTimestampPolicy::Fallback);
    return Result<MissingTimestampPolicy>::failure(
        make_config_error("REPLAY_CLOCK_INVALID_MISSING_TS_POLICY", "Unknown missing_timestamp_policy: " + value));
}

template <>
Result<TimestampRegressionPolicy> parse_enum<TimestampRegressionPolicy>(const std::string& value, const std::string&) {
    if (value == "Fail") return Result<TimestampRegressionPolicy>::success(TimestampRegressionPolicy::Fail);
    if (value == "HoldLastValid") {
        return Result<TimestampRegressionPolicy>::success(TimestampRegressionPolicy::HoldLastValid);
    }
    if (value == "WarnAndContinue") {
        return Result<TimestampRegressionPolicy>::success(TimestampRegressionPolicy::WarnAndContinue);
    }
    return Result<TimestampRegressionPolicy>::failure(
        make_config_error("REPLAY_CLOCK_INVALID_REGRESSION_POLICY", "Unknown regression_policy: " + value));
}

} // namespace

ReplayClockConfigLoader::ResultConfig ReplayClockConfigLoader::load_from_file(const std::string& path) {
    std::ifstream ifs(path);
    if (!ifs.is_open()) {
        return ResultConfig::failure(SourceError{
            .code = "REPLAY_CLOCK_CONFIG_FILE_OPEN_FAILED",
            .category = ErrorCategory::FileAccess,
            .severity = ErrorSeverity::ConfigurationIntervention,
            .source_id = "replay_clock_config",
            .context = path,
            .message = "Failed to open replay clock config file: " + path
        });
    }
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return load_from_json_string(oss.str());
}

ReplayClockConfigLoader::ResultConfig ReplayClockConfigLoader::load_from_json_string(const std::string& json_text) {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(json_text);
    } catch (const nlohmann::json::exception& ex) {
        return ResultConfig::failure(SourceError{
            .code = "REPLAY_CLOCK_CONFIG_PARSE_ERROR",
            .category = ErrorCategory::Parsing,
            .severity = ErrorSeverity::ConfigurationIntervention,
            .source_id = "replay_clock_config",
            .context = "json_parse",
            .message = std::string("Failed to parse replay clock config JSON: ") + ex.what()
        });
    }

    if (!j.is_object()) {
        return ResultConfig::failure(
            make_config_error("REPLAY_CLOCK_CONFIG_NOT_OBJECT", "Replay clock config root must be a JSON object"));
    }

    ReplayClockConfiguration config;

    try {
        if (j.contains("mode")) {
            auto mode_res = parse_enum<ReplayMode>(j.at("mode").get<std::string>(), "mode");
            if (!mode_res.ok()) return ResultConfig::failure(mode_res.error());
            config.mode = mode_res.value();
        }

        if (j.contains("speed")) {
            const auto& speed_obj = j.at("speed");
            if (!speed_obj.is_object()) {
                return ResultConfig::failure(
                    make_config_error("REPLAY_CLOCK_INVALID_SPEED", "speed must be an object with numerator/denominator"));
            }
            config.speed.numerator = speed_obj.at("numerator").get<std::uint64_t>();
            config.speed.denominator = speed_obj.at("denominator").get<std::uint64_t>();
        }

        if (j.contains("simulation_time_policy")) {
            auto pol_res = parse_enum<SimulationTimePolicy>(
                j.at("simulation_time_policy").get<std::string>(), "simulation_time_policy");
            if (!pol_res.ok()) return ResultConfig::failure(pol_res.error());
            config.simulation_time_policy = pol_res.value();
        }

        if (j.contains("initial_simulation_time_ns") && !j.at("initial_simulation_time_ns").is_null()) {
            config.initial_simulation_time_ns = j.at("initial_simulation_time_ns").get<std::int64_t>();
        }

        if (j.contains("missing_timestamp_policy")) {
            auto pol_res = parse_enum<MissingTimestampPolicy>(
                j.at("missing_timestamp_policy").get<std::string>(), "missing_timestamp_policy");
            if (!pol_res.ok()) return ResultConfig::failure(pol_res.error());
            config.missing_timestamp_policy = pol_res.value();
        }

        if (j.contains("fallback_timestamp_ns")) {
            config.fallback_timestamp_ns = j.at("fallback_timestamp_ns").get<std::int64_t>();
        }

        if (j.contains("regression_policy")) {
            auto pol_res = parse_enum<TimestampRegressionPolicy>(
                j.at("regression_policy").get<std::string>(), "regression_policy");
            if (!pol_res.ok()) return ResultConfig::failure(pol_res.error());
            config.regression_policy = pol_res.value();
        }

        if (j.contains("max_pacing_sleep_ns")) {
            config.max_pacing_sleep_ns = j.at("max_pacing_sleep_ns").get<std::uint64_t>();
        }

        if (j.contains("spin_threshold_ns")) {
            config.spin_threshold_ns = j.at("spin_threshold_ns").get<std::uint64_t>();
        }

        if (j.contains("start_paused")) {
            config.start_paused = j.at("start_paused").get<bool>();
        }
    } catch (const nlohmann::json::exception& ex) {
        return ResultConfig::failure(
            make_config_error("REPLAY_CLOCK_CONFIG_FIELD_ERROR", std::string("Invalid config field: ") + ex.what()));
    }

    return validate(std::move(config));
}

ReplayClockConfigLoader::ResultConfig ReplayClockConfigLoader::validate(ReplayClockConfiguration config) {
    if (!config.speed.is_valid()) {
        return ResultConfig::failure(
            make_config_error("REPLAY_CLOCK_INVALID_SPEED", "Replay speed numerator and denominator must both be > 0"));
    }

    if (config.mode == ReplayMode::RealTime && config.speed.numerator != config.speed.denominator) {
        return ResultConfig::failure(make_config_error(
            "REPLAY_CLOCK_SPEED_MODE_MISMATCH",
            "RealTime mode requires speed numerator == denominator (1.0x)"));
    }

    if (config.mode == ReplayMode::Accelerated && config.speed.numerator <= config.speed.denominator) {
        return ResultConfig::failure(make_config_error(
            "REPLAY_CLOCK_SPEED_MODE_MISMATCH",
            "Accelerated mode requires speed > 1.0x (numerator > denominator)"));
    }

    if (config.mode == ReplayMode::SlowMotion && config.speed.numerator >= config.speed.denominator) {
        return ResultConfig::failure(make_config_error(
            "REPLAY_CLOCK_SPEED_MODE_MISMATCH",
            "SlowMotion mode requires speed < 1.0x (numerator < denominator)"));
    }

    if (config.simulation_time_policy == SimulationTimePolicy::ExplicitInitialization &&
        !config.initial_simulation_time_ns.has_value()) {
        return ResultConfig::failure(make_config_error(
            "REPLAY_CLOCK_MISSING_INITIAL_SIM_TIME",
            "ExplicitInitialization policy requires initial_simulation_time_ns"));
    }

    if (config.max_pacing_sleep_ns == 0) {
        return ResultConfig::failure(make_config_error(
            "REPLAY_CLOCK_INVALID_MAX_SLEEP",
            "max_pacing_sleep_ns must be > 0"));
    }

    config.fingerprint_sha256 = compute_fingerprint(config);
    return ResultConfig::success(std::move(config));
}

std::string ReplayClockConfigLoader::compute_fingerprint(const ReplayClockConfiguration& config) {
    nlohmann::json canonical;
    canonical["mode"] = to_string(config.mode);
    canonical["speed"] = {
        {"numerator", config.speed.numerator},
        {"denominator", config.speed.denominator}
    };
    canonical["simulation_time_policy"] = to_string(config.simulation_time_policy);
    if (config.initial_simulation_time_ns.has_value()) {
        canonical["initial_simulation_time_ns"] = *config.initial_simulation_time_ns;
    } else {
        canonical["initial_simulation_time_ns"] = nullptr;
    }
    canonical["missing_timestamp_policy"] = to_string(config.missing_timestamp_policy);
    canonical["fallback_timestamp_ns"] = config.fallback_timestamp_ns;
    canonical["regression_policy"] = to_string(config.regression_policy);
    canonical["max_pacing_sleep_ns"] = config.max_pacing_sleep_ns;
    canonical["spin_threshold_ns"] = config.spin_threshold_ns;
    canonical["start_paused"] = config.start_paused;

    return Sha256::hash_string(canonical.dump());
}

} // namespace lob::replay::clock
