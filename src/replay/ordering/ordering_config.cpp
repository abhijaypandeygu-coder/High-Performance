#include "replay/ordering/ordering_config.hpp"

#include <algorithm>
#include <fstream>
#include <set>
#include <sstream>

#include <nlohmann/json.hpp>

#include "ingestion/data_quality/sha256.hpp"

namespace lob::replay::ordering {
namespace {

using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

SourceError make_config_error(std::string code, std::string message) {
    SourceError err;
    err.code = std::move(code);
    err.category = ErrorCategory::Configuration;
    err.severity = ErrorSeverity::ConfigurationIntervention;
    err.context = "ordering_config";
    err.message = std::move(message);
    return err;
}

template <typename EnumT>
bool parse_enum(const std::string& value, EnumT& out);

template <>
bool parse_enum<OrderingMode>(const std::string& value, OrderingMode& out) {
    if (value == "SequenceFirst") { out = OrderingMode::SequenceFirst; return true; }
    if (value == "TimestampFirst") { out = OrderingMode::TimestampFirst; return true; }
    if (value == "Composite") { out = OrderingMode::Composite; return true; }
    return false;
}

template <>
bool parse_enum<TimestampField>(const std::string& value, TimestampField& out) {
    if (value == "Exchange") { out = TimestampField::Exchange; return true; }
    if (value == "Receive") { out = TimestampField::Receive; return true; }
    if (value == "Ingestion") { out = TimestampField::Ingestion; return true; }
    return false;
}

template <>
bool parse_enum<SequenceScopeMode>(const std::string& value, SequenceScopeMode& out) {
    if (value == "PerSource") { out = SequenceScopeMode::PerSource; return true; }
    if (value == "PerSourceInstrument") { out = SequenceScopeMode::PerSourceInstrument; return true; }
    if (value == "PerSourceSession") { out = SequenceScopeMode::PerSourceSession; return true; }
    if (value == "PerInstrumentSession") { out = SequenceScopeMode::PerInstrumentSession; return true; }
    if (value == "UpstreamScopeId") { out = SequenceScopeMode::UpstreamScopeId; return true; }
    return false;
}

template <>
bool parse_enum<MissingFieldPolicy>(const std::string& value, MissingFieldPolicy& out) {
    if (value == "Reject") { out = MissingFieldPolicy::Reject; return true; }
    if (value == "Unresolved") { out = MissingFieldPolicy::Unresolved; return true; }
    if (value == "Fallback") { out = MissingFieldPolicy::Fallback; return true; }
    if (value == "WarnAndContinue") { out = MissingFieldPolicy::WarnAndContinue; return true; }
    if (value == "FailFast") { out = MissingFieldPolicy::FailFast; return true; }
    return false;
}

template <>
bool parse_enum<UnknownSourcePolicy>(const std::string& value, UnknownSourcePolicy& out) {
    if (value == "Reject") { out = UnknownSourcePolicy::Reject; return true; }
    if (value == "Unresolved") { out = UnknownSourcePolicy::Unresolved; return true; }
    if (value == "AssignDefaultPriority") { out = UnknownSourcePolicy::AssignDefaultPriority; return true; }
    if (value == "FailFast") { out = UnknownSourcePolicy::FailFast; return true; }
    return false;
}

template <>
bool parse_enum<TieBreakerType>(const std::string& value, TieBreakerType& out) {
    if (value == "SourcePriority") { out = TieBreakerType::SourcePriority; return true; }
    if (value == "SourceId") { out = TieBreakerType::SourceId; return true; }
    if (value == "SourceSequence") { out = TieBreakerType::SourceSequence; return true; }
    if (value == "SessionId") { out = TieBreakerType::SessionId; return true; }
    if (value == "InstrumentId") { out = TieBreakerType::InstrumentId; return true; }
    if (value == "SourceRecordId") { out = TieBreakerType::SourceRecordId; return true; }
    if (value == "StableInputOrdinal") { out = TieBreakerType::StableInputOrdinal; return true; }
    return false;
}

} // namespace

Result<OrderingConfiguration> OrderingConfigLoader::load_from_file(const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        return Result<OrderingConfiguration>::failure(
            make_config_error("CONFIG_FILE_OPEN_FAILED",
                              "Unable to open ordering configuration file: " + file_path));
    }
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return load_from_json_string(oss.str());
}

Result<OrderingConfiguration> OrderingConfigLoader::load_from_json_string(const std::string& json_text) {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(json_text);
    } catch (const std::exception& ex) {
        return Result<OrderingConfiguration>::failure(
            make_config_error("CONFIG_JSON_PARSE_ERROR",
                              std::string("Failed to parse ordering configuration JSON: ") + ex.what()));
    }

    if (!j.is_object()) {
        return Result<OrderingConfiguration>::failure(
            make_config_error("CONFIG_INVALID_ROOT", "Ordering configuration root must be a JSON object"));
    }

    OrderingConfiguration cfg;

    try {
        if (j.contains("config_version")) {
            cfg.config_version = j.at("config_version").get<std::string>();
        }
        if (j.contains("mode")) {
            const auto raw = j.at("mode").get<std::string>();
            if (!parse_enum(raw, cfg.mode)) {
                return Result<OrderingConfiguration>::failure(
                    make_config_error("CONFIG_INVALID_MODE", "Invalid ordering mode: " + raw));
            }
        }
        if (j.contains("primary_timestamp_field")) {
            const auto raw = j.at("primary_timestamp_field").get<std::string>();
            if (!parse_enum(raw, cfg.primary_timestamp_field)) {
                return Result<OrderingConfiguration>::failure(
                    make_config_error("CONFIG_INVALID_TIMESTAMP_FIELD",
                                      "Invalid primary_timestamp_field: " + raw));
            }
        }
        if (j.contains("fallback_timestamp_fields")) {
            cfg.fallback_timestamp_fields.clear();
            for (const auto& item : j.at("fallback_timestamp_fields")) {
                TimestampField tf{};
                const auto raw = item.get<std::string>();
                if (!parse_enum(raw, tf)) {
                    return Result<OrderingConfiguration>::failure(
                        make_config_error("CONFIG_INVALID_FALLBACK_TIMESTAMP_FIELD",
                                          "Invalid fallback_timestamp_field: " + raw));
                }
                cfg.fallback_timestamp_fields.push_back(tf);
            }
        }
        if (j.contains("sequence_scope_mode")) {
            const auto raw = j.at("sequence_scope_mode").get<std::string>();
            if (!parse_enum(raw, cfg.sequence_scope_mode)) {
                return Result<OrderingConfiguration>::failure(
                    make_config_error("CONFIG_INVALID_SEQUENCE_SCOPE_MODE",
                                      "Invalid sequence_scope_mode: " + raw));
            }
        }
        if (j.contains("missing_timestamp_policy")) {
            const auto raw = j.at("missing_timestamp_policy").get<std::string>();
            if (!parse_enum(raw, cfg.missing_timestamp_policy)) {
                return Result<OrderingConfiguration>::failure(
                    make_config_error("CONFIG_INVALID_MISSING_TIMESTAMP_POLICY",
                                      "Invalid missing_timestamp_policy: " + raw));
            }
        }
        if (j.contains("missing_sequence_policy")) {
            const auto raw = j.at("missing_sequence_policy").get<std::string>();
            if (!parse_enum(raw, cfg.missing_sequence_policy)) {
                return Result<OrderingConfiguration>::failure(
                    make_config_error("CONFIG_INVALID_MISSING_SEQUENCE_POLICY",
                                      "Invalid missing_sequence_policy: " + raw));
            }
        }
        if (j.contains("unknown_source_policy")) {
            const auto raw = j.at("unknown_source_policy").get<std::string>();
            if (!parse_enum(raw, cfg.unknown_source_policy)) {
                return Result<OrderingConfiguration>::failure(
                    make_config_error("CONFIG_INVALID_UNKNOWN_SOURCE_POLICY",
                                      "Invalid unknown_source_policy: " + raw));
            }
        }
        if (j.contains("default_unknown_source_priority")) {
            cfg.default_unknown_source_priority = j.at("default_unknown_source_priority").get<std::int32_t>();
        }
        if (j.contains("allow_negative_priorities")) {
            cfg.allow_negative_priorities = j.at("allow_negative_priorities").get<bool>();
        }
        if (j.contains("allow_equal_priorities")) {
            cfg.allow_equal_priorities = j.at("allow_equal_priorities").get<bool>();
        }
        if (j.contains("detect_timestamp_regression")) {
            cfg.detect_timestamp_regression = j.at("detect_timestamp_regression").get<bool>();
        }
        if (j.contains("detect_sequence_regression")) {
            cfg.detect_sequence_regression = j.at("detect_sequence_regression").get<bool>();
        }
        if (j.contains("detect_duplicate_sequence")) {
            cfg.detect_duplicate_sequence = j.at("detect_duplicate_sequence").get<bool>();
        }
        if (j.contains("detect_duplicate_ordering_key")) {
            cfg.detect_duplicate_ordering_key = j.at("detect_duplicate_ordering_key").get<bool>();
        }
        if (j.contains("fail_on_cross_source_sequence_conflict")) {
            cfg.fail_on_cross_source_sequence_conflict =
                j.at("fail_on_cross_source_sequence_conflict").get<bool>();
        }
        if (j.contains("source_priorities")) {
            cfg.source_priorities.clear();
            for (const auto& [k, v] : j.at("source_priorities").items()) {
                cfg.source_priorities[k] = v.get<std::int32_t>();
            }
        }
        if (j.contains("tie_breakers")) {
            cfg.tie_breakers.clear();
            for (const auto& item : j.at("tie_breakers")) {
                TieBreakerType tb{};
                const auto raw = item.get<std::string>();
                if (!parse_enum(raw, tb)) {
                    return Result<OrderingConfiguration>::failure(
                        make_config_error("CONFIG_INVALID_TIE_BREAKER",
                                          "Invalid tie_breaker: " + raw));
                }
                cfg.tie_breakers.push_back(tb);
            }
        }
    } catch (const std::exception& ex) {
        return Result<OrderingConfiguration>::failure(
            make_config_error("CONFIG_TYPE_ERROR",
                              std::string("Invalid field type in ordering configuration: ") + ex.what()));
    }

    auto validation = validate(cfg);
    if (!validation.ok()) {
        return Result<OrderingConfiguration>::failure(validation.error());
    }

    cfg.configuration_fingerprint = compute_fingerprint(cfg);
    return Result<OrderingConfiguration>::success(std::move(cfg));
}

Result<void> OrderingConfigLoader::validate(const OrderingConfiguration& config) {
    if (config.config_version.empty()) {
        return Result<void>::failure(
            make_config_error("CONFIG_EMPTY_VERSION", "config_version must not be empty"));
    }

    if (config.missing_timestamp_policy == MissingFieldPolicy::Fallback &&
        config.fallback_timestamp_fields.empty()) {
        return Result<void>::failure(
            make_config_error("CONFIG_MISSING_FALLBACK_FIELDS",
                              "missing_timestamp_policy=Fallback requires non-empty fallback_timestamp_fields"));
    }

    if (!config.allow_negative_priorities) {
        if (config.default_unknown_source_priority < 0) {
            return Result<void>::failure(
                make_config_error("CONFIG_NEGATIVE_DEFAULT_PRIORITY",
                                  "default_unknown_source_priority cannot be negative when allow_negative_priorities=false"));
        }
        for (const auto& [src, prio] : config.source_priorities) {
            if (prio < 0) {
                return Result<void>::failure(
                    make_config_error("CONFIG_NEGATIVE_SOURCE_PRIORITY",
                                      "Negative priority for source '" + src +
                                      "' is not allowed when allow_negative_priorities=false"));
            }
        }
    }

    if (!config.allow_equal_priorities) {
        std::set<std::int32_t> seen;
        for (const auto& [src, prio] : config.source_priorities) {
            if (!seen.insert(prio).second) {
                return Result<void>::failure(
                    make_config_error("CONFIG_DUPLICATE_SOURCE_PRIORITY",
                                      "Duplicate priority value detected while allow_equal_priorities=false"));
            }
        }
    }

    if (config.tie_breakers.empty()) {
        return Result<void>::failure(
            make_config_error("CONFIG_EMPTY_TIE_BREAKERS",
                              "tie_breakers must contain at least one tie-breaker"));
    }

    std::set<TieBreakerType> unique_tbs;
    for (const auto tb : config.tie_breakers) {
        if (!unique_tbs.insert(tb).second) {
            return Result<void>::failure(
                make_config_error("CONFIG_DUPLICATE_TIE_BREAKER",
                                  "Duplicate tie_breaker entry: " + to_string(tb)));
        }
    }

    return Result<void>::success();
}

std::string OrderingConfigLoader::compute_fingerprint(const OrderingConfiguration& config) {
    // Canonical JSON serialization excluding any secrets or runtime-only fields.
    nlohmann::json canonical;
    canonical["config_version"] = config.config_version;
    canonical["mode"] = to_string(config.mode);
    canonical["primary_timestamp_field"] = to_string(config.primary_timestamp_field);

    nlohmann::json fallbacks = nlohmann::json::array();
    for (const auto tf : config.fallback_timestamp_fields) {
        fallbacks.push_back(to_string(tf));
    }
    canonical["fallback_timestamp_fields"] = fallbacks;

    canonical["sequence_scope_mode"] = to_string(config.sequence_scope_mode);
    canonical["missing_timestamp_policy"] = to_string(config.missing_timestamp_policy);
    canonical["missing_sequence_policy"] = to_string(config.missing_sequence_policy);
    canonical["unknown_source_policy"] = to_string(config.unknown_source_policy);
    canonical["default_unknown_source_priority"] = config.default_unknown_source_priority;
    canonical["allow_negative_priorities"] = config.allow_negative_priorities;
    canonical["allow_equal_priorities"] = config.allow_equal_priorities;
    canonical["detect_timestamp_regression"] = config.detect_timestamp_regression;
    canonical["detect_sequence_regression"] = config.detect_sequence_regression;
    canonical["detect_duplicate_sequence"] = config.detect_duplicate_sequence;
    canonical["detect_duplicate_ordering_key"] = config.detect_duplicate_ordering_key;
    canonical["fail_on_cross_source_sequence_conflict"] = config.fail_on_cross_source_sequence_conflict;

    // std::map guarantees deterministic key ordering.
    nlohmann::json priorities = nlohmann::json::object();
    for (const auto& [k, v] : config.source_priorities) {
        priorities[k] = v;
    }
    canonical["source_priorities"] = priorities;

    nlohmann::json tbs = nlohmann::json::array();
    for (const auto tb : config.tie_breakers) {
        tbs.push_back(to_string(tb));
    }
    canonical["tie_breakers"] = tbs;

    return lob::ingestion::data_quality::Sha256::hash_string(canonical.dump());
}

} // namespace lob::replay::ordering
