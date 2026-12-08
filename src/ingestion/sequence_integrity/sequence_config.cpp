#include "ingestion/sequence_integrity/sequence_config.hpp"

#include <algorithm>
#include <cctype>
#include <fstream>
#include <unordered_set>

namespace lob::ingestion::sequence_integrity {

namespace {

bool is_non_negative_integer(const nlohmann::json& val) {
    if (val.is_number_unsigned()) {
        return true;
    }
    if (val.is_number_integer()) {
        return val.get<std::int64_t>() >= 0;
    }
    return false;
}

std::string to_lower_copy(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return s;
}

sources::SourceError make_config_error(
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

sources::Result<SequenceNumericType> parse_numeric_type(
    const std::string& raw,
    const std::string& context) {
    const std::string lowered = to_lower_copy(raw);
    if (lowered == "uint32") {
        return sources::Result<SequenceNumericType>::success(SequenceNumericType::Uint32);
    }
    if (lowered == "uint64") {
        return sources::Result<SequenceNumericType>::success(SequenceNumericType::Uint64);
    }
    return sources::Result<SequenceNumericType>::failure(make_config_error(
        "SEQ_CFG_INVALID_NUMERIC_TYPE",
        context,
        "Unsupported numeric_type: '" + raw + "' (expected 'uint32' or 'uint64')"));
}

sources::Result<SequenceScopeDimension> parse_scope_dimension(
    const std::string& raw,
    const std::string& context) {
    const std::string lowered = to_lower_copy(raw);
    if (lowered == "source") {
        return sources::Result<SequenceScopeDimension>::success(SequenceScopeDimension::Source);
    }
    if (lowered == "venue") {
        return sources::Result<SequenceScopeDimension>::success(SequenceScopeDimension::Venue);
    }
    if (lowered == "channel") {
        return sources::Result<SequenceScopeDimension>::success(SequenceScopeDimension::Channel);
    }
    if (lowered == "instrument") {
        return sources::Result<SequenceScopeDimension>::success(SequenceScopeDimension::Instrument);
    }
    if (lowered == "session") {
        return sources::Result<SequenceScopeDimension>::success(SequenceScopeDimension::Session);
    }
    if (lowered == "partition") {
        return sources::Result<SequenceScopeDimension>::success(SequenceScopeDimension::Partition);
    }
    return sources::Result<SequenceScopeDimension>::failure(make_config_error(
        "SEQ_CFG_INVALID_SCOPE_DIMENSION",
        context,
        "Unsupported scope dimension: '" + raw + "'"));
}

sources::Result<SequenceDisposition> parse_disposition(
    const std::string& raw,
    const std::string& context,
    const std::string& field_name) {
    const std::string lowered = to_lower_copy(raw);
    if (lowered == "accept") {
        return sources::Result<SequenceDisposition>::success(SequenceDisposition::Accept);
    }
    if (lowered == "accept_and_flag" || lowered == "acceptandflag") {
        return sources::Result<SequenceDisposition>::success(SequenceDisposition::AcceptAndFlag);
    }
    if (lowered == "quarantine") {
        return sources::Result<SequenceDisposition>::success(SequenceDisposition::Quarantine);
    }
    if (lowered == "exclude") {
        return sources::Result<SequenceDisposition>::success(SequenceDisposition::Exclude);
    }
    return sources::Result<SequenceDisposition>::failure(make_config_error(
        "SEQ_CFG_INVALID_DISPOSITION",
        context,
        "Unsupported disposition for '" + field_name + "': '" + raw + "'"));
}

sources::Result<void> validate_policy(const SequencePolicy& policy, const std::string& context) {
    if (policy.sequence_field.empty()) {
        return sources::Result<void>::failure(make_config_error(
            "SEQ_CFG_EMPTY_SEQUENCE_FIELD",
            context,
            "sequence_field must not be empty"));
    }
    if (policy.expected_step == 0) {
        return sources::Result<void>::failure(make_config_error(
            "SEQ_CFG_INVALID_STEP",
            context,
            "expected_step must be >= 1"));
    }
    if (policy.scope_dimensions.empty()) {
        return sources::Result<void>::failure(make_config_error(
            "SEQ_CFG_EMPTY_SCOPE",
            context,
            "scope_dimensions must contain at least one dimension"));
    }
    std::unordered_set<int> seen_dims;
    for (SequenceScopeDimension dim : policy.scope_dimensions) {
        if (!seen_dims.insert(static_cast<int>(dim)).second) {
            return sources::Result<void>::failure(make_config_error(
                "SEQ_CFG_DUPLICATE_SCOPE_DIMENSION",
                context,
                "Duplicate scope dimension: '" + to_string(dim) + "'"));
        }
    }
    if (policy.burst_gap_threshold == 0) {
        return sources::Result<void>::failure(make_config_error(
            "SEQ_CFG_INVALID_THRESHOLD",
            context,
            "burst_gap_threshold must be >= 1"));
    }
    if (policy.large_gap_threshold < policy.burst_gap_threshold) {
        return sources::Result<void>::failure(make_config_error(
            "SEQ_CFG_INVALID_THRESHOLD",
            context,
            "large_gap_threshold must be >= burst_gap_threshold"));
    }
    if (policy.catastrophic_gap_threshold < policy.large_gap_threshold) {
        return sources::Result<void>::failure(make_config_error(
            "SEQ_CFG_INVALID_THRESHOLD",
            context,
            "catastrophic_gap_threshold must be >= large_gap_threshold"));
    }
    return sources::Result<void>::success();
}

sources::Result<SequencePolicy> parse_policy(
    const nlohmann::json& j,
    const SequencePolicy& base,
    const std::string& context) {
    if (!j.is_object()) {
        return sources::Result<SequencePolicy>::failure(make_config_error(
            "SEQ_CFG_INVALID_POLICY",
            context,
            "Policy entry must be a JSON object"));
    }

    SequencePolicy policy = base;

    if (j.contains("enabled")) {
        if (!j["enabled"].is_boolean()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'enabled' must be boolean"));
        }
        policy.enabled = j["enabled"].get<bool>();
    }

    if (j.contains("numeric_type")) {
        if (!j["numeric_type"].is_string()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'numeric_type' must be string"));
        }
        auto parsed = parse_numeric_type(j["numeric_type"].get<std::string>(), context);
        if (!parsed.ok()) {
            return sources::Result<SequencePolicy>::failure(parsed.error());
        }
        policy.numeric_type = parsed.value();
    }

    if (j.contains("sequence_field")) {
        if (!j["sequence_field"].is_string()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'sequence_field' must be string"));
        }
        policy.sequence_field = j["sequence_field"].get<std::string>();
    }

    if (j.contains("allow_metadata_fallback")) {
        if (!j["allow_metadata_fallback"].is_boolean()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'allow_metadata_fallback' must be boolean"));
        }
        policy.allow_metadata_fallback = j["allow_metadata_fallback"].get<bool>();
    }

    if (j.contains("required")) {
        if (!j["required"].is_boolean()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'required' must be boolean"));
        }
        policy.required = j["required"].get<bool>();
    }

    if (j.contains("expected_step")) {
        if (!is_non_negative_integer(j["expected_step"])) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'expected_step' must be an unsigned integer"));
        }
        policy.expected_step = j["expected_step"].get<std::uint64_t>();
    }

    if (j.contains("allow_synthetic_sequence")) {
        if (!j["allow_synthetic_sequence"].is_boolean()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'allow_synthetic_sequence' must be boolean"));
        }
        policy.allow_synthetic_sequence = j["allow_synthetic_sequence"].get<bool>();
    }

    if (j.contains("allow_wraparound")) {
        if (!j["allow_wraparound"].is_boolean()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'allow_wraparound' must be boolean"));
        }
        policy.allow_wraparound = j["allow_wraparound"].get<bool>();
    }

    if (j.contains("scope_dimensions")) {
        if (!j["scope_dimensions"].is_array()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'scope_dimensions' must be an array"));
        }
        policy.scope_dimensions.clear();
        for (const auto& item : j["scope_dimensions"]) {
            if (!item.is_string()) {
                return sources::Result<SequencePolicy>::failure(make_config_error(
                    "SEQ_CFG_INVALID_TYPE", context, "Each scope dimension must be a string"));
            }
            auto dim = parse_scope_dimension(item.get<std::string>(), context);
            if (!dim.ok()) {
                return sources::Result<SequencePolicy>::failure(dim.error());
            }
            policy.scope_dimensions.push_back(dim.value());
        }
    }

    if (j.contains("venue_metadata_field") && j["venue_metadata_field"].is_string()) {
        policy.venue_metadata_field = j["venue_metadata_field"].get<std::string>();
    }
    if (j.contains("channel_metadata_field") && j["channel_metadata_field"].is_string()) {
        policy.channel_metadata_field = j["channel_metadata_field"].get<std::string>();
    }
    if (j.contains("session_metadata_field") && j["session_metadata_field"].is_string()) {
        policy.session_metadata_field = j["session_metadata_field"].get<std::string>();
    }
    if (j.contains("partition_metadata_field") && j["partition_metadata_field"].is_string()) {
        policy.partition_metadata_field = j["partition_metadata_field"].get<std::string>();
    }
    if (j.contains("prefer_internal_instrument_id")) {
        if (!j["prefer_internal_instrument_id"].is_boolean()) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'prefer_internal_instrument_id' must be boolean"));
        }
        policy.prefer_internal_instrument_id = j["prefer_internal_instrument_id"].get<bool>();
    }

    if (j.contains("burst_gap_threshold")) {
        if (!is_non_negative_integer(j["burst_gap_threshold"])) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'burst_gap_threshold' must be unsigned integer"));
        }
        policy.burst_gap_threshold = j["burst_gap_threshold"].get<std::uint64_t>();
    }
    if (j.contains("large_gap_threshold")) {
        if (!is_non_negative_integer(j["large_gap_threshold"])) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'large_gap_threshold' must be unsigned integer"));
        }
        policy.large_gap_threshold = j["large_gap_threshold"].get<std::uint64_t>();
    }
    if (j.contains("catastrophic_gap_threshold")) {
        if (!is_non_negative_integer(j["catastrophic_gap_threshold"])) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'catastrophic_gap_threshold' must be unsigned integer"));
        }
        policy.catastrophic_gap_threshold = j["catastrophic_gap_threshold"].get<std::uint64_t>();
    }
    if (j.contains("duplicate_window_size")) {
        if (!is_non_negative_integer(j["duplicate_window_size"])) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'duplicate_window_size' must be unsigned integer"));
        }
        policy.duplicate_window_size = j["duplicate_window_size"].get<std::size_t>();
    }
    if (j.contains("reorder_window_size")) {
        if (!is_non_negative_integer(j["reorder_window_size"])) {
            return sources::Result<SequencePolicy>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, "'reorder_window_size' must be unsigned integer"));
        }
        policy.reorder_window_size = j["reorder_window_size"].get<std::size_t>();
    }

    auto parse_disp_field = [&](const char* key, SequenceDisposition& target) -> sources::Result<void> {
        if (!j.contains(key)) {
            return sources::Result<void>::success();
        }
        if (!j[key].is_string()) {
            return sources::Result<void>::failure(make_config_error(
                "SEQ_CFG_INVALID_TYPE", context, std::string("'") + key + "' must be string"));
        }
        auto parsed = parse_disposition(j[key].get<std::string>(), context, key);
        if (!parsed.ok()) {
            return sources::Result<void>::failure(parsed.error());
        }
        target = parsed.value();
        return sources::Result<void>::success();
    };

    if (auto r = parse_disp_field("missing_sequence_disposition", policy.missing_sequence_disposition); !r.ok()) {
        return sources::Result<SequencePolicy>::failure(r.error());
    }
    if (auto r = parse_disp_field("malformed_sequence_disposition", policy.malformed_sequence_disposition); !r.ok()) {
        return sources::Result<SequencePolicy>::failure(r.error());
    }
    if (auto r = parse_disp_field("duplicate_disposition", policy.duplicate_disposition); !r.ok()) {
        return sources::Result<SequencePolicy>::failure(r.error());
    }
    if (auto r = parse_disp_field("conflicting_duplicate_disposition", policy.conflicting_duplicate_disposition); !r.ok()) {
        return sources::Result<SequencePolicy>::failure(r.error());
    }
    if (auto r = parse_disp_field("out_of_order_disposition", policy.out_of_order_disposition); !r.ok()) {
        return sources::Result<SequencePolicy>::failure(r.error());
    }
    if (auto r = parse_disp_field("gap_disposition", policy.gap_disposition); !r.ok()) {
        return sources::Result<SequencePolicy>::failure(r.error());
    }

    if (auto valid = validate_policy(policy, context); !valid.ok()) {
        return sources::Result<SequencePolicy>::failure(valid.error());
    }

    return sources::Result<SequencePolicy>::success(std::move(policy));
}

} // namespace

sources::Result<SequenceIntegrityConfig> SequenceConfigLoader::load_from_file(
    const std::string& file_path) {
    std::ifstream ifs(file_path);
    if (!ifs.is_open()) {
        sources::SourceError err;
        err.code = "SEQ_CFG_FILE_OPEN_FAILED";
        err.category = sources::ErrorCategory::FileAccess;
        err.severity = sources::ErrorSeverity::ConfigurationIntervention;
        err.context = file_path;
        err.message = "Unable to open sequence integrity config file: " + file_path;
        return sources::Result<SequenceIntegrityConfig>::failure(std::move(err));
    }

    nlohmann::json j;
    try {
        ifs >> j;
    } catch (const std::exception& ex) {
        return sources::Result<SequenceIntegrityConfig>::failure(make_config_error(
            "SEQ_CFG_JSON_PARSE_ERROR",
            file_path,
            std::string("Failed to parse JSON: ") + ex.what()));
    }

    return load_from_json(j, file_path);
}

sources::Result<SequenceIntegrityConfig> SequenceConfigLoader::load_from_json(
    const nlohmann::json& j,
    const std::string& context) {
    if (!j.is_object()) {
        return sources::Result<SequenceIntegrityConfig>::failure(make_config_error(
            "SEQ_CFG_INVALID_ROOT",
            context,
            "Root configuration must be a JSON object"));
    }

    SequenceIntegrityConfig config;

    if (j.contains("sequence_integrity")) {
        const auto& meta = j["sequence_integrity"];
        if (!meta.is_object()) {
            return sources::Result<SequenceIntegrityConfig>::failure(make_config_error(
                "SEQ_CFG_INVALID_SECTION",
                context,
                "'sequence_integrity' section must be a JSON object"));
        }
        if (meta.contains("config_version")) {
            if (!meta["config_version"].is_string() || meta["config_version"].get<std::string>().empty()) {
                return sources::Result<SequenceIntegrityConfig>::failure(make_config_error(
                    "SEQ_CFG_INVALID_VERSION",
                    context,
                    "'config_version' must be a non-empty string"));
            }
            config.config_version = meta["config_version"].get<std::string>();
        }
        if (meta.contains("enabled")) {
            if (!meta["enabled"].is_boolean()) {
                return sources::Result<SequenceIntegrityConfig>::failure(make_config_error(
                    "SEQ_CFG_INVALID_TYPE",
                    context,
                    "'sequence_integrity.enabled' must be boolean"));
            }
            config.enabled = meta["enabled"].get<bool>();
        }
    }

    if (j.contains("default_policy")) {
        auto parsed_default = parse_policy(j["default_policy"], config.default_policy, context + ".default_policy");
        if (!parsed_default.ok()) {
            return sources::Result<SequenceIntegrityConfig>::failure(parsed_default.error());
        }
        config.default_policy = std::move(parsed_default.value());
    }

    if (j.contains("sources")) {
        if (!j["sources"].is_object()) {
            return sources::Result<SequenceIntegrityConfig>::failure(make_config_error(
                "SEQ_CFG_INVALID_SOURCES",
                context,
                "'sources' must be a JSON object mapping source_id to policy overrides"));
        }
        for (const auto& [source_id, override_json] : j["sources"].items()) {
            if (source_id.empty()) {
                return sources::Result<SequenceIntegrityConfig>::failure(make_config_error(
                    "SEQ_CFG_EMPTY_SOURCE_ID",
                    context,
                    "Source override key must not be empty"));
            }
            auto parsed_override = parse_policy(
                override_json,
                config.default_policy,
                context + ".sources." + source_id);
            if (!parsed_override.ok()) {
                return sources::Result<SequenceIntegrityConfig>::failure(parsed_override.error());
            }
            config.source_overrides.emplace(source_id, std::move(parsed_override.value()));
        }
    }

    return sources::Result<SequenceIntegrityConfig>::success(std::move(config));
}

} // namespace lob::ingestion::sequence_integrity
