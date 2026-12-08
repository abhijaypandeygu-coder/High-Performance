#include "ingestion/event_normalization/event_type_mapper.hpp"

#include <nlohmann/json.hpp>

#include <optional>
#include <string>

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "EventTypeMapper";

EventTypeMappingResult make_error(
    NormalizationErrorCode code,
    std::string message,
    std::string raw_value) {
    EventTypeMappingResult res;
    res.ok = false;
    res.event_type = CanonicalEventType::Unknown;
    res.raw_event_type = raw_value;
    res.error = NormalizationError{
        code,
        "event_type",
        std::move(message),
        std::move(raw_value),
        kComponent
    };
    return res;
}

std::optional<std::string> extract_metadata_string(
    const std::string& metadata_json,
    const std::string& field_name) {
    if (metadata_json.empty() || field_name.empty()) {
        return std::nullopt;
    }
    const auto parsed = nlohmann::json::parse(metadata_json, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return std::nullopt;
    }
    const auto it = parsed.find(field_name);
    if (it == parsed.end() || it->is_null()) {
        return std::nullopt;
    }
    if (it->is_string()) {
        return it->get<std::string>();
    }
    if (it->is_number_integer() || it->is_number_unsigned()) {
        return it->dump();
    }
    return std::nullopt;
}

} // namespace

EventTypeMappingResult EventTypeMapper::map(
    std::string_view raw_event_type,
    const MappingProfile& profile) {
    const std::string trimmed = MappingProfile::trim_copy(raw_event_type);
    if (trimmed.empty()) {
        return make_error(
            NormalizationErrorCode::MISSING_EVENT_TYPE,
            "Source event type is empty or missing",
            std::string(raw_event_type));
    }

    const std::string lookup_key = profile.make_lookup_key(trimmed);

    std::optional<CanonicalEventType> matched;
    if (profile.case_insensitive_matching) {
        for (const auto& [action_key, canonical_type] : profile.event_actions) {
            if (MappingProfile::normalize_key(action_key, true) == lookup_key) {
                if (matched.has_value() && *matched != canonical_type) {
                    return make_error(
                        NormalizationErrorCode::AMBIGUOUS_EVENT_TYPE,
                        "Source event type '" + trimmed +
                            "' matches multiple distinct canonical event types in profile '" +
                            profile.profile_id + "'",
                        std::string(raw_event_type));
                }
                matched = canonical_type;
            }
        }
    } else {
        const auto it = profile.event_actions.find(lookup_key);
        if (it != profile.event_actions.end()) {
            matched = it->second;
        }
    }

    if (!matched.has_value()) {
        return make_error(
            NormalizationErrorCode::UNKNOWN_EVENT_TYPE,
            "Unmapped source event type '" + trimmed + "' for profile '" +
                profile.profile_id + "'",
            std::string(raw_event_type));
    }

    if (*matched == CanonicalEventType::Unknown) {
        return make_error(
            NormalizationErrorCode::UNSUPPORTED_EVENT_TYPE,
            "Source event type '" + trimmed +
                "' maps to unsupported CanonicalEventType::Unknown",
            std::string(raw_event_type));
    }

    EventTypeMappingResult res;
    res.ok = true;
    res.event_type = *matched;
    res.raw_event_type = std::string(raw_event_type);
    return res;
}

EventTypeMappingResult EventTypeMapper::map_record(
    const sources::RawMarketRecord& record,
    const MappingProfile& profile) {
    if (!profile.fields.event_type_field.empty() &&
        profile.fields.event_type_field != "raw_event_type") {
        if (const auto from_meta = extract_metadata_string(
                record.source_metadata, profile.fields.event_type_field);
            from_meta.has_value() && !MappingProfile::trim_copy(*from_meta).empty()) {
            return map(*from_meta, profile);
        }
    }
    return map(record.raw_event_type, profile);
}

} // namespace lob::ingestion::event_normalization
