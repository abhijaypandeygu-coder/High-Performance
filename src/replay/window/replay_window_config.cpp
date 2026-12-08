#include "replay/window/replay_window_config.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <fstream>
#include <sstream>
#include <string>

#include <nlohmann/json.hpp>

#include "ingestion/data_quality/sha256.hpp"

namespace lob::replay::window {

namespace {

using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

SourceError make_config_error(const std::string& code, const std::string& message, const std::string& context = {}) {
    SourceError err;
    err.code = code;
    err.category = ErrorCategory::Configuration;
    err.severity = ErrorSeverity::ConfigurationIntervention;
    err.context = context;
    err.message = message;
    return err;
}

bool parse_timestamp_field(const std::string& s, TimestampField& out) {
    if (s == "Exchange" || s == "exchange") { out = TimestampField::Exchange; return true; }
    if (s == "Receive" || s == "receive") { out = TimestampField::Receive; return true; }
    if (s == "Ingestion" || s == "ingestion") { out = TimestampField::Ingestion; return true; }
    return false;
}

bool parse_filter_mode(const std::string& s, FilterMode& out) {
    if (s == "All" || s == "all") { out = FilterMode::All; return true; }
    if (s == "Include" || s == "include") { out = FilterMode::Include; return true; }
    if (s == "Exclude" || s == "exclude") { out = FilterMode::Exclude; return true; }
    return false;
}

bool parse_unknown_identifier_policy(const std::string& s, UnknownIdentifierPolicy& out) {
    if (s == "RejectConfiguration") { out = UnknownIdentifierPolicy::RejectConfiguration; return true; }
    if (s == "ExcludeAndReport") { out = UnknownIdentifierPolicy::ExcludeAndReport; return true; }
    if (s == "Ignore") { out = UnknownIdentifierPolicy::Ignore; return true; }
    return false;
}

bool parse_missing_timestamp_policy(const std::string& s, MissingTimestampPolicy& out) {
    if (s == "RejectConfiguration") { out = MissingTimestampPolicy::RejectConfiguration; return true; }
    if (s == "ExcludeAndReport") { out = MissingTimestampPolicy::ExcludeAndReport; return true; }
    if (s == "Unresolved") { out = MissingTimestampPolicy::Unresolved; return true; }
    if (s == "FailSelection") { out = MissingTimestampPolicy::FailSelection; return true; }
    return false;
}

bool parse_interval_mode(const std::string& s, IntervalMode& out) {
    if (s == "ExplicitRange") { out = IntervalMode::ExplicitRange; return true; }
    if (s == "FixedDuration") { out = IntervalMode::FixedDuration; return true; }
    if (s == "CustomWindows") { out = IntervalMode::CustomWindows; return true; }
    if (s == "DatasetRange") { out = IntervalMode::DatasetRange; return true; }
    return false;
}

bool parse_duration_unit(const std::string& s, DurationUnit& out) {
    if (s == "Nanoseconds" || s == "ns") { out = DurationUnit::Nanoseconds; return true; }
    if (s == "Microseconds" || s == "us") { out = DurationUnit::Microseconds; return true; }
    if (s == "Milliseconds" || s == "ms") { out = DurationUnit::Milliseconds; return true; }
    if (s == "Seconds" || s == "s") { out = DurationUnit::Seconds; return true; }
    if (s == "Minutes" || s == "m") { out = DurationUnit::Minutes; return true; }
    if (s == "Hours" || s == "h") { out = DurationUnit::Hours; return true; }
    if (s == "Days" || s == "d") { out = DurationUnit::Days; return true; }
    return false;
}

bool parse_canonical_event_type(const std::string& s, CanonicalEventType& out) {
    if (s == "AddOrder") { out = CanonicalEventType::AddOrder; return true; }
    if (s == "CancelOrder") { out = CanonicalEventType::CancelOrder; return true; }
    if (s == "ModifyOrder") { out = CanonicalEventType::ModifyOrder; return true; }
    if (s == "Trade") { out = CanonicalEventType::Trade; return true; }
    if (s == "DepthSnapshot") { out = CanonicalEventType::DepthSnapshot; return true; }
    if (s == "Unknown") { out = CanonicalEventType::Unknown; return true; }
    return false;
}

Result<std::int64_t> parse_timestamp_json(const nlohmann::json& j, const std::string& field_name) {
    if (j.is_number_integer()) {
        return Result<std::int64_t>::success(j.get<std::int64_t>());
    }
    if (j.is_string()) {
        return ReplayWindowConfigLoader::parse_iso8601_ns(j.get<std::string>());
    }
    return Result<std::int64_t>::failure(make_config_error(
        "INVALID_TIMESTAMP_FORMAT",
        "Timestamp field '" + field_name + "' must be an integer (epoch ns) or ISO-8601 string",
        field_name));
}

// Convert civil date (year, month [1..12], day [1..31]) to days since 1970-01-01.
// Howard Hinnant's civil_from_days / days_from_civil algorithm.
std::int64_t days_from_civil(std::int64_t y, unsigned m, unsigned d) noexcept {
    y -= m <= 2;
    const std::int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + static_cast<std::int64_t>(doe) - 719468;
}

} // namespace

Result<std::int64_t> ReplayWindowConfigLoader::parse_iso8601_ns(const std::string& iso_text) {
    // Expected format: YYYY-MM-DDTHH:MM:SS[.nnnnnnnnn](Z|+HH:MM|-HH:MM)
    if (iso_text.size() < 20) {
        return Result<std::int64_t>::failure(
            make_config_error("INVALID_ISO8601", "ISO-8601 timestamp too short: " + iso_text));
    }

    auto parse_uint = [&](std::size_t pos, std::size_t len, unsigned& out) -> bool {
        if (pos + len > iso_text.size()) return false;
        unsigned val = 0;
        for (std::size_t i = 0; i < len; ++i) {
            unsigned char c = static_cast<unsigned char>(iso_text[pos + i]);
            if (!std::isdigit(c)) return false;
            val = val * 10 + static_cast<unsigned>(c - '0');
        }
        out = val;
        return true;
    };

    unsigned year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0;
    if (!parse_uint(0, 4, year) || iso_text[4] != '-' ||
        !parse_uint(5, 2, month) || iso_text[7] != '-' ||
        !parse_uint(8, 2, day) || (iso_text[10] != 'T' && iso_text[10] != 't') ||
        !parse_uint(11, 2, hour) || iso_text[13] != ':' ||
        !parse_uint(14, 2, minute) || iso_text[16] != ':' ||
        !parse_uint(17, 2, second)) {
        return Result<std::int64_t>::failure(
            make_config_error("INVALID_ISO8601", "Invalid ISO-8601 date/time format: " + iso_text));
    }

    if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) {
        return Result<std::int64_t>::failure(
            make_config_error("INVALID_ISO8601", "Out-of-range ISO-8601 date/time component: " + iso_text));
    }

    std::size_t pos = 19;
    std::int64_t frac_ns = 0;
    if (pos < iso_text.size() && iso_text[pos] == '.') {
        ++pos;
        std::size_t frac_start = pos;
        std::int64_t multiplier = 100000000LL;
        while (pos < iso_text.size() && std::isdigit(static_cast<unsigned char>(iso_text[pos]))) {
            if (multiplier > 0) {
                frac_ns += (iso_text[pos] - '0') * multiplier;
                multiplier /= 10;
            }
            ++pos;
        }
        if (pos == frac_start) {
            return Result<std::int64_t>::failure(
                make_config_error("INVALID_ISO8601", "Empty fractional seconds in ISO-8601: " + iso_text));
        }
    }

    if (pos >= iso_text.size()) {
        return Result<std::int64_t>::failure(
            make_config_error("INVALID_ISO8601", "Missing timezone designator in ISO-8601: " + iso_text));
    }

    std::int64_t tz_offset_sec = 0;
    if (iso_text[pos] == 'Z' || iso_text[pos] == 'z') {
        if (pos + 1 != iso_text.size()) {
            return Result<std::int64_t>::failure(
                make_config_error("INVALID_ISO8601", "Trailing characters after Z in ISO-8601: " + iso_text));
        }
    } else if (iso_text[pos] == '+' || iso_text[pos] == '-') {
        const int sign = (iso_text[pos] == '+') ? 1 : -1;
        ++pos;
        unsigned tz_h = 0, tz_m = 0;
        if (pos + 5 != iso_text.size() || !parse_uint(pos, 2, tz_h) || iso_text[pos + 2] != ':' ||
            !parse_uint(pos + 3, 2, tz_m) || tz_h > 23 || tz_m > 59) {
            return Result<std::int64_t>::failure(
                make_config_error("INVALID_ISO8601", "Invalid timezone offset in ISO-8601: " + iso_text));
        }
        tz_offset_sec = sign * (static_cast<std::int64_t>(tz_h) * 3600 + static_cast<std::int64_t>(tz_m) * 60);
    } else {
        return Result<std::int64_t>::failure(
            make_config_error("INVALID_ISO8601", "Invalid timezone designator in ISO-8601: " + iso_text));
    }

    const std::int64_t days = days_from_civil(static_cast<std::int64_t>(year), month, day);
    const std::int64_t total_sec =
        days * 86400LL +
        static_cast<std::int64_t>(hour) * 3600LL +
        static_cast<std::int64_t>(minute) * 60LL +
        static_cast<std::int64_t>(second) -
        tz_offset_sec;

    return Result<std::int64_t>::success(total_sec * 1000000000LL + frac_ns);
}

Result<ReplayWindowConfiguration> ReplayWindowConfigLoader::load_from_file(const std::string& file_path) {
    std::ifstream in(file_path);
    if (!in.is_open()) {
        return Result<ReplayWindowConfiguration>::failure(
            make_config_error("FILE_OPEN_FAILED", "Unable to open replay window config file: " + file_path, file_path));
    }

    std::ostringstream ss;
    ss << in.rdbuf();
    return load_from_json_string(ss.str());
}

Result<ReplayWindowConfiguration> ReplayWindowConfigLoader::load_from_json_string(const std::string& json_text) {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(json_text);
    } catch (const std::exception& ex) {
        return Result<ReplayWindowConfiguration>::failure(
            make_config_error("JSON_PARSE_FAILED", std::string("Failed to parse JSON: ") + ex.what()));
    }

    if (!j.is_object()) {
        return Result<ReplayWindowConfiguration>::failure(
            make_config_error("INVALID_JSON_ROOT", "Replay window configuration root must be a JSON object"));
    }

    ReplayWindowConfiguration cfg;

    if (j.contains("config_version") && j["config_version"].is_string()) {
        cfg.config_version = j["config_version"].get<std::string>();
    }

    if (j.contains("timestamp_field")) {
        if (!j["timestamp_field"].is_string() ||
            !parse_timestamp_field(j["timestamp_field"].get<std::string>(), cfg.timestamp_field)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_TIMESTAMP_FIELD", "Invalid timestamp_field value"));
        }
    }

    if (j.contains("replay_start") && !j["replay_start"].is_null()) {
        auto res = parse_timestamp_json(j["replay_start"], "replay_start");
        if (!res.ok()) return Result<ReplayWindowConfiguration>::failure(res.error());
        cfg.replay_start_ns = res.value();
    }

    if (j.contains("replay_end") && !j["replay_end"].is_null()) {
        auto res = parse_timestamp_json(j["replay_end"], "replay_end");
        if (!res.ok()) return Result<ReplayWindowConfiguration>::failure(res.error());
        cfg.replay_end_ns = res.value();
    }

    if (j.contains("inclusive_start") && j["inclusive_start"].is_boolean()) {
        cfg.inclusive_start = j["inclusive_start"].get<bool>();
    }
    if (j.contains("inclusive_end") && j["inclusive_end"].is_boolean()) {
        cfg.inclusive_end = j["inclusive_end"].get<bool>();
    }

    if (j.contains("instrument_filter_mode")) {
        if (!j["instrument_filter_mode"].is_string() ||
            !parse_filter_mode(j["instrument_filter_mode"].get<std::string>(), cfg.instrument_filter_mode)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_FILTER_MODE", "Invalid instrument_filter_mode value"));
        }
    }
    if (j.contains("instrument_ids")) {
        if (!j["instrument_ids"].is_array()) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_INSTRUMENT_IDS", "instrument_ids must be an array of strings"));
        }
        for (const auto& item : j["instrument_ids"]) {
            if (!item.is_string()) {
                return Result<ReplayWindowConfiguration>::failure(
                    make_config_error("INVALID_INSTRUMENT_IDS", "instrument_ids entries must be strings"));
            }
            cfg.instrument_ids.push_back(item.get<std::string>());
        }
    }

    if (j.contains("source_filter_mode")) {
        if (!j["source_filter_mode"].is_string() ||
            !parse_filter_mode(j["source_filter_mode"].get<std::string>(), cfg.source_filter_mode)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_FILTER_MODE", "Invalid source_filter_mode value"));
        }
    }
    if (j.contains("source_ids")) {
        if (!j["source_ids"].is_array()) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_SOURCE_IDS", "source_ids must be an array of strings"));
        }
        for (const auto& item : j["source_ids"]) {
            if (!item.is_string()) {
                return Result<ReplayWindowConfiguration>::failure(
                    make_config_error("INVALID_SOURCE_IDS", "source_ids entries must be strings"));
            }
            cfg.source_ids.push_back(item.get<std::string>());
        }
    }

    if (j.contains("event_type_filter_mode")) {
        if (!j["event_type_filter_mode"].is_string() ||
            !parse_filter_mode(j["event_type_filter_mode"].get<std::string>(), cfg.event_type_filter_mode)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_FILTER_MODE", "Invalid event_type_filter_mode value"));
        }
    }
    if (j.contains("event_types")) {
        if (!j["event_types"].is_array()) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_EVENT_TYPES", "event_types must be an array of strings"));
        }
        for (const auto& item : j["event_types"]) {
            if (!item.is_string()) {
                return Result<ReplayWindowConfiguration>::failure(
                    make_config_error("INVALID_EVENT_TYPES", "event_types entries must be strings"));
            }
            CanonicalEventType et = CanonicalEventType::Unknown;
            if (!parse_canonical_event_type(item.get<std::string>(), et)) {
                return Result<ReplayWindowConfiguration>::failure(make_config_error(
                    "INVALID_CANONICAL_EVENT_TYPE",
                    "Unknown canonical event type: " + item.get<std::string>()));
            }
            cfg.event_types.push_back(et);
        }
    }

    if (j.contains("unknown_instrument_policy")) {
        if (!j["unknown_instrument_policy"].is_string() ||
            !parse_unknown_identifier_policy(j["unknown_instrument_policy"].get<std::string>(), cfg.unknown_instrument_policy)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_POLICY", "Invalid unknown_instrument_policy value"));
        }
    }
    if (j.contains("unknown_source_policy")) {
        if (!j["unknown_source_policy"].is_string() ||
            !parse_unknown_identifier_policy(j["unknown_source_policy"].get<std::string>(), cfg.unknown_source_policy)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_POLICY", "Invalid unknown_source_policy value"));
        }
    }
    if (j.contains("missing_timestamp_policy")) {
        if (!j["missing_timestamp_policy"].is_string() ||
            !parse_missing_timestamp_policy(j["missing_timestamp_policy"].get<std::string>(), cfg.missing_timestamp_policy)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_POLICY", "Invalid missing_timestamp_policy value"));
        }
    }

    if (j.contains("interval_mode")) {
        if (!j["interval_mode"].is_string() ||
            !parse_interval_mode(j["interval_mode"].get<std::string>(), cfg.interval_mode)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_INTERVAL_MODE", "Invalid interval_mode value"));
        }
    }
    if (j.contains("interval_duration_value") && j["interval_duration_value"].is_number_unsigned()) {
        cfg.interval_duration_value = j["interval_duration_value"].get<std::uint64_t>();
    }
    if (j.contains("interval_duration_unit")) {
        if (!j["interval_duration_unit"].is_string() ||
            !parse_duration_unit(j["interval_duration_unit"].get<std::string>(), cfg.interval_duration_unit)) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_DURATION_UNIT", "Invalid interval_duration_unit value"));
        }
    }

    if (j.contains("custom_windows")) {
        if (!j["custom_windows"].is_array()) {
            return Result<ReplayWindowConfiguration>::failure(
                make_config_error("INVALID_CUSTOM_WINDOWS", "custom_windows must be an array"));
        }
        for (const auto& wj : j["custom_windows"]) {
            if (!wj.is_object() || !wj.contains("start") || !wj.contains("end")) {
                return Result<ReplayWindowConfiguration>::failure(
                    make_config_error("INVALID_CUSTOM_WINDOWS", "Each custom window must have 'start' and 'end'"));
            }
            auto start_res = parse_timestamp_json(wj["start"], "custom_windows.start");
            if (!start_res.ok()) return Result<ReplayWindowConfiguration>::failure(start_res.error());
            auto end_res = parse_timestamp_json(wj["end"], "custom_windows.end");
            if (!end_res.ok()) return Result<ReplayWindowConfiguration>::failure(end_res.error());

            TimeWindow tw;
            tw.start_ns = start_res.value();
            tw.end_ns = end_res.value();
            if (wj.contains("inclusive_start") && wj["inclusive_start"].is_boolean()) {
                tw.inclusive_start = wj["inclusive_start"].get<bool>();
            }
            if (wj.contains("inclusive_end") && wj["inclusive_end"].is_boolean()) {
                tw.inclusive_end = wj["inclusive_end"].get<bool>();
            }
            if (wj.contains("label") && wj["label"].is_string()) {
                tw.label = wj["label"].get<std::string>();
            }
            cfg.custom_windows.push_back(std::move(tw));
        }
    }

    if (j.contains("fail_on_empty_selection") && j["fail_on_empty_selection"].is_boolean()) {
        cfg.fail_on_empty_selection = j["fail_on_empty_selection"].get<bool>();
    }
    if (j.contains("detect_unordered_input") && j["detect_unordered_input"].is_boolean()) {
        cfg.detect_unordered_input = j["detect_unordered_input"].get<bool>();
    }

    cfg.configuration_fingerprint = compute_fingerprint(cfg);
    return Result<ReplayWindowConfiguration>::success(std::move(cfg));
}

std::string ReplayWindowConfigLoader::compute_fingerprint(const ReplayWindowConfiguration& config) {
    nlohmann::json canonical;
    canonical["config_version"] = config.config_version;
    canonical["timestamp_field"] = to_string(config.timestamp_field);
    if (config.replay_start_ns.has_value()) {
        canonical["replay_start_ns"] = *config.replay_start_ns;
    } else {
        canonical["replay_start_ns"] = nullptr;
    }
    if (config.replay_end_ns.has_value()) {
        canonical["replay_end_ns"] = *config.replay_end_ns;
    } else {
        canonical["replay_end_ns"] = nullptr;
    }
    canonical["inclusive_start"] = config.inclusive_start;
    canonical["inclusive_end"] = config.inclusive_end;

    canonical["instrument_filter_mode"] = to_string(config.instrument_filter_mode);
    std::vector<std::string> sorted_instruments = config.instrument_ids;
    std::sort(sorted_instruments.begin(), sorted_instruments.end());
    canonical["instrument_ids"] = sorted_instruments;

    canonical["source_filter_mode"] = to_string(config.source_filter_mode);
    std::vector<std::string> sorted_sources = config.source_ids;
    std::sort(sorted_sources.begin(), sorted_sources.end());
    canonical["source_ids"] = sorted_sources;

    canonical["event_type_filter_mode"] = to_string(config.event_type_filter_mode);
    std::vector<std::string> sorted_event_types;
    sorted_event_types.reserve(config.event_types.size());
    for (const auto et : config.event_types) {
        sorted_event_types.push_back(lob::ingestion::event_normalization::to_string(et));
    }
    std::sort(sorted_event_types.begin(), sorted_event_types.end());
    canonical["event_types"] = sorted_event_types;

    canonical["unknown_instrument_policy"] = to_string(config.unknown_instrument_policy);
    canonical["unknown_source_policy"] = to_string(config.unknown_source_policy);
    canonical["missing_timestamp_policy"] = to_string(config.missing_timestamp_policy);

    canonical["interval_mode"] = to_string(config.interval_mode);
    canonical["interval_duration_value"] = config.interval_duration_value;
    canonical["interval_duration_unit"] = to_string(config.interval_duration_unit);

    nlohmann::json windows_json = nlohmann::json::array();
    for (const auto& w : config.custom_windows) {
        windows_json.push_back({
            {"start_ns", w.start_ns},
            {"end_ns", w.end_ns},
            {"inclusive_start", w.inclusive_start},
            {"inclusive_end", w.inclusive_end},
            {"label", w.label}
        });
    }
    canonical["custom_windows"] = windows_json;

    canonical["fail_on_empty_selection"] = config.fail_on_empty_selection;
    canonical["detect_unordered_input"] = config.detect_unordered_input;

    return lob::ingestion::data_quality::Sha256::hash_string(canonical.dump());
}

} // namespace lob::replay::window
