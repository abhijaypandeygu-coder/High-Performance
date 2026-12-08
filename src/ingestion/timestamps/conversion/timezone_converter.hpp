#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "ingestion/timestamps/config/timestamp_config.hpp"

namespace lob::ingestion::timestamps {

enum class TimezoneError {
    None,
    InvalidSyntax,
    InvalidTimezone,
    AmbiguousLocalTime,
    NonexistentLocalTime,
    MissingTimezoneConfig
};

struct TimezoneConversionResult {
    bool ok{false};
    std::int64_t utc_epoch_ns{0};
    std::string resolved_timezone;
    bool had_explicit_offset{false};
    bool was_ambiguous{false};
    TimezoneError error{TimezoneError::None};
    std::string message;
};

class TimezoneConverter {
public:
    [[nodiscard]] TimezoneConversionResult parse_iso8601_to_utc(
        std::string_view iso_str,
        const std::string& configured_timezone,
        AmbiguousTimezonePolicy ambiguous_policy) const;

    [[nodiscard]] bool is_valid_timezone(const std::string& tz_name) const;

private:
    const std::chrono::time_zone* locate_cached(const std::string& tz_name) const;

    mutable std::mutex cache_mutex_;
    mutable std::unordered_map<std::string, const std::chrono::time_zone*> tz_cache_;
};

} // namespace lob::ingestion::timestamps
