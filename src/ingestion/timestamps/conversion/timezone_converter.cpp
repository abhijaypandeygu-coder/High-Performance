#include "ingestion/timestamps/conversion/timezone_converter.hpp"

#include <cctype>
#include <sstream>

namespace lob::ingestion::timestamps {

namespace {

bool parse_digits(std::string_view sv, std::size_t& pos, std::size_t count, int& out) {
    if (pos + count > sv.size()) return false;
    int val = 0;
    for (std::size_t i = 0; i < count; ++i) {
        const char c = sv[pos + i];
        if (c < '0' || c > '9') return false;
        val = val * 10 + (c - '0');
    }
    pos += count;
    out = val;
    return true;
}

} // namespace

const std::chrono::time_zone* TimezoneConverter::locate_cached(const std::string& tz_name) const {
    {
        std::lock_guard<std::mutex> lock(cache_mutex_);
        auto it = tz_cache_.find(tz_name);
        if (it != tz_cache_.end()) {
            return it->second;
        }
    }
    try {
        const auto* tz = std::chrono::locate_zone(tz_name);
        std::lock_guard<std::mutex> lock(cache_mutex_);
        tz_cache_[tz_name] = tz;
        return tz;
    } catch (...) {
        return nullptr;
    }
}

bool TimezoneConverter::is_valid_timezone(const std::string& tz_name) const {
    if (tz_name.empty()) return false;
    if (tz_name == "UTC" || tz_name == "Z" || tz_name == "Etc/UTC") {
        return locate_cached("UTC") != nullptr;
    }
    return locate_cached(tz_name) != nullptr;
}

TimezoneConversionResult TimezoneConverter::parse_iso8601_to_utc(
    std::string_view iso_str,
    const std::string& configured_timezone,
    AmbiguousTimezonePolicy ambiguous_policy) const {
    TimezoneConversionResult res;

    // Expected: YYYY-MM-DDTHH:MM:SS[.fffffffff][Z|+HH:MM|-HH:MM|+HHMM|-HHMM]
    std::size_t pos = 0;
    int year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0;
    if (!parse_digits(iso_str, pos, 4, year) ||
        pos >= iso_str.size() || iso_str[pos++] != '-' ||
        !parse_digits(iso_str, pos, 2, month) ||
        pos >= iso_str.size() || iso_str[pos++] != '-' ||
        !parse_digits(iso_str, pos, 2, day) ||
        pos >= iso_str.size() || (iso_str[pos] != 'T' && iso_str[pos] != ' ')) {
        res.error = TimezoneError::InvalidSyntax;
        res.message = "Invalid ISO 8601 date/separator in: " + std::string(iso_str);
        return res;
    }
    ++pos;
    if (!parse_digits(iso_str, pos, 2, hour) ||
        pos >= iso_str.size() || iso_str[pos++] != ':' ||
        !parse_digits(iso_str, pos, 2, minute) ||
        pos >= iso_str.size() || iso_str[pos++] != ':' ||
        !parse_digits(iso_str, pos, 2, second)) {
        res.error = TimezoneError::InvalidSyntax;
        res.message = "Invalid ISO 8601 time in: " + std::string(iso_str);
        return res;
    }

    const std::chrono::year_month_day ymd{
        std::chrono::year{year},
        std::chrono::month{static_cast<unsigned>(month)},
        std::chrono::day{static_cast<unsigned>(day)}
    };
    if (!ymd.ok() || hour > 23 || minute > 59 || second > 59) {
        res.error = TimezoneError::InvalidSyntax;
        res.message = "Out-of-range calendar/clock field in ISO 8601 timestamp: " + std::string(iso_str);
        return res;
    }

    std::int64_t frac_ns = 0;
    if (pos < iso_str.size() && iso_str[pos] == '.') {
        ++pos;
        std::size_t digits = 0;
        std::int64_t mult = 100000000LL;
        while (pos < iso_str.size() && std::isdigit(static_cast<unsigned char>(iso_str[pos]))) {
            if (digits < 9) {
                frac_ns += (iso_str[pos] - '0') * mult;
                mult /= 10;
            }
            ++digits;
            ++pos;
        }
        if (digits == 0) {
            res.error = TimezoneError::InvalidSyntax;
            res.message = "Trailing dot without fractional digits in ISO 8601 timestamp";
            return res;
        }
    }

    const auto local_sec = std::chrono::local_days{ymd} +
        std::chrono::hours{hour} +
        std::chrono::minutes{minute} +
        std::chrono::seconds{second};
    const auto local_ns = local_sec + std::chrono::nanoseconds{frac_ns};

    // Explicit offset or 'Z'
    if (pos < iso_str.size()) {
        if (iso_str[pos] == 'Z' || iso_str[pos] == 'z') {
            if (pos + 1 != iso_str.size()) {
                res.error = TimezoneError::InvalidSyntax;
                res.message = "Unexpected trailing characters after Z in: " + std::string(iso_str);
                return res;
            }
            const auto sys_ns = std::chrono::sys_days{ymd} +
                std::chrono::hours{hour} +
                std::chrono::minutes{minute} +
                std::chrono::seconds{second} +
                std::chrono::nanoseconds{frac_ns};
            res.ok = true;
            res.utc_epoch_ns = sys_ns.time_since_epoch().count();
            res.had_explicit_offset = true;
            res.resolved_timezone = "UTC";
            return res;
        }

        if (iso_str[pos] == '+' || iso_str[pos] == '-') {
            const int sign = (iso_str[pos] == '+') ? 1 : -1;
            ++pos;
            int off_h = 0, off_m = 0;
            if (!parse_digits(iso_str, pos, 2, off_h)) {
                res.error = TimezoneError::InvalidSyntax;
                res.message = "Invalid UTC offset hours in: " + std::string(iso_str);
                return res;
            }
            if (pos < iso_str.size() && iso_str[pos] == ':') {
                ++pos;
            }
            if (pos < iso_str.size()) {
                if (!parse_digits(iso_str, pos, 2, off_m)) {
                    res.error = TimezoneError::InvalidSyntax;
                    res.message = "Invalid UTC offset minutes in: " + std::string(iso_str);
                    return res;
                }
            }
            if (pos != iso_str.size() || off_h > 23 || off_m > 59) {
                res.error = TimezoneError::InvalidSyntax;
                res.message = "Invalid UTC offset in: " + std::string(iso_str);
                return res;
            }

            const auto offset = sign * (std::chrono::hours{off_h} + std::chrono::minutes{off_m});
            const auto sys_ns = std::chrono::sys_days{ymd} +
                std::chrono::hours{hour} +
                std::chrono::minutes{minute} +
                std::chrono::seconds{second} +
                std::chrono::nanoseconds{frac_ns} - offset;
            res.ok = true;
            res.utc_epoch_ns = sys_ns.time_since_epoch().count();
            res.had_explicit_offset = true;
            res.resolved_timezone = std::string(iso_str.substr(iso_str.find_first_of("+-", 10)));
            return res;
        }

        res.error = TimezoneError::InvalidSyntax;
        res.message = "Unexpected suffix in ISO 8601 timestamp: " + std::string(iso_str);
        return res;
    }

    // No explicit offset: must use configured timezone (never local machine timezone)
    if (configured_timezone.empty()) {
        res.error = TimezoneError::MissingTimezoneConfig;
        res.message = "Timestamp has no UTC offset and no source timezone is configured";
        return res;
    }

    const std::chrono::time_zone* tz = locate_cached(configured_timezone);
    if (!tz) {
        res.error = TimezoneError::InvalidTimezone;
        res.message = "Unknown or invalid IANA timezone: " + configured_timezone;
        return res;
    }

    try {
        const auto sys_tp = tz->to_sys(local_ns);
        res.ok = true;
        res.utc_epoch_ns = sys_tp.time_since_epoch().count();
        res.resolved_timezone = configured_timezone;
        return res;
    } catch (const std::chrono::ambiguous_local_time&) {
        res.was_ambiguous = true;
        if (ambiguous_policy == AmbiguousTimezonePolicy::Reject) {
            res.error = TimezoneError::AmbiguousLocalTime;
            res.message = "Ambiguous local time (DST fall-back) in timezone '" +
                configured_timezone + "': " + std::string(iso_str);
            return res;
        }
        const auto choose_mode = (ambiguous_policy == AmbiguousTimezonePolicy::PreferEarliest)
            ? std::chrono::choose::earliest
            : std::chrono::choose::latest;
        const auto sys_tp = tz->to_sys(local_ns, choose_mode);
        res.ok = true;
        res.utc_epoch_ns = sys_tp.time_since_epoch().count();
        res.resolved_timezone = configured_timezone;
        return res;
    } catch (const std::chrono::nonexistent_local_time&) {
        res.error = TimezoneError::NonexistentLocalTime;
        res.message = "Nonexistent local time (DST spring-forward gap) in timezone '" +
            configured_timezone + "': " + std::string(iso_str);
        return res;
    }
}

} // namespace lob::ingestion::timestamps
