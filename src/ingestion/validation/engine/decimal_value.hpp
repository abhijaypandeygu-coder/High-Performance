#pragma once

#include <cctype>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace lob::ingestion::validation {

__extension__ using i128_t = __int128;

enum class DecimalParseError {
    None,
    Empty,
    InvalidSyntax,
    NonFiniteOrNan,
    Overflow,
    TooManyDecimals
};

struct DecimalValue {
    std::int64_t mantissa{0};
    std::uint8_t scale{0};
    bool is_negative{false};

    static constexpr std::uint8_t kMaxScale = 12;

    static std::pair<std::optional<DecimalValue>, DecimalParseError> parse(std::string_view sv) {
        if (sv.empty()) {
            return {std::nullopt, DecimalParseError::Empty};
        }

        std::size_t pos = 0;
        while (pos < sv.size() && std::isspace(static_cast<unsigned char>(sv[pos]))) {
            ++pos;
        }
        std::size_t end = sv.size();
        while (end > pos && std::isspace(static_cast<unsigned char>(sv[end - 1]))) {
            --end;
        }
        if (pos >= end) {
            return {std::nullopt, DecimalParseError::Empty};
        }

        sv = sv.substr(pos, end - pos);

        bool neg = false;
        std::size_t i = 0;
        if (sv[0] == '-') {
            neg = true;
            i = 1;
        } else if (sv[0] == '+') {
            i = 1;
        }
        if (i >= sv.size()) {
            return {std::nullopt, DecimalParseError::InvalidSyntax};
        }

        // Reject NaN / Inf strings explicitly
        if (sv.substr(i) == "nan" || sv.substr(i) == "NaN" || sv.substr(i) == "NAN" ||
            sv.substr(i) == "inf" || sv.substr(i) == "INF" || sv.substr(i) == "Infinity") {
            return {std::nullopt, DecimalParseError::NonFiniteOrNan};
        }

        bool seen_dot = false;
        bool seen_digit = false;
        std::uint8_t frac_digits = 0;
        unsigned long long accum = 0;
        constexpr unsigned long long kMaxAbs = 9000000000000000000ULL; // 9e18 safe in int64_t

        for (; i < sv.size(); ++i) {
            const char c = sv[i];
            if (c == '.') {
                if (seen_dot) {
                    return {std::nullopt, DecimalParseError::InvalidSyntax};
                }
                seen_dot = true;
                continue;
            }
            if (c < '0' || c > '9') {
                return {std::nullopt, DecimalParseError::InvalidSyntax};
            }
            seen_digit = true;
            if (seen_dot) {
                if (frac_digits >= kMaxScale) {
                    return {std::nullopt, DecimalParseError::TooManyDecimals};
                }
                ++frac_digits;
            }
            const unsigned digit = static_cast<unsigned>(c - '0');
            if (accum > (kMaxAbs - digit) / 10ULL) {
                return {std::nullopt, DecimalParseError::Overflow};
            }
            accum = accum * 10ULL + digit;
        }

        if (!seen_digit) {
            return {std::nullopt, DecimalParseError::InvalidSyntax};
        }

        std::int64_t signed_val = static_cast<std::int64_t>(accum);
        if (neg && signed_val != 0) {
            signed_val = -signed_val;
        } else if (signed_val == 0) {
            neg = false;
        }

        return {DecimalValue{signed_val, frac_digits, neg}, DecimalParseError::None};
    }

    [[nodiscard]] bool is_zero() const noexcept { return mantissa == 0; }
    [[nodiscard]] bool is_positive() const noexcept { return mantissa > 0; }

    static bool pow10_u128(std::uint8_t exp, i128_t& out) noexcept {
        if (exp > 18) return false;
        out = 1;
        for (std::uint8_t i = 0; i < exp; ++i) {
            out *= 10;
        }
        return true;
    }

    static bool compare(const DecimalValue& a, const DecimalValue& b, int& cmp_out) noexcept {
        const std::uint8_t target_scale = a.scale > b.scale ? a.scale : b.scale;
        i128_t ma = a.mantissa;
        i128_t mb = b.mantissa;
        i128_t mult = 1;
        if (a.scale < target_scale) {
            if (!pow10_u128(static_cast<std::uint8_t>(target_scale - a.scale), mult)) return false;
            ma *= mult;
        }
        if (b.scale < target_scale) {
            if (!pow10_u128(static_cast<std::uint8_t>(target_scale - b.scale), mult)) return false;
            mb *= mult;
        }
        if (ma < mb) cmp_out = -1;
        else if (ma > mb) cmp_out = 1;
        else cmp_out = 0;
        return true;
    }

    static bool exact_divide(const DecimalValue& num, const DecimalValue& step, std::int64_t& out_ticks) noexcept {
        if (step.mantissa <= 0) return false;
        const std::uint8_t target_scale = num.scale > step.scale ? num.scale : step.scale;
        i128_t mn = num.mantissa;
        i128_t ms = step.mantissa;
        i128_t mult = 1;
        if (num.scale < target_scale) {
            if (!pow10_u128(static_cast<std::uint8_t>(target_scale - num.scale), mult)) return false;
            mn *= mult;
        }
        if (step.scale < target_scale) {
            if (!pow10_u128(static_cast<std::uint8_t>(target_scale - step.scale), mult)) return false;
            ms *= mult;
        }
        if (mn % ms != 0) {
            return false;
        }
        const i128_t q = mn / ms;
        if (q < INT64_MIN || q > INT64_MAX) {
            return false;
        }
        out_ticks = static_cast<std::int64_t>(q);
        return true;
    }
};

} // namespace lob::ingestion::validation
