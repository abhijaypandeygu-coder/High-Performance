#include "ingestion/event_normalization/price_normalizer.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cmath>
#include <limits>
#include <string>

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "PriceNormalizer";
constexpr unsigned long long kMaxAbsMantissa = 9000000000000000000ULL; // Matches DecimalValue::parse

std::string_view trim_view(std::string_view sv) noexcept {
    std::size_t start = 0;
    while (start < sv.size() && std::isspace(static_cast<unsigned char>(sv[start]))) {
        ++start;
    }
    std::size_t end = sv.size();
    while (end > start && std::isspace(static_cast<unsigned char>(sv[end - 1]))) {
        --end;
    }
    return sv.substr(start, end - start);
}

std::string to_lower_copy(std::string_view sv) {
    std::string out(sv);
    std::transform(out.begin(), out.end(), out.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return out;
}

bool is_non_finite_token(std::string_view sv) {
    if (sv.empty()) {
        return false;
    }
    if (sv[0] == '+' || sv[0] == '-') {
        sv.remove_prefix(1);
    }
    const std::string lower = to_lower_copy(sv);
    return lower == "nan" || lower == "inf" || lower == "infinity" ||
           lower == "+nan" || lower == "-nan";
}

NormalizedPriceResult make_error(
    NormalizationErrorCode code,
    std::string message,
    std::string original_value,
    PriceRepresentation representation) {
    NormalizedPriceResult res;
    res.ok = false;
    res.representation = representation;
    res.original_value = std::move(original_value);
    res.error = NormalizationError{
        code,
        "price",
        std::move(message),
        res.original_value,
        kComponent
    };
    return res;
}

std::uint8_t effective_max_scale(const PriceFieldConfig& config) noexcept {
    return std::min<std::uint8_t>(config.max_decimal_places, validation::DecimalValue::kMaxScale);
}

NormalizedPriceResult finalize_value(
    validation::DecimalValue val,
    std::uint8_t orig_scale,
    std::string original_value,
    PriceRepresentation representation,
    const PriceFieldConfig& config) {
    if (val.mantissa == 0) {
        val.is_negative = false;
    } else {
        val.is_negative = (val.mantissa < 0);
    }

    if (val.is_negative && !config.allow_negative_prices) {
        return make_error(
            NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED,
            "Negative price '" + original_value + "' is prohibited by configuration",
            std::move(original_value),
            representation);
    }

    if (val.scale > effective_max_scale(config)) {
        return make_error(
            NormalizationErrorCode::PRICE_PRECISION_EXCEEDED,
            "Price '" + original_value + "' exceeds maximum decimal precision of " +
                std::to_string(effective_max_scale(config)),
            std::move(original_value),
            representation);
    }

    NormalizedPriceResult res;
    res.ok = true;
    res.value = val;
    res.representation = representation;
    res.original_value = std::move(original_value);
    res.original_scale = orig_scale;
    return res;
}

bool parse_strict_int64(std::string_view sv, std::int64_t& out, bool& overflowed) noexcept {
    overflowed = false;
    if (sv.empty()) {
        return false;
    }
    std::size_t idx = 0;
    bool neg = false;
    if (sv[0] == '-') {
        neg = true;
        idx = 1;
    } else if (sv[0] == '+') {
        idx = 1;
    }
    if (idx >= sv.size()) {
        return false;
    }

    unsigned long long accum = 0;
    for (; idx < sv.size(); ++idx) {
        const char c = sv[idx];
        if (c < '0' || c > '9') {
            return false;
        }
        const unsigned digit = static_cast<unsigned>(c - '0');
        if (accum > (kMaxAbsMantissa - digit) / 10ULL) {
            overflowed = true;
            return false;
        }
        accum = accum * 10ULL + digit;
    }

    std::int64_t signed_val = static_cast<std::int64_t>(accum);
    if (neg && signed_val != 0) {
        signed_val = -signed_val;
    }
    out = signed_val;
    return true;
}

NormalizedPriceResult normalize_decimal_string_impl(
    std::string_view trimmed,
    std::string original_value,
    PriceRepresentation representation,
    const PriceFieldConfig& config) {
    if (is_non_finite_token(trimmed)) {
        return make_error(
            NormalizationErrorCode::NON_FINITE_PRICE,
            "Non-finite price value '" + original_value + "'",
            std::move(original_value),
            representation);
    }

    auto [parsed, err] = validation::DecimalValue::parse(trimmed);
    if (!parsed.has_value()) {
        switch (err) {
            case validation::DecimalParseError::Empty:
                return make_error(
                    NormalizationErrorCode::MISSING_PRICE,
                    "Price value is empty",
                    std::move(original_value),
                    representation);
            case validation::DecimalParseError::NonFiniteOrNan:
                return make_error(
                    NormalizationErrorCode::NON_FINITE_PRICE,
                    "Non-finite price value '" + original_value + "'",
                    std::move(original_value),
                    representation);
            case validation::DecimalParseError::Overflow:
                return make_error(
                    NormalizationErrorCode::PRICE_OVERFLOW,
                    "Price value '" + original_value + "' overflows decimal mantissa",
                    std::move(original_value),
                    representation);
            case validation::DecimalParseError::TooManyDecimals:
                return make_error(
                    NormalizationErrorCode::PRICE_PRECISION_EXCEEDED,
                    "Price value '" + original_value + "' exceeds maximum supported decimal precision",
                    std::move(original_value),
                    representation);
            case validation::DecimalParseError::InvalidSyntax:
            case validation::DecimalParseError::None:
            default:
                return make_error(
                    NormalizationErrorCode::INVALID_PRICE,
                    "Invalid price syntax '" + original_value + "'",
                    std::move(original_value),
                    representation);
        }
    }

    return finalize_value(*parsed, parsed->scale, std::move(original_value), representation, config);
}

NormalizedPriceResult normalize_scaled_impl(
    std::int64_t raw_mantissa,
    std::int32_t scale,
    std::string original_value,
    PriceRepresentation representation,
    const PriceFieldConfig& config) {
    const validation::i128_t val128 = static_cast<validation::i128_t>(raw_mantissa);
    const validation::i128_t abs128 = val128 < 0 ? -val128 : val128;
    const validation::i128_t max128 = static_cast<validation::i128_t>(kMaxAbsMantissa);

    if (abs128 > max128) {
        return make_error(
            NormalizationErrorCode::PRICE_OVERFLOW,
            "Scaled price '" + original_value + "' exceeds supported mantissa range",
            std::move(original_value),
            representation);
    }

    if (scale >= 0) {
        if (scale > static_cast<std::int32_t>(effective_max_scale(config))) {
            return make_error(
                NormalizationErrorCode::PRICE_PRECISION_EXCEEDED,
                "Price scale " + std::to_string(scale) + " exceeds maximum decimal precision of " +
                    std::to_string(effective_max_scale(config)),
                std::move(original_value),
                representation);
        }
        const auto u8_scale = static_cast<std::uint8_t>(scale);
        validation::DecimalValue dec{raw_mantissa, u8_scale, raw_mantissa < 0};
        return finalize_value(dec, u8_scale, std::move(original_value), representation, config);
    }

    // Negative scale means multiply by 10^(-scale)
    const std::int64_t pos_exp = -static_cast<std::int64_t>(scale);
    if (pos_exp > 18) {
        if (raw_mantissa == 0) {
            return finalize_value(validation::DecimalValue{0, 0, false}, 0,
                                  std::move(original_value), representation, config);
        }
        return make_error(
            NormalizationErrorCode::PRICE_OVERFLOW,
            "Price scale " + std::to_string(scale) + " overflows decimal mantissa",
            std::move(original_value),
            representation);
    }

    validation::i128_t mult = 1;
    if (!validation::DecimalValue::pow10_u128(static_cast<std::uint8_t>(pos_exp), mult)) {
        return make_error(
            NormalizationErrorCode::PRICE_OVERFLOW,
            "Price scale " + std::to_string(scale) + " overflows decimal mantissa",
            std::move(original_value),
            representation);
    }

    if (abs128 > max128 / mult) {
        return make_error(
            NormalizationErrorCode::PRICE_OVERFLOW,
            "Scaled price '" + original_value + "' overflows decimal mantissa",
            std::move(original_value),
            representation);
    }

    const std::int64_t scaled_val = static_cast<std::int64_t>(val128 * mult);
    validation::DecimalValue dec{scaled_val, 0, scaled_val < 0};
    return finalize_value(dec, 0, std::move(original_value), representation, config);
}

// Parses decimal or scientific notation string (used for DoubleUpstream) into exact DecimalValue.
NormalizedPriceResult parse_scientific_or_decimal(
    std::string_view trimmed,
    std::string original_value,
    PriceRepresentation representation,
    const PriceFieldConfig& config) {
    if (is_non_finite_token(trimmed)) {
        return make_error(
            NormalizationErrorCode::NON_FINITE_PRICE,
            "Non-finite price value '" + original_value + "'",
            std::move(original_value),
            representation);
    }

    const std::size_t exp_pos = trimmed.find_first_of("eE");
    if (exp_pos == std::string_view::npos) {
        return normalize_decimal_string_impl(trimmed, std::move(original_value), representation, config);
    }

    const std::string_view mantissa_sv = trimmed.substr(0, exp_pos);
    const std::string_view exp_sv = trimmed.substr(exp_pos + 1);
    if (mantissa_sv.empty() || exp_sv.empty()) {
        return make_error(
            NormalizationErrorCode::INVALID_PRICE,
            "Invalid scientific notation price '" + original_value + "'",
            std::move(original_value),
            representation);
    }

    // Parse exponent
    std::size_t ei = 0;
    bool exp_neg = false;
    if (exp_sv[0] == '-') {
        exp_neg = true;
        ei = 1;
    } else if (exp_sv[0] == '+') {
        ei = 1;
    }
    if (ei >= exp_sv.size()) {
        return make_error(
            NormalizationErrorCode::INVALID_PRICE,
            "Invalid exponent in price '" + original_value + "'",
            std::move(original_value),
            representation);
    }
    std::int64_t exp_abs = 0;
    for (; ei < exp_sv.size(); ++ei) {
        const char c = exp_sv[ei];
        if (c < '0' || c > '9') {
            return make_error(
                NormalizationErrorCode::INVALID_PRICE,
                "Invalid exponent character in price '" + original_value + "'",
                std::move(original_value),
                representation);
        }
        if (exp_abs < 1000000) {
            exp_abs = exp_abs * 10 + (c - '0');
        }
    }
    const std::int64_t exp_val = exp_neg ? -exp_abs : exp_abs;

    // Parse mantissa digits directly so we don't prematurely fail on temporary scale before applying exp
    std::size_t mi = 0;
    bool neg = false;
    if (mantissa_sv[0] == '-') {
        neg = true;
        mi = 1;
    } else if (mantissa_sv[0] == '+') {
        mi = 1;
    }
    if (mi >= mantissa_sv.size()) {
        return make_error(
            NormalizationErrorCode::INVALID_PRICE,
            "Invalid mantissa in price '" + original_value + "'",
            std::move(original_value),
            representation);
    }

    bool seen_dot = false;
    bool seen_digit = false;
    std::int64_t frac_digits = 0;
    unsigned long long accum = 0;
    for (; mi < mantissa_sv.size(); ++mi) {
        const char c = mantissa_sv[mi];
        if (c == '.') {
            if (seen_dot) {
                return make_error(
                    NormalizationErrorCode::INVALID_PRICE,
                    "Multiple decimal points in price '" + original_value + "'",
                    std::move(original_value),
                    representation);
            }
            seen_dot = true;
            continue;
        }
        if (c < '0' || c > '9') {
            return make_error(
                NormalizationErrorCode::INVALID_PRICE,
                "Invalid digit in price '" + original_value + "'",
                std::move(original_value),
                representation);
        }
        seen_digit = true;
        if (seen_dot) {
            ++frac_digits;
        }
        const unsigned digit = static_cast<unsigned>(c - '0');
        if (accum > (kMaxAbsMantissa - digit) / 10ULL) {
            return make_error(
                NormalizationErrorCode::PRICE_OVERFLOW,
                "Price '" + original_value + "' overflows mantissa",
                std::move(original_value),
                representation);
        }
        accum = accum * 10ULL + digit;
    }

    if (!seen_digit) {
        return make_error(
            NormalizationErrorCode::INVALID_PRICE,
            "No digits in price '" + original_value + "'",
            std::move(original_value),
            representation);
    }

    if (accum == 0) {
        return finalize_value(validation::DecimalValue{0, 0, false}, 0,
                              std::move(original_value), representation, config);
    }

    // Effective scale = frac_digits - exp_val
    std::int64_t net_scale = frac_digits - exp_val;

    // Trim trailing zeros from accum if net_scale > max_scale (exact representation without rounding)
    const std::int64_t max_sc = static_cast<std::int64_t>(effective_max_scale(config));
    while (net_scale > max_sc && accum % 10ULL == 0) {
        accum /= 10ULL;
        --net_scale;
    }

    if (net_scale > max_sc) {
        return make_error(
            NormalizationErrorCode::PRICE_PRECISION_EXCEEDED,
            "Price '" + original_value + "' exceeds maximum decimal precision of " +
                std::to_string(max_sc),
            std::move(original_value),
            representation);
    }

    std::int64_t signed_val = static_cast<std::int64_t>(accum);
    if (neg) {
        signed_val = -signed_val;
    }

    if (net_scale >= 0) {
        const auto u8_scale = static_cast<std::uint8_t>(net_scale);
        return finalize_value(validation::DecimalValue{signed_val, u8_scale, neg}, u8_scale,
                              std::move(original_value), representation, config);
    }

    // net_scale < 0: multiply by 10^(-net_scale)
    return normalize_scaled_impl(
        signed_val,
        static_cast<std::int32_t>(net_scale),
        std::move(original_value),
        representation,
        config);
}

} // namespace

NormalizedPriceResult PriceNormalizer::normalize(
    std::string_view raw_price,
    const PriceFieldConfig& config) {
    const std::string original(raw_price);
    const std::string_view trimmed = trim_view(raw_price);
    if (trimmed.empty()) {
        return make_error(
            NormalizationErrorCode::MISSING_PRICE,
            "Price value is empty",
            original,
            config.representation);
    }

    if (is_non_finite_token(trimmed)) {
        return make_error(
            NormalizationErrorCode::NON_FINITE_PRICE,
            "Non-finite price value '" + original + "'",
            original,
            config.representation);
    }

    switch (config.representation) {
        case PriceRepresentation::DecimalString:
            return normalize_decimal_string_impl(trimmed, original, config.representation, config);

        case PriceRepresentation::Integer: {
            std::int64_t parsed = 0;
            bool overflowed = false;
            if (!parse_strict_int64(trimmed, parsed, overflowed)) {
                if (overflowed) {
                    return make_error(
                        NormalizationErrorCode::PRICE_OVERFLOW,
                        "Integer price '" + original + "' overflows supported range",
                        original,
                        config.representation);
                }
                return make_error(
                    NormalizationErrorCode::INVALID_PRICE,
                    "Invalid integer price '" + original + "'",
                    original,
                    config.representation);
            }
            return finalize_value(
                validation::DecimalValue{parsed, 0, parsed < 0},
                0,
                original,
                config.representation,
                config);
        }

        case PriceRepresentation::ScaledInteger: {
            std::int64_t parsed = 0;
            bool overflowed = false;
            if (!parse_strict_int64(trimmed, parsed, overflowed)) {
                if (overflowed) {
                    return make_error(
                        NormalizationErrorCode::PRICE_OVERFLOW,
                        "Scaled integer price '" + original + "' overflows supported range",
                        original,
                        config.representation);
                }
                return make_error(
                    NormalizationErrorCode::INVALID_PRICE,
                    "Invalid scaled integer price '" + original + "'",
                    original,
                    config.representation);
            }
            return normalize_scaled_impl(parsed, config.scale, original, config.representation, config);
        }

        case PriceRepresentation::FixedPoint: {
            if (trimmed.find('.') != std::string_view::npos) {
                return normalize_decimal_string_impl(trimmed, original, config.representation, config);
            }
            std::int64_t parsed = 0;
            bool overflowed = false;
            if (!parse_strict_int64(trimmed, parsed, overflowed)) {
                if (overflowed) {
                    return make_error(
                        NormalizationErrorCode::PRICE_OVERFLOW,
                        "Fixed-point price '" + original + "' overflows supported range",
                        original,
                        config.representation);
                }
                return make_error(
                    NormalizationErrorCode::INVALID_PRICE,
                    "Invalid fixed-point price '" + original + "'",
                    original,
                    config.representation);
            }
            return normalize_scaled_impl(parsed, config.scale, original, config.representation, config);
        }

        case PriceRepresentation::DoubleUpstream:
            return parse_scientific_or_decimal(trimmed, original, config.representation, config);
    }

    return make_error(
        NormalizationErrorCode::INVALID_PRICE,
        "Unsupported price representation",
        original,
        config.representation);
}

NormalizedPriceResult PriceNormalizer::normalize(
    std::string_view raw_price,
    const MappingProfile& profile) {
    return normalize(raw_price, profile.price_config);
}

NormalizedPriceResult PriceNormalizer::normalize_integer(
    std::int64_t raw_price,
    const PriceFieldConfig& config) {
    const std::string original = std::to_string(raw_price);
    const validation::i128_t abs128 = raw_price < 0
        ? -static_cast<validation::i128_t>(raw_price)
        : static_cast<validation::i128_t>(raw_price);
    if (abs128 > static_cast<validation::i128_t>(kMaxAbsMantissa)) {
        return make_error(
            NormalizationErrorCode::PRICE_OVERFLOW,
            "Integer price '" + original + "' overflows supported range",
            original,
            PriceRepresentation::Integer);
    }
    return finalize_value(
        validation::DecimalValue{raw_price, 0, raw_price < 0},
        0,
        original,
        PriceRepresentation::Integer,
        config);
}

NormalizedPriceResult PriceNormalizer::normalize_scaled_integer(
    std::int64_t scaled_price,
    std::int32_t scale,
    const PriceFieldConfig& config) {
    return normalize_scaled_impl(
        scaled_price,
        scale,
        std::to_string(scaled_price),
        PriceRepresentation::ScaledInteger,
        config);
}

NormalizedPriceResult PriceNormalizer::normalize_fixed_point(
    std::int64_t fixed_price,
    std::int32_t scale,
    const PriceFieldConfig& config) {
    return normalize_scaled_impl(
        fixed_price,
        scale,
        std::to_string(fixed_price),
        PriceRepresentation::FixedPoint,
        config);
}

NormalizedPriceResult PriceNormalizer::normalize_double(
    double raw_price,
    const PriceFieldConfig& config) {
    if (std::isnan(raw_price)) {
        return make_error(
            NormalizationErrorCode::NON_FINITE_PRICE,
            "Upstream double price is NaN",
            "NaN",
            PriceRepresentation::DoubleUpstream);
    }
    if (std::isinf(raw_price)) {
        return make_error(
            NormalizationErrorCode::NON_FINITE_PRICE,
            "Upstream double price is infinite",
            raw_price < 0 ? "-Inf" : "Inf",
            PriceRepresentation::DoubleUpstream);
    }

    // Canonicalize -0.0 to 0.0
    if (raw_price == 0.0) {
        raw_price = 0.0;
    }

    char buf[64]{};
    auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), raw_price);
    if (ec != std::errc{}) {
        return make_error(
            NormalizationErrorCode::INVALID_PRICE,
            "Failed to format upstream double price",
            "",
            PriceRepresentation::DoubleUpstream);
    }
    const std::string original(buf, static_cast<std::size_t>(ptr - buf));

    if (raw_price < 0.0 && !config.allow_negative_prices) {
        return make_error(
            NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED,
            "Negative price '" + original + "' is prohibited by configuration",
            original,
            PriceRepresentation::DoubleUpstream);
    }

    if (std::fabs(raw_price) > static_cast<double>(kMaxAbsMantissa)) {
        return make_error(
            NormalizationErrorCode::PRICE_OVERFLOW,
            "Upstream double price '" + original + "' overflows supported range",
            original,
            PriceRepresentation::DoubleUpstream);
    }

    return parse_scientific_or_decimal(original, original, PriceRepresentation::DoubleUpstream, config);
}

} // namespace lob::ingestion::event_normalization
