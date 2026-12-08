#include "ingestion/event_normalization/quantity_unit_converter.hpp"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <limits>
#include <string>

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "QuantityUnitConverter";
constexpr unsigned long long kMaxAbsMantissa = 9000000000000000000ULL;

struct ExactDecimal128 {
    validation::i128_t mantissa{0};
    std::uint8_t scale{0};
};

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
    return lower == "nan" || lower == "inf" || lower == "infinity";
}

QuantityUnitResult make_error(
    NormalizationErrorCode code,
    std::string message,
    std::string original_value,
    QuantityRepresentation representation,
    std::uint8_t quantity_scale) {
    QuantityUnitResult res;
    res.ok = false;
    res.representation = representation;
    res.quantity_scale = quantity_scale;
    res.original_value = std::move(original_value);
    res.error = NormalizationError{
        code,
        "quantity",
        std::move(message),
        res.original_value,
        kComponent
    };
    return res;
}

bool pow10_i128(std::uint32_t exp, validation::i128_t& out) noexcept {
    if (exp > 36) {
        return false;
    }
    out = 1;
    for (std::uint32_t i = 0; i < exp; ++i) {
        out *= 10;
    }
    return true;
}

bool has_non_zero_fraction(const ExactDecimal128& val) noexcept {
    if (val.scale == 0 || val.mantissa == 0) {
        return false;
    }
    validation::i128_t divisor = 1;
    if (!pow10_i128(val.scale, divisor)) {
        return true;
    }
    return (val.mantissa % divisor) != 0;
}

bool is_multiple_of_decimal(
    const ExactDecimal128& qty,
    const validation::DecimalValue& step) noexcept {
    if (step.mantissa <= 0) {
        return false;
    }
    const std::uint8_t target_scale = qty.scale > step.scale ? qty.scale : step.scale;
    validation::i128_t mq = qty.mantissa;
    validation::i128_t ms = step.mantissa;
    validation::i128_t mult = 1;

    if (qty.scale < target_scale) {
        if (!pow10_i128(static_cast<std::uint32_t>(target_scale - qty.scale), mult)) {
            return false;
        }
        // Check overflow against i128 max (~1.7e38)
        constexpr validation::i128_t kSafeLimit =
            (static_cast<validation::i128_t>(1) << 125);
        const validation::i128_t abs_mq = mq < 0 ? -mq : mq;
        if (abs_mq > kSafeLimit / mult) {
            return false;
        }
        mq *= mult;
    }
    if (step.scale < target_scale) {
        if (!pow10_i128(static_cast<std::uint32_t>(target_scale - step.scale), mult)) {
            return false;
        }
        constexpr validation::i128_t kSafeLimit =
            (static_cast<validation::i128_t>(1) << 125);
        if (ms > kSafeLimit / mult) {
            return false;
        }
        ms *= mult;
    }
    return (mq % ms) == 0;
}

bool multiply_exact(
    const ExactDecimal128& a,
    const validation::DecimalValue& b,
    ExactDecimal128& out) noexcept {
    const std::uint32_t new_scale = static_cast<std::uint32_t>(a.scale) + static_cast<std::uint32_t>(b.scale);
    if (new_scale > 30) {
        return false;
    }
    constexpr validation::i128_t kSafeLimit =
        (static_cast<validation::i128_t>(1) << 125);
    const validation::i128_t abs_a = a.mantissa < 0 ? -a.mantissa : a.mantissa;
    const validation::i128_t abs_b = b.mantissa < 0
        ? -static_cast<validation::i128_t>(b.mantissa)
        : static_cast<validation::i128_t>(b.mantissa);
    if (abs_b != 0 && abs_a > kSafeLimit / abs_b) {
        return false;
    }
    out.mantissa = a.mantissa * static_cast<validation::i128_t>(b.mantissa);
    out.scale = static_cast<std::uint8_t>(new_scale);
    return true;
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

QuantityUnitResult convert_exact_impl(
    ExactDecimal128 qty,
    CanonicalEventType event_type,
    const InstrumentReference& instrument,
    const QuantityFieldConfig& config,
    std::string original_value,
    bool is_aggregate) {
    if (instrument.instrument_id.empty()) {
        return make_error(
            NormalizationErrorCode::MISSING_INSTRUMENT_METADATA,
            "Missing instrument reference metadata for quantity conversion",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    if (!instrument.has_valid_lot_size()) {
        return make_error(
            NormalizationErrorCode::INVALID_LOT_SIZE,
            "Invalid non-positive lot_size '" + instrument.lot_size_str +
                "' for instrument '" + instrument.instrument_id + "'",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    if (instrument.minimum_quantity_increment <= 0) {
        return make_error(
            NormalizationErrorCode::INVALID_LOT_SIZE,
            "Invalid non-positive minimum_quantity_increment for instrument '" +
                instrument.instrument_id + "'",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    if (instrument.quantity_scale > validation::DecimalValue::kMaxScale) {
        return make_error(
            NormalizationErrorCode::QUANTITY_OVERFLOW,
            "Instrument quantity_scale " + std::to_string(instrument.quantity_scale) +
                " exceeds supported maximum scale",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    // Negative quantity is always prohibited
    if (qty.mantissa < 0) {
        return make_error(
            NormalizationErrorCode::NEGATIVE_QUANTITY,
            "Negative quantity '" + original_value + "' is prohibited",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    const bool aggregate_exempt =
        is_aggregate || (event_type == CanonicalEventType::DepthSnapshot);

    // Zero quantity rules
    if (qty.mantissa == 0) {
        if (event_type == CanonicalEventType::CancelOrder && config.allow_zero_quantity_on_cancel) {
            QuantityUnitResult res;
            res.ok = true;
            res.quantity_units = 0;
            res.normalized_quantity = validation::DecimalValue{0, instrument.quantity_scale, false};
            res.representation = config.representation;
            res.quantity_scale = instrument.quantity_scale;
            res.contract_multiplier_applied = false;
            res.aggregate_exemption_applied = aggregate_exempt;
            res.original_value = std::move(original_value);
            return res;
        }
        return make_error(
            NormalizationErrorCode::ZERO_QUANTITY_PROHIBITED,
            "Zero quantity '" + original_value + "' is prohibited for event type " +
                to_string(event_type),
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    // For LotBased representation, convert lots -> base quantity using instrument.lot_size
    if (config.representation == QuantityRepresentation::LotBased) {
        ExactDecimal128 expanded{};
        if (!multiply_exact(qty, instrument.lot_size, expanded)) {
            return make_error(
                NormalizationErrorCode::QUANTITY_OVERFLOW,
                "Lot-based quantity '" + original_value + "' multiplied by lot_size overflows",
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        qty = expanded;
    }

    // Enforce fractional quantity policy
    if (!instrument.allow_fractional_quantity && has_non_zero_fraction(qty)) {
        return make_error(
            NormalizationErrorCode::FRACTIONAL_QUANTITY_PROHIBITED,
            "Fractional quantity '" + original_value + "' is prohibited for instrument '" +
                instrument.instrument_id + "'",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    // Enforce lot-size alignment unless exempt (DepthSnapshot / aggregate)
    if (!aggregate_exempt && !is_multiple_of_decimal(qty, instrument.lot_size)) {
        return make_error(
            NormalizationErrorCode::QUANTITY_OFF_LOT_GRID,
            "Quantity '" + original_value + "' is not aligned to lot_size '" +
                instrument.lot_size_str + "' for instrument '" + instrument.instrument_id + "'",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    // Apply contract_multiplier ONLY when explicitly enabled
    bool multiplier_applied = false;
    if (config.apply_contract_multiplier) {
        if (!instrument.contract_multiplier.is_positive()) {
            return make_error(
                NormalizationErrorCode::INVALID_QUANTITY,
                "Invalid non-positive contract_multiplier for instrument '" +
                    instrument.instrument_id + "'",
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        ExactDecimal128 scaled_qty{};
        if (!multiply_exact(qty, instrument.contract_multiplier, scaled_qty)) {
            return make_error(
                NormalizationErrorCode::QUANTITY_OVERFLOW,
                "Quantity '" + original_value + "' multiplied by contract_multiplier overflows",
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        qty = scaled_qty;
        multiplier_applied = true;
    }

    // Convert ExactDecimal128 to exact int64_t quantity_units at instrument.quantity_scale
    validation::i128_t units128 = qty.mantissa;
    if (qty.scale > instrument.quantity_scale) {
        const std::uint32_t diff =
            static_cast<std::uint32_t>(qty.scale - instrument.quantity_scale);
        validation::i128_t divisor = 1;
        if (!pow10_i128(diff, divisor)) {
            return make_error(
                NormalizationErrorCode::QUANTITY_PRECISION_LOSS,
                "Quantity '" + original_value + "' cannot be represented at quantity_scale " +
                    std::to_string(instrument.quantity_scale) + " without precision loss",
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        if ((units128 % divisor) != 0) {
            return make_error(
                NormalizationErrorCode::QUANTITY_PRECISION_LOSS,
                "Quantity '" + original_value + "' loses precision at quantity_scale " +
                    std::to_string(instrument.quantity_scale),
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        units128 /= divisor;
    } else if (qty.scale < instrument.quantity_scale) {
        const std::uint32_t diff =
            static_cast<std::uint32_t>(instrument.quantity_scale - qty.scale);
        validation::i128_t mult = 1;
        if (!pow10_i128(diff, mult)) {
            return make_error(
                NormalizationErrorCode::QUANTITY_OVERFLOW,
                "Quantity '" + original_value + "' overflows when scaling to quantity_scale " +
                    std::to_string(instrument.quantity_scale),
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        const validation::i128_t max_i64 =
            static_cast<validation::i128_t>(std::numeric_limits<std::int64_t>::max());
        if (units128 > max_i64 / mult) {
            return make_error(
                NormalizationErrorCode::QUANTITY_OVERFLOW,
                "Quantity '" + original_value + "' overflows int64_t quantity_units",
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        units128 *= mult;
    }

    if (units128 > static_cast<validation::i128_t>(std::numeric_limits<std::int64_t>::max())) {
        return make_error(
            NormalizationErrorCode::QUANTITY_OVERFLOW,
            "Quantity '" + original_value + "' overflows int64_t quantity_units",
            std::move(original_value),
            config.representation,
            instrument.quantity_scale);
    }

    const std::int64_t quantity_units = static_cast<std::int64_t>(units128);

    // Enforce minimum_quantity_increment unless exempt
    if (!aggregate_exempt) {
        if (quantity_units < instrument.minimum_quantity_increment) {
            return make_error(
                NormalizationErrorCode::QUANTITY_BELOW_MINIMUM,
                "Quantity '" + original_value + "' (" + std::to_string(quantity_units) +
                    " units) is below minimum_quantity_increment " +
                    std::to_string(instrument.minimum_quantity_increment),
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
        if ((quantity_units % instrument.minimum_quantity_increment) != 0) {
            return make_error(
                NormalizationErrorCode::QUANTITY_OFF_LOT_GRID,
                "Quantity '" + original_value + "' (" + std::to_string(quantity_units) +
                    " units) is not a multiple of minimum_quantity_increment " +
                    std::to_string(instrument.minimum_quantity_increment),
                std::move(original_value),
                config.representation,
                instrument.quantity_scale);
        }
    }

    QuantityUnitResult res;
    res.ok = true;
    res.quantity_units = quantity_units;
    res.normalized_quantity = validation::DecimalValue{quantity_units, instrument.quantity_scale, false};
    res.representation = config.representation;
    res.quantity_scale = instrument.quantity_scale;
    res.contract_multiplier_applied = multiplier_applied;
    res.aggregate_exemption_applied = aggregate_exempt;
    res.original_value = std::move(original_value);
    return res;
}

} // namespace

QuantityUnitResult QuantityUnitConverter::convert(
    std::string_view raw_quantity,
    CanonicalEventType event_type,
    const InstrumentReference& instrument,
    const QuantityFieldConfig& config,
    bool is_aggregate) {
    const std::string original(raw_quantity);
    const std::string_view trimmed = trim_view(raw_quantity);
    if (trimmed.empty()) {
        return make_error(
            NormalizationErrorCode::MISSING_QUANTITY,
            "Quantity value is empty",
            original,
            config.representation,
            instrument.quantity_scale);
    }

    if (is_non_finite_token(trimmed)) {
        return make_error(
            NormalizationErrorCode::INVALID_QUANTITY,
            "Non-finite quantity value '" + original + "'",
            original,
            config.representation,
            instrument.quantity_scale);
    }

    switch (config.representation) {
        case QuantityRepresentation::Integer: {
            if (trimmed.find('.') != std::string_view::npos) {
                auto [parsed, err] = validation::DecimalValue::parse(trimmed);
                if (parsed.has_value()) {
                    const ExactDecimal128 dec{parsed->mantissa, parsed->scale};
                    if (dec.mantissa < 0) {
                        return make_error(
                            NormalizationErrorCode::NEGATIVE_QUANTITY,
                            "Negative quantity '" + original + "' is prohibited",
                            original,
                            config.representation,
                            instrument.quantity_scale);
                    }
                    if (has_non_zero_fraction(dec)) {
                        return make_error(
                            NormalizationErrorCode::FRACTIONAL_QUANTITY_PROHIBITED,
                            "Fractional quantity '" + original + "' is prohibited for Integer representation",
                            original,
                            config.representation,
                            instrument.quantity_scale);
                    }
                }
                return make_error(
                    NormalizationErrorCode::INVALID_QUANTITY,
                    "Expected integer quantity, got '" + original + "'",
                    original,
                    config.representation,
                    instrument.quantity_scale);
            }
            std::int64_t parsed = 0;
            bool overflowed = false;
            if (!parse_strict_int64(trimmed, parsed, overflowed)) {
                if (overflowed) {
                    return make_error(
                        NormalizationErrorCode::QUANTITY_OVERFLOW,
                        "Integer quantity '" + original + "' overflows supported range",
                        original,
                        config.representation,
                        instrument.quantity_scale);
                }
                return make_error(
                    NormalizationErrorCode::INVALID_QUANTITY,
                    "Invalid integer quantity '" + original + "'",
                    original,
                    config.representation,
                    instrument.quantity_scale);
            }
            return convert_exact_impl(
                ExactDecimal128{parsed, 0},
                event_type,
                instrument,
                config,
                original,
                is_aggregate);
        }

        case QuantityRepresentation::ScaledInteger: {
            std::int64_t parsed = 0;
            bool overflowed = false;
            if (!parse_strict_int64(trimmed, parsed, overflowed)) {
                if (overflowed) {
                    return make_error(
                        NormalizationErrorCode::QUANTITY_OVERFLOW,
                        "Scaled integer quantity '" + original + "' overflows supported range",
                        original,
                        config.representation,
                        instrument.quantity_scale);
                }
                return make_error(
                    NormalizationErrorCode::INVALID_QUANTITY,
                    "Invalid scaled integer quantity '" + original + "'",
                    original,
                    config.representation,
                    instrument.quantity_scale);
            }

            if (config.scale >= 0) {
                if (config.scale > static_cast<std::int32_t>(validation::DecimalValue::kMaxScale)) {
                    return make_error(
                        NormalizationErrorCode::QUANTITY_PRECISION_LOSS,
                        "Quantity scale " + std::to_string(config.scale) + " exceeds maximum supported scale",
                        original,
                        config.representation,
                        instrument.quantity_scale);
                }
                return convert_exact_impl(
                    ExactDecimal128{parsed, static_cast<std::uint8_t>(config.scale)},
                    event_type,
                    instrument,
                    config,
                    original,
                    is_aggregate);
            }

            const std::int64_t pos_exp = -static_cast<std::int64_t>(config.scale);
            validation::i128_t mult = 1;
            if (pos_exp > 18 || !pow10_i128(static_cast<std::uint32_t>(pos_exp), mult)) {
                if (parsed == 0) {
                    return convert_exact_impl(
                        ExactDecimal128{0, 0},
                        event_type,
                        instrument,
                        config,
                        original,
                        is_aggregate);
                }
                return make_error(
                    NormalizationErrorCode::QUANTITY_OVERFLOW,
                    "Scaled integer quantity '" + original + "' overflows with scale " +
                        std::to_string(config.scale),
                    original,
                    config.representation,
                    instrument.quantity_scale);
            }
            const validation::i128_t val128 = static_cast<validation::i128_t>(parsed);
            const validation::i128_t abs128 = val128 < 0 ? -val128 : val128;
            const validation::i128_t max_i64 =
                static_cast<validation::i128_t>(std::numeric_limits<std::int64_t>::max());
            if (abs128 > max_i64 / mult) {
                return make_error(
                    NormalizationErrorCode::QUANTITY_OVERFLOW,
                    "Scaled integer quantity '" + original + "' overflows int64_t",
                    original,
                    config.representation,
                    instrument.quantity_scale);
            }
            return convert_exact_impl(
                ExactDecimal128{val128 * mult, 0},
                event_type,
                instrument,
                config,
                original,
                is_aggregate);
        }

        case QuantityRepresentation::DecimalString:
        case QuantityRepresentation::LotBased:
        case QuantityRepresentation::Contract: {
            auto [parsed, err] = validation::DecimalValue::parse(trimmed);
            if (!parsed.has_value()) {
                switch (err) {
                    case validation::DecimalParseError::Empty:
                        return make_error(
                            NormalizationErrorCode::MISSING_QUANTITY,
                            "Quantity value is empty",
                            original,
                            config.representation,
                            instrument.quantity_scale);
                    case validation::DecimalParseError::Overflow:
                        return make_error(
                            NormalizationErrorCode::QUANTITY_OVERFLOW,
                            "Quantity '" + original + "' overflows decimal mantissa",
                            original,
                            config.representation,
                            instrument.quantity_scale);
                    case validation::DecimalParseError::TooManyDecimals:
                        return make_error(
                            NormalizationErrorCode::QUANTITY_PRECISION_LOSS,
                            "Quantity '" + original + "' exceeds maximum supported decimal precision",
                            original,
                            config.representation,
                            instrument.quantity_scale);
                    case validation::DecimalParseError::NonFiniteOrNan:
                    case validation::DecimalParseError::InvalidSyntax:
                    case validation::DecimalParseError::None:
                    default:
                        return make_error(
                            NormalizationErrorCode::INVALID_QUANTITY,
                            "Invalid quantity syntax '" + original + "'",
                            original,
                            config.representation,
                            instrument.quantity_scale);
                }
            }
            return convert_exact_impl(
                ExactDecimal128{parsed->mantissa, parsed->scale},
                event_type,
                instrument,
                config,
                original,
                is_aggregate);
        }
    }

    return make_error(
        NormalizationErrorCode::INVALID_QUANTITY,
        "Unsupported quantity representation",
        original,
        config.representation,
        instrument.quantity_scale);
}

QuantityUnitResult QuantityUnitConverter::convert(
    std::string_view raw_quantity,
    CanonicalEventType event_type,
    const InstrumentReference& instrument,
    const MappingProfile& profile,
    bool is_aggregate) {
    return convert(raw_quantity, event_type, instrument, profile.quantity_config, is_aggregate);
}

QuantityUnitResult QuantityUnitConverter::convert_integer(
    std::int64_t raw_quantity,
    CanonicalEventType event_type,
    const InstrumentReference& instrument,
    const QuantityFieldConfig& config,
    bool is_aggregate) {
    const std::string original = std::to_string(raw_quantity);
    if (config.representation == QuantityRepresentation::ScaledInteger) {
        if (config.scale >= 0) {
            if (config.scale > static_cast<std::int32_t>(validation::DecimalValue::kMaxScale)) {
                return make_error(
                    NormalizationErrorCode::QUANTITY_PRECISION_LOSS,
                    "Quantity scale " + std::to_string(config.scale) + " exceeds maximum supported scale",
                    original,
                    config.representation,
                    instrument.quantity_scale);
            }
            return convert_exact_impl(
                ExactDecimal128{raw_quantity, static_cast<std::uint8_t>(config.scale)},
                event_type,
                instrument,
                config,
                original,
                is_aggregate);
        }
        const std::int64_t pos_exp = -static_cast<std::int64_t>(config.scale);
        validation::i128_t mult = 1;
        if (pos_exp > 18 || !pow10_i128(static_cast<std::uint32_t>(pos_exp), mult)) {
            if (raw_quantity == 0) {
                return convert_exact_impl(
                    ExactDecimal128{0, 0},
                    event_type,
                    instrument,
                    config,
                    original,
                    is_aggregate);
            }
            return make_error(
                NormalizationErrorCode::QUANTITY_OVERFLOW,
                "Scaled integer quantity '" + original + "' overflows",
                original,
                config.representation,
                instrument.quantity_scale);
        }
        const validation::i128_t val128 = static_cast<validation::i128_t>(raw_quantity);
        const validation::i128_t abs128 = val128 < 0 ? -val128 : val128;
        const validation::i128_t max_i64 =
            static_cast<validation::i128_t>(std::numeric_limits<std::int64_t>::max());
        if (abs128 > max_i64 / mult) {
            return make_error(
                NormalizationErrorCode::QUANTITY_OVERFLOW,
                "Scaled integer quantity '" + original + "' overflows int64_t",
                original,
                config.representation,
                instrument.quantity_scale);
        }
        return convert_exact_impl(
            ExactDecimal128{val128 * mult, 0},
            event_type,
            instrument,
            config,
            original,
            is_aggregate);
    }

    return convert_exact_impl(
        ExactDecimal128{raw_quantity, 0},
        event_type,
        instrument,
        config,
        original,
        is_aggregate);
}

QuantityUnitResult QuantityUnitConverter::convert_decimal(
    const validation::DecimalValue& quantity,
    CanonicalEventType event_type,
    const InstrumentReference& instrument,
    const QuantityFieldConfig& config,
    std::string_view original_value,
    bool is_aggregate) {
    const std::string orig = original_value.empty()
        ? units_to_decimal_string(quantity.mantissa, quantity.scale)
        : std::string(original_value);
    return convert_exact_impl(
        ExactDecimal128{quantity.mantissa, quantity.scale},
        event_type,
        instrument,
        config,
        orig,
        is_aggregate);
}

std::string QuantityUnitConverter::units_to_decimal_string(
    std::int64_t quantity_units,
    std::uint8_t quantity_scale) {
    if (quantity_units == 0) {
        if (quantity_scale == 0) {
            return "0";
        }
        return "0." + std::string(quantity_scale, '0');
    }
    const bool neg = quantity_units < 0;
    const unsigned long long abs_u = neg
        ? static_cast<unsigned long long>(-static_cast<validation::i128_t>(quantity_units))
        : static_cast<unsigned long long>(quantity_units);
    std::string digits = std::to_string(abs_u);
    if (quantity_scale == 0) {
        return neg ? ("-" + digits) : digits;
    }
    if (digits.size() <= quantity_scale) {
        digits.insert(0, static_cast<std::size_t>(quantity_scale) + 1 - digits.size(), '0');
    }
    digits.insert(digits.size() - quantity_scale, 1, '.');
    return neg ? ("-" + digits) : digits;
}

} // namespace lob::ingestion::event_normalization
