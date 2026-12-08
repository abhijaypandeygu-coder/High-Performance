#include "ingestion/event_normalization/price_tick_converter.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <string>

namespace lob::ingestion::event_normalization {

namespace {

constexpr const char* kComponent = "PriceTickConverter";

PriceTickResult make_error(
    NormalizationErrorCode code,
    std::string message,
    std::string original_value,
    const validation::DecimalValue& price,
    const validation::DecimalValue& tick_size) {
    PriceTickResult res;
    res.ok = false;
    res.normalized_price = price;
    res.tick_size = tick_size;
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

std::string decimal_to_display(const validation::DecimalValue& val) {
    if (val.mantissa == 0) {
        if (val.scale == 0) {
            return "0";
        }
        return "0." + std::string(val.scale, '0');
    }
    const bool neg = val.mantissa < 0;
    const unsigned long long abs_m = neg
        ? static_cast<unsigned long long>(-static_cast<validation::i128_t>(val.mantissa))
        : static_cast<unsigned long long>(val.mantissa);
    std::string digits = std::to_string(abs_m);
    if (val.scale == 0) {
        return neg ? ("-" + digits) : digits;
    }
    if (digits.size() <= val.scale) {
        digits.insert(0, static_cast<std::size_t>(val.scale) + 1 - digits.size(), '0');
    }
    digits.insert(digits.size() - val.scale, 1, '.');
    return neg ? ("-" + digits) : digits;
}

// Classifies why DecimalValue::exact_divide returned false: off-grid vs overflow.
bool is_overflow_failure(
    const validation::DecimalValue& price,
    const validation::DecimalValue& tick) noexcept {
    const std::uint8_t target_scale = price.scale > tick.scale ? price.scale : tick.scale;
    validation::i128_t mn = price.mantissa;
    validation::i128_t ms = tick.mantissa;
    validation::i128_t mult = 1;

    if (price.scale < target_scale) {
        if (!validation::DecimalValue::pow10_u128(
                static_cast<std::uint8_t>(target_scale - price.scale), mult)) {
            return true;
        }
        mn *= mult;
    }
    if (tick.scale < target_scale) {
        if (!validation::DecimalValue::pow10_u128(
                static_cast<std::uint8_t>(target_scale - tick.scale), mult)) {
            return true;
        }
        ms *= mult;
    }
    if (ms == 0) {
        return true;
    }
    if (mn % ms != 0) {
        return false; // Off tick grid
    }
    const validation::i128_t q = mn / ms;
    return q < static_cast<validation::i128_t>(std::numeric_limits<std::int64_t>::min()) ||
           q > static_cast<validation::i128_t>(std::numeric_limits<std::int64_t>::max());
}

} // namespace

PriceTickResult PriceTickConverter::convert(
    const validation::DecimalValue& price,
    const InstrumentReference& instrument,
    const PriceFieldConfig& /*config*/,
    std::string_view original_value) {
    const std::string orig = original_value.empty()
        ? decimal_to_display(price)
        : std::string(original_value);

    if (instrument.instrument_id.empty()) {
        return make_error(
            NormalizationErrorCode::MISSING_INSTRUMENT_METADATA,
            "Missing instrument reference metadata for price tick conversion",
            orig,
            price,
            instrument.tick_size);
    }

    if (!instrument.has_valid_tick_size()) {
        return make_error(
            NormalizationErrorCode::INVALID_TICK_SIZE,
            "Invalid non-positive tick_size '" + instrument.tick_size_str +
                "' for instrument '" + instrument.instrument_id + "'",
            orig,
            price,
            instrument.tick_size);
    }

    if (price.mantissa < 0 && instrument.require_positive_price) {
        return make_error(
            NormalizationErrorCode::NEGATIVE_PRICE_PROHIBITED,
            "Negative price '" + orig + "' is prohibited for instrument '" +
                instrument.instrument_id + "'",
            orig,
            price,
            instrument.tick_size);
    }

    if (price.is_zero() && instrument.require_positive_price) {
        return make_error(
            NormalizationErrorCode::INVALID_PRICE,
            "Zero price '" + orig + "' is prohibited for instrument '" +
                instrument.instrument_id + "' (require_positive_price=true)",
            orig,
            price,
            instrument.tick_size);
    }

    std::int64_t ticks = 0;
    if (!validation::DecimalValue::exact_divide(price, instrument.tick_size, ticks)) {
        if (is_overflow_failure(price, instrument.tick_size)) {
            return make_error(
                NormalizationErrorCode::TICK_CONVERSION_OVERFLOW,
                "Price '" + orig + "' divided by tick_size '" +
                    (instrument.tick_size_str.empty()
                        ? decimal_to_display(instrument.tick_size)
                        : instrument.tick_size_str) +
                    "' overflows int64_t price_ticks",
                orig,
                price,
                instrument.tick_size);
        }

        return make_error(
            NormalizationErrorCode::PRICE_OFF_TICK_GRID,
            "Price '" + orig + "' is not aligned to tick_size '" +
                (instrument.tick_size_str.empty()
                    ? decimal_to_display(instrument.tick_size)
                    : instrument.tick_size_str) +
                "' for instrument '" + instrument.instrument_id + "'",
            orig,
            price,
            instrument.tick_size);
    }

    PriceTickResult res;
    res.ok = true;
    res.price_ticks = ticks;
    res.normalized_price = price;
    res.tick_size = instrument.tick_size;
    res.original_value = orig;
    return res;
}

PriceTickResult PriceTickConverter::convert(
    const NormalizedPriceResult& normalized_price,
    const InstrumentReference& instrument,
    const PriceFieldConfig& config) {
    if (!normalized_price.ok) {
        PriceTickResult res;
        res.ok = false;
        res.normalized_price = normalized_price.value;
        res.tick_size = instrument.tick_size;
        res.original_value = normalized_price.original_value;
        res.error = normalized_price.error.has_value()
            ? normalized_price.error
            : NormalizationError{
                  NormalizationErrorCode::INVALID_PRICE,
                  "price",
                  "Price normalization failed prior to tick conversion",
                  normalized_price.original_value,
                  kComponent};
        res.warnings = normalized_price.warnings;
        return res;
    }

    PriceTickResult res = convert(
        normalized_price.value,
        instrument,
        config,
        normalized_price.original_value);
    res.warnings.insert(
        res.warnings.begin(),
        normalized_price.warnings.begin(),
        normalized_price.warnings.end());
    return res;
}

PriceTickResult PriceTickConverter::normalize_and_convert(
    std::string_view raw_price,
    const InstrumentReference& instrument,
    const PriceFieldConfig& config) {
    PriceFieldConfig effective_config = config;
    if (!instrument.require_positive_price) {
        effective_config.allow_negative_prices =
            config.allow_negative_prices;
    }
    const NormalizedPriceResult norm = PriceNormalizer::normalize(raw_price, effective_config);
    return convert(norm, instrument, effective_config);
}

PriceTickResult PriceTickConverter::normalize_and_convert(
    std::string_view raw_price,
    const InstrumentReference& instrument,
    const MappingProfile& profile) {
    return normalize_and_convert(raw_price, instrument, profile.price_config);
}

std::string PriceTickConverter::ticks_to_decimal_string(
    std::int64_t price_ticks,
    const validation::DecimalValue& tick_size) {
    if (price_ticks == 0 || tick_size.mantissa == 0) {
        if (tick_size.scale == 0) {
            return "0";
        }
        return "0." + std::string(tick_size.scale, '0');
    }

    const validation::i128_t product =
        static_cast<validation::i128_t>(price_ticks) *
        static_cast<validation::i128_t>(tick_size.mantissa);

    const bool neg = product < 0;
    __extension__ unsigned __int128 abs_prod = neg
        ? static_cast<unsigned __int128>(-product)
        : static_cast<unsigned __int128>(product);

    std::string digits;
    digits.reserve(40);
    while (abs_prod > 0) {
        const unsigned digit = static_cast<unsigned>(abs_prod % 10U);
        digits.push_back(static_cast<char>('0' + digit));
        abs_prod /= 10U;
    }
    std::reverse(digits.begin(), digits.end());

    if (tick_size.scale == 0) {
        return neg ? ("-" + digits) : digits;
    }

    if (digits.size() <= tick_size.scale) {
        digits.insert(0, static_cast<std::size_t>(tick_size.scale) + 1 - digits.size(), '0');
    }
    digits.insert(digits.size() - tick_size.scale, 1, '.');
    return neg ? ("-" + digits) : digits;
}

std::optional<std::string> PriceTickConverter::ticks_to_decimal_string(
    std::int64_t price_ticks,
    const InstrumentReference& instrument) {
    if (!instrument.has_valid_tick_size()) {
        return std::nullopt;
    }
    return ticks_to_decimal_string(price_ticks, instrument.tick_size);
}

} // namespace lob::ingestion::event_normalization
