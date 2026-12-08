#include "ingestion/timestamps/conversion/timestamp_unit_converter.hpp"

#include <limits>

namespace lob::ingestion::timestamps {

namespace {

TimestampUnit infer_unit_by_magnitude(std::int64_t abs_val) {
    if (abs_val >= 100000000000000000LL) return TimestampUnit::Nanoseconds;   // >= 1e17
    if (abs_val >= 100000000000000LL) return TimestampUnit::Microseconds;     // >= 1e14
    if (abs_val >= 100000000000LL) return TimestampUnit::Milliseconds;        // >= 1e11
    return TimestampUnit::Seconds;
}

} // namespace

UnitConversionResult TimestampUnitConverter::to_nanoseconds(
    std::int64_t value,
    TimestampUnit unit,
    bool allow_negative_epoch,
    bool allow_unit_inference) {
    UnitConversionResult res;

    if (value < 0 && !allow_negative_epoch) {
        res.error = UnitConversionError::NegativeEpochDisallowed;
        res.message = "Negative epoch timestamp is disallowed by policy: " + std::to_string(value);
        return res;
    }

    TimestampUnit effective_unit = unit;
    if (effective_unit == TimestampUnit::Unknown) {
        if (!allow_unit_inference) {
            res.error = UnitConversionError::UnknownUnit;
            res.message = "Timestamp unit is unknown and unit inference is disabled";
            return res;
        }
        const std::int64_t abs_v = value < 0 ? (value == std::numeric_limits<std::int64_t>::min()
            ? std::numeric_limits<std::int64_t>::max() : -value) : value;
        effective_unit = infer_unit_by_magnitude(abs_v);
        res.unit_inferred = true;
    }

    std::int64_t multiplier = 1;
    switch (effective_unit) {
        case TimestampUnit::Seconds: multiplier = 1000000000LL; break;
        case TimestampUnit::Milliseconds: multiplier = 1000000LL; break;
        case TimestampUnit::Microseconds: multiplier = 1000LL; break;
        case TimestampUnit::Nanoseconds: multiplier = 1LL; break;
        case TimestampUnit::Unknown:
            res.error = UnitConversionError::UnknownUnit;
            res.message = "Unsupported timestamp unit";
            return res;
    }

    constexpr std::int64_t kMax = std::numeric_limits<std::int64_t>::max();
    constexpr std::int64_t kMin = std::numeric_limits<std::int64_t>::min();
    if (multiplier > 1 && (value > kMax / multiplier || value < kMin / multiplier)) {
        res.error = UnitConversionError::Overflow;
        res.used_unit = effective_unit;
        res.message = "Integer overflow converting timestamp " + std::to_string(value) +
            " from " + to_string(effective_unit) + " to nanoseconds";
        return res;
    }

    res.ok = true;
    res.epoch_nanoseconds = value * multiplier;
    res.used_unit = effective_unit;
    return res;
}

} // namespace lob::ingestion::timestamps
