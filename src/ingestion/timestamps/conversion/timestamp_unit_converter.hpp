#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "ingestion/timestamps/preservation/timestamp_provenance.hpp"

namespace lob::ingestion::timestamps {

enum class UnitConversionError {
    None,
    UnknownUnit,
    Overflow,
    NegativeEpochDisallowed
};

struct UnitConversionResult {
    bool ok{false};
    std::int64_t epoch_nanoseconds{0};
    TimestampUnit used_unit{TimestampUnit::Unknown};
    bool unit_inferred{false};
    UnitConversionError error{UnitConversionError::None};
    std::string message;
};

class TimestampUnitConverter {
public:
    [[nodiscard]] static UnitConversionResult to_nanoseconds(
        std::int64_t value,
        TimestampUnit unit,
        bool allow_negative_epoch = false,
        bool allow_unit_inference = false);
};

} // namespace lob::ingestion::timestamps
