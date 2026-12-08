#pragma once

#include <cstdint>
#include <string>

#include "ingestion/sequence_integrity/sequence_config.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"
#include "ingestion/sources/common/raw_market_record.hpp"

namespace lob::ingestion::sequence_integrity {

class SequenceParser {
public:
    SequenceParser() = default;

    [[nodiscard]] ParsedSequence parse_uint32(
        std::uint32_t value,
        const std::string& source_field = "source_sequence") const;

    [[nodiscard]] ParsedSequence parse_value(
        std::uint64_t value,
        SequenceNumericType numeric_type = SequenceNumericType::Uint64,
        const std::string& source_field = "source_sequence") const;

    [[nodiscard]] ParsedSequence parse_string(
        const std::string& raw,
        SequenceNumericType numeric_type = SequenceNumericType::Uint64,
        const std::string& source_field = "") const;

    [[nodiscard]] ParsedSequence parse_record(
        const sources::RawMarketRecord& record,
        const SequencePolicy& policy) const;

    [[nodiscard]] ParsedSequence make_synthetic(
        std::uint64_t value,
        SequenceNumericType numeric_type = SequenceNumericType::Uint64) const;
};

} // namespace lob::ingestion::sequence_integrity
