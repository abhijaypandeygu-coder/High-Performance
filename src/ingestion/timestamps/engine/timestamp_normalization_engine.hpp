#pragma once

#include <span>
#include <vector>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/timestamps/conversion/timezone_converter.hpp"
#include "ingestion/timestamps/engine/timestamp_context.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::timestamps {

class TimestampNormalizationEngine {
public:
    TimestampNormalizationEngine() = default;

    [[nodiscard]] NormalizedTimestampSet normalize(const sources::RawMarketRecord& record,
                                                   const TimestampContext& context,
                                                   std::uint64_t record_index = 0) const;

    [[nodiscard]] std::vector<NormalizedTimestampSet> normalize_batch(
        std::span<const sources::RawMarketRecord> records,
        const TimestampContext& context,
        std::uint64_t starting_index = 0) const;

private:
    TimezoneConverter tz_converter_;
};

} // namespace lob::ingestion::timestamps
