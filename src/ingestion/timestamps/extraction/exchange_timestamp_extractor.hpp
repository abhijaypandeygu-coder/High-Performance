#pragma once

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/timestamps/config/timestamp_config.hpp"
#include "ingestion/timestamps/preservation/original_timestamp.hpp"

namespace lob::ingestion::timestamps {

class ExchangeTimestampExtractor {
public:
    [[nodiscard]] static OriginalTimestamp extract(const sources::RawMarketRecord& record,
                                                   const TimestampFieldConfig& config);
};

} // namespace lob::ingestion::timestamps
