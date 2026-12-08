#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>

#include "ingestion/timestamps/config/timestamp_config.hpp"
#include "ingestion/timestamps/engine/timestamp_result.hpp"

namespace lob::ingestion::timestamps {

struct TimestampRegressionTracker {
    std::unordered_map<std::string, std::int64_t> last_exchange_ns;
    std::unordered_map<std::string, std::int64_t> last_receive_ns;
};

class TimestampConsistencyValidator {
public:
    static void validate(NormalizedTimestampSet& ts_set,
                         const ConsistencyConfig& config,
                         std::int64_t current_wall_ns,
                         TimestampRegressionTracker* regression_tracker = nullptr);
};

} // namespace lob::ingestion::timestamps
