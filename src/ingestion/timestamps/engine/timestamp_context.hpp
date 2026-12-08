#pragma once

#include <string>

#include "ingestion/timestamps/config/timestamp_config.hpp"
#include "ingestion/timestamps/validation/timestamp_consistency_validator.hpp"

namespace lob::ingestion::timestamps {

struct TimestampContext {
    const TimestampNormalizationConfig& config;
    std::string run_id{"default_run"};
    std::string capture_component{"M01.03"};
    TimestampRegressionTracker* regression_tracker{nullptr};
};

} // namespace lob::ingestion::timestamps
