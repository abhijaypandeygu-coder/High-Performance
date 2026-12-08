#pragma once

#include <string>
#include <vector>

namespace lob::ingestion::timestamps {

struct TimestampTransformationStage {
    std::string stage;
    std::string value;
    std::string unit;
    std::string timezone;
    std::string note;
};

struct TimestampTransformationHistory {
    std::string config_version{"1.0"};
    std::string run_id{"default_run"};
    std::vector<TimestampTransformationStage> stages;
};

} // namespace lob::ingestion::timestamps
