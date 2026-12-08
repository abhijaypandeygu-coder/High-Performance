#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "ingestion/timestamps/preservation/timestamp_provenance.hpp"

namespace lob::ingestion::timestamps {

struct OriginalTimestamp {
    std::string raw_value;
    std::optional<std::int64_t> numeric_value;
    TimestampProvenance provenance;
    bool available{false};
};

} // namespace lob::ingestion::timestamps
