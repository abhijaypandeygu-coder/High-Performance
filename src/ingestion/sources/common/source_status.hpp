#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::sources {

enum class SourceState {
    Uninitialized,
    Configured,
    Initialized,
    Active,
    Paused,
    Drained,
    Closed,
    Failed
};

inline std::string to_string(SourceState state) {
    switch (state) {
        case SourceState::Uninitialized: return "Uninitialized";
        case SourceState::Configured: return "Configured";
        case SourceState::Initialized: return "Initialized";
        case SourceState::Active: return "Active";
        case SourceState::Paused: return "Paused";
        case SourceState::Drained: return "Drained";
        case SourceState::Closed: return "Closed";
        case SourceState::Failed: return "Failed";
    }
    return "Unknown";
}

struct SourceStatus {
    std::string source_id;
    SourceState state{SourceState::Uninitialized};
    std::string status_message;
    std::optional<SourceError> last_error;
    std::uint64_t records_read{0};
    std::uint64_t batches_read{0};
    bool has_more{false};
};

} // namespace lob::ingestion::sources
