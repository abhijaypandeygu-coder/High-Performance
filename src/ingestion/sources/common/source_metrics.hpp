#pragma once

#include <cstdint>
#include <string>

#include "ingestion/sources/common/source_status.hpp"

namespace lob::ingestion::sources {

struct SourceMetrics {
    std::string source_id;
    std::uint64_t total_records_read{0};
    std::uint64_t total_batches_read{0};
    std::uint64_t total_bytes_read{0};
    std::uint64_t malformed_records{0};
    std::uint64_t source_errors{0};
    std::uint64_t reconnection_attempts{0};
    std::uint64_t provider_request_count{0};
    std::uint64_t provider_rate_limit_events{0};
    std::uint64_t unknown_instrument_count{0};
    double total_read_time_ms{0.0};
    double max_batch_latency_ms{0.0};
    double initialization_duration_ms{0.0};
    SourceState completion_status{SourceState::Uninitialized};

    [[nodiscard]] double records_per_second() const noexcept {
        if (total_read_time_ms <= 0.0) {
            return 0.0;
        }
        return static_cast<double>(total_records_read) / (total_read_time_ms / 1000.0);
    }

    [[nodiscard]] double average_batch_latency_ms() const noexcept {
        if (total_batches_read == 0) {
            return 0.0;
        }
        return total_read_time_ms / static_cast<double>(total_batches_read);
    }
};

} // namespace lob::ingestion::sources
