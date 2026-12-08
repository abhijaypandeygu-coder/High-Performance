#pragma once

#include "replay/checkpointing/checkpoint_types.hpp"
#include "replay/clock/replay_clock_state.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace lob::replay::checkpointing {

struct CheckpointMetadata {
    std::string checkpoint_id;
    std::uint32_t format_version{1};
    CheckpointCompletionStatus creation_status{CheckpointCompletionStatus::InProgress};
    std::int64_t creation_wall_ns{0};
    std::uint64_t sequence_number{0};

    std::string dataset_id;
    std::string dataset_fingerprint;
    std::vector<std::string> source_ids;
    std::vector<std::string> instrument_ids;

    std::string replay_run_id;
    std::string replay_config_fingerprint;
    std::string ordering_policy_id;
    std::string ordering_config_fingerprint;
    std::string window_config_fingerprint;

    std::uint64_t last_processed_ordinal{0};
    std::uint64_t next_event_ordinal{0};
    std::uint64_t total_events_processed{0};
    std::int64_t simulation_timestamp_ns{0};
    lob::replay::clock::ReplayClockState replay_state{lob::replay::clock::ReplayClockState::Initialized};

    std::uint32_t book_schema_version{1};
    std::uint64_t book_state_version{0};
    std::uint64_t bid_levels{0};
    std::uint64_t ask_levels{0};
    std::uint64_t resting_orders{0};

    std::uint64_t payload_size_bytes{0};
    std::string payload_sha256;
    std::string metadata_sha256;
};

} // namespace lob::replay::checkpointing
