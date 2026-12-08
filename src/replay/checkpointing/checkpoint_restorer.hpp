#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/checkpointing/checkpoint_interfaces.hpp"
#include "replay/checkpointing/checkpoint_metadata.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <string>
#include <vector>

namespace lob::replay::checkpointing {

struct PreparedRestore {
    CheckpointMetadata metadata;
    CheckpointState state;
    CheckpointValidationResult validation;
    std::string directory_path;
};

class CheckpointRestorer {
public:
    CheckpointRestorer(
        IBookSnapshotProvider* book_provider,
        IReplayStateProvider* state_provider,
        IReplayPositionProvider* position_provider,
        const ICheckpointSerializer* serializer,
        const ICheckpointValidator* validator);

    [[nodiscard]] lob::ingestion::sources::Result<PreparedRestore> prepare_restore(
        const CheckpointMetadata& metadata,
        const std::vector<std::uint8_t>& payload_bytes,
        const ReplayCompatibilityContext& context,
        bool strict_compatibility,
        const std::string& directory_path = {}) const;

    [[nodiscard]] lob::ingestion::sources::Result<RestoreResult> commit_restore(
        const PreparedRestore& prepared);

    [[nodiscard]] lob::ingestion::sources::Result<RestoreResult> restore(
        const CheckpointMetadata& metadata,
        const std::vector<std::uint8_t>& payload_bytes,
        const ReplayCompatibilityContext& context,
        bool strict_compatibility,
        const std::string& directory_path = {});

private:
    IBookSnapshotProvider* book_provider_;
    IReplayStateProvider* state_provider_;
    IReplayPositionProvider* position_provider_;
    const ICheckpointSerializer* serializer_;
    const ICheckpointValidator* validator_;
};

} // namespace lob::replay::checkpointing
