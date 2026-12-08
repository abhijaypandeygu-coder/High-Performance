#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/checkpointing/checkpoint_interfaces.hpp"
#include "replay/checkpointing/checkpoint_metadata.hpp"
#include "replay/checkpointing/checkpoint_restorer.hpp"
#include "replay/checkpointing/checkpoint_scheduler.hpp"
#include "replay/checkpointing/checkpoint_serializer.hpp"
#include "replay/checkpointing/checkpoint_storage.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"
#include "replay/checkpointing/checkpoint_validator.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace lob::replay::checkpointing {

class CheckpointManager final : public ICheckpointManager {
public:
    CheckpointManager(
        CheckpointConfig config,
        std::string run_id,
        ReplayCompatibilityContext compat_context,
        IBookSnapshotProvider* book_provider,
        IReplayStateProvider* state_provider,
        IReplayPositionProvider* position_provider);

    [[nodiscard]] lob::ingestion::sources::Result<CheckpointResult> create_checkpoint(
        const CheckpointRequest& request) override;

    [[nodiscard]] lob::ingestion::sources::Result<RestoreResult> restore_checkpoint(
        const std::string& checkpoint_id,
        const ReplayCompatibilityContext& context) override;

    [[nodiscard]] lob::ingestion::sources::Result<std::vector<CheckpointInfo>> list_checkpoints() const override;

    [[nodiscard]] lob::ingestion::sources::Result<std::optional<CheckpointInfo>> latest_checkpoint() const override;

    [[nodiscard]] CheckpointValidationResult validate_checkpoint(
        const std::string& checkpoint_id,
        const ReplayCompatibilityContext& context) const;

    [[nodiscard]] CheckpointScheduler& scheduler() noexcept { return scheduler_; }
    [[nodiscard]] const CheckpointScheduler& scheduler() const noexcept { return scheduler_; }

    [[nodiscard]] CheckpointFailurePolicy failure_policy() const noexcept {
        return config_.failure_policy;
    }

    [[nodiscard]] const std::vector<std::string>& failure_log() const noexcept {
        return failure_log_;
    }

    [[nodiscard]] bool should_pause_replay() const noexcept { return pause_requested_; }
    [[nodiscard]] bool should_stop_replay() const noexcept { return stop_requested_; }
    void clear_failure_flags() noexcept {
        pause_requested_ = false;
        stop_requested_ = false;
    }

private:
    CheckpointConfig config_;
    std::string run_id_;
    ReplayCompatibilityContext compat_context_;
    IBookSnapshotProvider* book_provider_;
    IReplayStateProvider* state_provider_;
    IReplayPositionProvider* position_provider_;

    CheckpointStorage storage_;
    BinaryCheckpointSerializer serializer_;
    CheckpointValidator validator_;
    CheckpointScheduler scheduler_;
    std::uint64_t next_sequence_number_{1};

    mutable std::vector<std::string> failure_log_;
    mutable bool pause_requested_{false};
    mutable bool stop_requested_{false};

    void record_failure(const std::string& message) const;
    [[nodiscard]] lob::ingestion::sources::Result<std::string> resolve_checkpoint_dir(
        const std::string& checkpoint_id) const;
};

} // namespace lob::replay::checkpointing
