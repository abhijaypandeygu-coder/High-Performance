#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/checkpointing/checkpoint_metadata.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace lob::replay::checkpointing {

class IBookSnapshotProvider {
public:
    virtual ~IBookSnapshotProvider() = default;

    [[nodiscard]] virtual lob::ingestion::sources::Result<BookSnapshot> capture_book_snapshot() const = 0;
    [[nodiscard]] virtual lob::ingestion::sources::Result<bool> restore_book_snapshot(const BookSnapshot& snapshot) = 0;
};

class IReplayStateProvider {
public:
    virtual ~IReplayStateProvider() = default;

    [[nodiscard]] virtual lob::ingestion::sources::Result<ReplayClockSnapshot> capture_clock_snapshot() const = 0;
    [[nodiscard]] virtual lob::ingestion::sources::Result<bool> restore_clock_snapshot(const ReplayClockSnapshot& snapshot) = 0;
};

class IReplayPositionProvider {
public:
    virtual ~IReplayPositionProvider() = default;

    [[nodiscard]] virtual lob::ingestion::sources::Result<ReplayPositionSnapshot> capture_position_snapshot() const = 0;
    [[nodiscard]] virtual lob::ingestion::sources::Result<bool> restore_position_snapshot(const ReplayPositionSnapshot& snapshot) = 0;
};

class ICheckpointSerializer {
public:
    virtual ~ICheckpointSerializer() = default;

    [[nodiscard]] virtual lob::ingestion::sources::Result<std::vector<std::uint8_t>> serialize_state(
        const CheckpointState& state) const = 0;

    [[nodiscard]] virtual lob::ingestion::sources::Result<CheckpointState> deserialize_state(
        const std::vector<std::uint8_t>& bytes) const = 0;
};

class ICheckpointValidator {
public:
    virtual ~ICheckpointValidator() = default;

    [[nodiscard]] virtual CheckpointValidationResult validate_checkpoint(
        const CheckpointMetadata& metadata,
        const std::vector<std::uint8_t>& payload_bytes,
        const ReplayCompatibilityContext& context,
        bool strict_compatibility) const = 0;
};

class ICheckpointManager {
public:
    virtual ~ICheckpointManager() = default;

    [[nodiscard]] virtual lob::ingestion::sources::Result<CheckpointResult> create_checkpoint(
        const CheckpointRequest& request) = 0;

    [[nodiscard]] virtual lob::ingestion::sources::Result<RestoreResult> restore_checkpoint(
        const std::string& checkpoint_id,
        const ReplayCompatibilityContext& context) = 0;

    [[nodiscard]] virtual lob::ingestion::sources::Result<std::vector<CheckpointInfo>> list_checkpoints() const = 0;

    [[nodiscard]] virtual lob::ingestion::sources::Result<std::optional<CheckpointInfo>> latest_checkpoint() const = 0;
};

class InMemoryBookAdapter final : public IBookSnapshotProvider {
public:
    InMemoryBookAdapter() = default;
    explicit InMemoryBookAdapter(BookSnapshot initial_snapshot)
        : snapshot_(std::move(initial_snapshot)) {}

    [[nodiscard]] lob::ingestion::sources::Result<BookSnapshot> capture_book_snapshot() const override {
        return lob::ingestion::sources::Result<BookSnapshot>::success(snapshot_);
    }

    [[nodiscard]] lob::ingestion::sources::Result<bool> restore_book_snapshot(const BookSnapshot& snapshot) override {
        snapshot_ = snapshot;
        return lob::ingestion::sources::Result<bool>::success(true);
    }

    [[nodiscard]] const BookSnapshot& current_snapshot() const noexcept {
        return snapshot_;
    }

    void set_snapshot(BookSnapshot snapshot) {
        snapshot_ = std::move(snapshot);
    }

private:
    BookSnapshot snapshot_;
};

} // namespace lob::replay::checkpointing
