#include "replay/checkpointing/checkpoint_restorer.hpp"

#include <optional>
#include <utility>

namespace lob::replay::checkpointing {

namespace {

lob::ingestion::sources::SourceError make_error(
    std::string code,
    lob::ingestion::sources::ErrorCategory category,
    std::string message) {
    lob::ingestion::sources::SourceError err;
    err.code = std::move(code);
    err.category = category;
    err.severity = lob::ingestion::sources::ErrorSeverity::FatalSource;
    err.message = std::move(message);
    return err;
}

} // namespace

CheckpointRestorer::CheckpointRestorer(
    IBookSnapshotProvider* book_provider,
    IReplayStateProvider* state_provider,
    IReplayPositionProvider* position_provider,
    const ICheckpointSerializer* serializer,
    const ICheckpointValidator* validator)
    : book_provider_(book_provider),
      state_provider_(state_provider),
      position_provider_(position_provider),
      serializer_(serializer),
      validator_(validator) {}

lob::ingestion::sources::Result<PreparedRestore> CheckpointRestorer::prepare_restore(
    const CheckpointMetadata& metadata,
    const std::vector<std::uint8_t>& payload_bytes,
    const ReplayCompatibilityContext& context,
    bool strict_compatibility,
    const std::string& directory_path) const {
    if (!serializer_ || !validator_) {
        return lob::ingestion::sources::Result<PreparedRestore>::failure(make_error(
            "INVALID_CONFIG",
            lob::ingestion::sources::ErrorCategory::Configuration,
            "CheckpointRestorer missing serializer or validator"));
    }

    CheckpointValidationResult validation = validator_->validate_checkpoint(
        metadata, payload_bytes, context, strict_compatibility);
    if (!validation.is_valid) {
        std::string msg = validation.errors.empty()
            ? "Checkpoint validation failed"
            : validation.errors.front();
        return lob::ingestion::sources::Result<PreparedRestore>::failure(make_error(
            "VALIDATION_FAILED",
            lob::ingestion::sources::ErrorCategory::Schema,
            std::move(msg)));
    }

    auto state_res = serializer_->deserialize_state(payload_bytes);
    if (!state_res.ok()) {
        return lob::ingestion::sources::Result<PreparedRestore>::failure(state_res.error());
    }

    PreparedRestore prepared;
    prepared.metadata = metadata;
    prepared.state = std::move(state_res.value());
    prepared.validation = std::move(validation);
    prepared.directory_path = directory_path;
    return lob::ingestion::sources::Result<PreparedRestore>::success(std::move(prepared));
}

lob::ingestion::sources::Result<RestoreResult> CheckpointRestorer::commit_restore(
    const PreparedRestore& prepared) {
    if (!book_provider_ || !state_provider_ || !position_provider_) {
        return lob::ingestion::sources::Result<RestoreResult>::failure(make_error(
            "INVALID_CONFIG",
            lob::ingestion::sources::ErrorCategory::Configuration,
            "CheckpointRestorer missing state providers"));
    }

    // Capture pre-restore snapshots for rollback safety.
    auto prev_book = book_provider_->capture_book_snapshot();
    auto prev_clock = state_provider_->capture_clock_snapshot();
    auto prev_pos = position_provider_->capture_position_snapshot();

    auto rollback = [&]() {
        if (prev_book.ok()) {
            (void)book_provider_->restore_book_snapshot(prev_book.value());
        }
        if (prev_clock.ok()) {
            (void)state_provider_->restore_clock_snapshot(prev_clock.value());
        }
        if (prev_pos.ok()) {
            (void)position_provider_->restore_position_snapshot(prev_pos.value());
        }
    };

    auto book_res = book_provider_->restore_book_snapshot(prepared.state.book);
    if (!book_res.ok()) {
        return lob::ingestion::sources::Result<RestoreResult>::failure(book_res.error());
    }

    auto clock_res = state_provider_->restore_clock_snapshot(prepared.state.clock);
    if (!clock_res.ok()) {
        rollback();
        return lob::ingestion::sources::Result<RestoreResult>::failure(clock_res.error());
    }

    auto pos_res = position_provider_->restore_position_snapshot(prepared.state.position);
    if (!pos_res.ok()) {
        rollback();
        return lob::ingestion::sources::Result<RestoreResult>::failure(pos_res.error());
    }

    RestoreResult result;
    result.restored = true;
    result.info.checkpoint_id = prepared.metadata.checkpoint_id;
    result.info.directory_path = prepared.directory_path;
    result.info.format_version = prepared.metadata.format_version;
    result.info.completion_status = prepared.metadata.creation_status;
    result.info.sequence_number = prepared.metadata.sequence_number;
    result.info.last_processed_ordinal = prepared.metadata.last_processed_ordinal;
    result.info.simulation_timestamp_ns = prepared.metadata.simulation_timestamp_ns;
    result.info.payload_size_bytes = prepared.metadata.payload_size_bytes;
    result.info.dataset_id = prepared.metadata.dataset_id;
    result.validation = prepared.validation;
    result.resume_from_ordinal = prepared.state.position.next_selected_cursor;
    result.restored_simulation_timestamp_ns = prepared.state.clock.simulation_timestamp_ns;
    return lob::ingestion::sources::Result<RestoreResult>::success(std::move(result));
}

lob::ingestion::sources::Result<RestoreResult> CheckpointRestorer::restore(
    const CheckpointMetadata& metadata,
    const std::vector<std::uint8_t>& payload_bytes,
    const ReplayCompatibilityContext& context,
    bool strict_compatibility,
    const std::string& directory_path) {
    auto prepared = prepare_restore(
        metadata, payload_bytes, context, strict_compatibility, directory_path);
    if (!prepared.ok()) {
        return lob::ingestion::sources::Result<RestoreResult>::failure(prepared.error());
    }
    return commit_restore(prepared.value());
}

} // namespace lob::replay::checkpointing
