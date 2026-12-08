#include "replay/checkpointing/checkpoint_manager.hpp"

#include "replay/checkpointing/checkpoint_integrity.hpp"

#include <chrono>
#include <filesystem>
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

CheckpointManager::CheckpointManager(
    CheckpointConfig config,
    std::string run_id,
    ReplayCompatibilityContext compat_context,
    IBookSnapshotProvider* book_provider,
    IReplayStateProvider* state_provider,
    IReplayPositionProvider* position_provider)
    : config_(std::move(config)),
      run_id_(std::move(run_id)),
      compat_context_(std::move(compat_context)),
      book_provider_(book_provider),
      state_provider_(state_provider),
      position_provider_(position_provider),
      storage_(config_.checkpoint_dir),
      scheduler_(config_) {}

void CheckpointManager::record_failure(const std::string& message) const {
    failure_log_.push_back(message);
    switch (config_.failure_policy) {
        case CheckpointFailurePolicy::ContinueAndLog:
            break;
        case CheckpointFailurePolicy::PauseAndReport:
            pause_requested_ = true;
            break;
        case CheckpointFailurePolicy::StopReplay:
            stop_requested_ = true;
            break;
    }
}

lob::ingestion::sources::Result<std::string> CheckpointManager::resolve_checkpoint_dir(
    const std::string& checkpoint_id) const {
    auto list_res = storage_.list_checkpoints(run_id_);
    if (!list_res.ok()) {
        return lob::ingestion::sources::Result<std::string>::failure(list_res.error());
    }
    for (const auto& info : list_res.value()) {
        if (info.checkpoint_id == checkpoint_id) {
            return lob::ingestion::sources::Result<std::string>::success(info.directory_path);
        }
    }
    // Also allow passing a direct directory path.
    if (std::filesystem::exists(checkpoint_id) && std::filesystem::is_directory(checkpoint_id)) {
        return lob::ingestion::sources::Result<std::string>::success(checkpoint_id);
    }
    return lob::ingestion::sources::Result<std::string>::failure(make_error(
        "CHECKPOINT_NOT_FOUND",
        lob::ingestion::sources::ErrorCategory::FileAccess,
        "Checkpoint not found: " + checkpoint_id));
}

lob::ingestion::sources::Result<CheckpointResult> CheckpointManager::create_checkpoint(
    const CheckpointRequest& request) {
    if (!config_.enabled && !request.force) {
        CheckpointResult res;
        res.created = false;
        res.error_message = "Checkpointing is disabled";
        return lob::ingestion::sources::Result<CheckpointResult>::success(std::move(res));
    }

    if (!book_provider_ || !state_provider_ || !position_provider_) {
        const std::string msg = "CheckpointManager missing state providers";
        record_failure(msg);
        return lob::ingestion::sources::Result<CheckpointResult>::failure(make_error(
            "INVALID_CONFIG",
            lob::ingestion::sources::ErrorCategory::Configuration,
            msg));
    }

    auto book_res = book_provider_->capture_book_snapshot();
    if (!book_res.ok()) {
        record_failure(book_res.error().message);
        return lob::ingestion::sources::Result<CheckpointResult>::failure(book_res.error());
    }
    auto clock_res = state_provider_->capture_clock_snapshot();
    if (!clock_res.ok()) {
        record_failure(clock_res.error().message);
        return lob::ingestion::sources::Result<CheckpointResult>::failure(clock_res.error());
    }
    auto pos_res = position_provider_->capture_position_snapshot();
    if (!pos_res.ok()) {
        record_failure(pos_res.error().message);
        return lob::ingestion::sources::Result<CheckpointResult>::failure(pos_res.error());
    }

    CheckpointState state;
    state.book = std::move(book_res.value());
    state.clock = clock_res.value();
    state.position = std::move(pos_res.value());

    auto bytes_res = serializer_.serialize_state(state);
    if (!bytes_res.ok()) {
        record_failure(bytes_res.error().message);
        return lob::ingestion::sources::Result<CheckpointResult>::failure(bytes_res.error());
    }
    const auto& payload_bytes = bytes_res.value();

    const std::uint64_t seq = next_sequence_number_++;
    CheckpointMetadata metadata;
    metadata.checkpoint_id = request.custom_checkpoint_id.has_value()
        ? *request.custom_checkpoint_id
        : ("ckpt_" + std::to_string(seq));
    metadata.format_version = BinaryCheckpointSerializer::kFormatVersion;
    metadata.creation_status = CheckpointCompletionStatus::Complete;
    metadata.creation_wall_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    metadata.sequence_number = seq;

    metadata.dataset_id = compat_context_.dataset_id;
    metadata.dataset_fingerprint = compat_context_.dataset_fingerprint;
    metadata.replay_run_id = run_id_;
    metadata.replay_config_fingerprint = compat_context_.replay_config_fingerprint;
    metadata.ordering_policy_id = compat_context_.ordering_policy_id;
    metadata.ordering_config_fingerprint = compat_context_.ordering_config_fingerprint;
    metadata.window_config_fingerprint = compat_context_.window_config_fingerprint;

    metadata.last_processed_ordinal = state.position.last_processed_ordinal;
    metadata.next_event_ordinal = state.position.next_selected_cursor;
    metadata.total_events_processed = state.position.processed_event_count;
    metadata.simulation_timestamp_ns = state.clock.simulation_timestamp_ns;
    metadata.replay_state = state.clock.state;

    metadata.book_schema_version = state.book.schema_version;
    for (const auto& inst : state.book.instruments) {
        metadata.instrument_ids.push_back(inst.instrument_id);
        metadata.bid_levels += inst.bids.size();
        metadata.ask_levels += inst.asks.size();
        for (const auto& lvl : inst.bids) {
            metadata.resting_orders += lvl.orders.size();
        }
        for (const auto& lvl : inst.asks) {
            metadata.resting_orders += lvl.orders.size();
        }
    }

    metadata.payload_size_bytes = payload_bytes.size();
    metadata.payload_sha256 = CheckpointIntegrity::compute_sha256(payload_bytes);

    auto save_res = storage_.save_checkpoint(
        run_id_, metadata, payload_bytes, config_.max_retained_checkpoints);
    if (!save_res.ok()) {
        record_failure(save_res.error().message);
        return lob::ingestion::sources::Result<CheckpointResult>::failure(save_res.error());
    }

    if (config_.verify_on_write) {
        auto val = validator_.validate_checkpoint_directory(
            save_res.value().directory_path, compat_context_, config_.strict_compatibility);
        if (!val.is_valid) {
            const std::string msg = val.errors.empty()
                ? "Post-write checkpoint verification failed"
                : val.errors.front();
            record_failure(msg);
            return lob::ingestion::sources::Result<CheckpointResult>::failure(make_error(
                "VALIDATION_FAILED",
                lob::ingestion::sources::ErrorCategory::Schema,
                msg));
        }
    }

    scheduler_.mark_checkpoint_taken(
        state.position.last_processed_ordinal,
        state.clock.simulation_timestamp_ns);

    CheckpointResult result;
    result.created = true;
    result.info = std::move(save_res.value());
    return lob::ingestion::sources::Result<CheckpointResult>::success(std::move(result));
}

CheckpointValidationResult CheckpointManager::validate_checkpoint(
    const std::string& checkpoint_id,
    const ReplayCompatibilityContext& context) const {
    auto dir_res = resolve_checkpoint_dir(checkpoint_id);
    if (!dir_res.ok()) {
        CheckpointValidationResult res;
        res.status = CheckpointValidationStatus::Invalid;
        res.is_valid = false;
        res.errors.push_back(dir_res.error().message);
        return res;
    }
    return validator_.validate_checkpoint_directory(
        dir_res.value(), context, config_.strict_compatibility);
}

lob::ingestion::sources::Result<RestoreResult> CheckpointManager::restore_checkpoint(
    const std::string& checkpoint_id,
    const ReplayCompatibilityContext& context) {
    auto dir_res = resolve_checkpoint_dir(checkpoint_id);
    if (!dir_res.ok()) {
        record_failure(dir_res.error().message);
        return lob::ingestion::sources::Result<RestoreResult>::failure(dir_res.error());
    }

    auto loaded_res = storage_.load_checkpoint(dir_res.value());
    if (!loaded_res.ok()) {
        record_failure(loaded_res.error().message);
        return lob::ingestion::sources::Result<RestoreResult>::failure(loaded_res.error());
    }

    CheckpointRestorer restorer(
        book_provider_,
        state_provider_,
        position_provider_,
        &serializer_,
        &validator_);

    auto restore_res = restorer.restore(
        loaded_res.value().metadata,
        loaded_res.value().payload_bytes,
        context,
        config_.strict_compatibility,
        dir_res.value());
    if (!restore_res.ok()) {
        record_failure(restore_res.error().message);
        return lob::ingestion::sources::Result<RestoreResult>::failure(restore_res.error());
    }

    return lob::ingestion::sources::Result<RestoreResult>::success(std::move(restore_res.value()));
}

lob::ingestion::sources::Result<std::vector<CheckpointInfo>> CheckpointManager::list_checkpoints() const {
    return storage_.list_checkpoints(run_id_);
}

lob::ingestion::sources::Result<std::optional<CheckpointInfo>> CheckpointManager::latest_checkpoint() const {
    auto list_res = storage_.list_checkpoints(run_id_);
    if (!list_res.ok()) {
        return lob::ingestion::sources::Result<std::optional<CheckpointInfo>>::failure(list_res.error());
    }
    if (list_res.value().empty()) {
        return lob::ingestion::sources::Result<std::optional<CheckpointInfo>>::success(std::nullopt);
    }
    return lob::ingestion::sources::Result<std::optional<CheckpointInfo>>::success(list_res.value().back());
}

} // namespace lob::replay::checkpointing
