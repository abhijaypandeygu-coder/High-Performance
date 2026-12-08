#include "replay/checkpointing/checkpoint_validator.hpp"

#include "replay/checkpointing/checkpoint_integrity.hpp"
#include "replay/checkpointing/checkpoint_serializer.hpp"
#include "replay/checkpointing/checkpoint_storage.hpp"

#include <filesystem>
#include <unordered_set>

namespace lob::replay::checkpointing {

namespace {

void add_compat_issue(
    CheckpointValidationResult& result,
    bool strict,
    const std::string& message) {
    if (strict) {
        result.errors.push_back(message);
        result.status = CheckpointValidationStatus::Incompatible;
        result.is_valid = false;
    } else {
        result.warnings.push_back(message);
        if (result.status == CheckpointValidationStatus::Valid) {
            result.status = CheckpointValidationStatus::ValidWithWarnings;
        }
    }
}

} // namespace

CheckpointValidationResult CheckpointValidator::validate_checkpoint(
    const CheckpointMetadata& metadata,
    const std::vector<std::uint8_t>& payload_bytes,
    const ReplayCompatibilityContext& context,
    bool strict_compatibility) const {
    CheckpointValidationResult result;

    if (metadata.format_version != kSupportedFormatVersion) {
        result.status = CheckpointValidationStatus::UnsupportedVersion;
        result.is_valid = false;
        result.errors.push_back(
            "Unsupported checkpoint format version: " + std::to_string(metadata.format_version));
        return result;
    }

    if (metadata.creation_status != CheckpointCompletionStatus::Complete) {
        result.status = CheckpointValidationStatus::Incomplete;
        result.is_valid = false;
        result.errors.push_back(
            "Checkpoint completion status is not Complete: " + to_string(metadata.creation_status));
        return result;
    }

    if (metadata.payload_size_bytes != payload_bytes.size()) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Payload size mismatch against metadata");
        return result;
    }

    if (!metadata.payload_sha256.empty() &&
        !CheckpointIntegrity::verify_sha256(payload_bytes, metadata.payload_sha256)) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Payload SHA-256 checksum mismatch");
        return result;
    }

    if (!context.dataset_id.empty() && metadata.dataset_id != context.dataset_id) {
        add_compat_issue(result, strict_compatibility,
                         "Dataset ID mismatch: expected '" + context.dataset_id +
                             "', got '" + metadata.dataset_id + "'");
    }
    if (!context.dataset_fingerprint.empty() &&
        metadata.dataset_fingerprint != context.dataset_fingerprint) {
        add_compat_issue(result, strict_compatibility, "Dataset fingerprint mismatch");
    }
    if (!context.replay_config_fingerprint.empty() &&
        metadata.replay_config_fingerprint != context.replay_config_fingerprint) {
        add_compat_issue(result, strict_compatibility, "Replay config fingerprint mismatch");
    }
    if (!context.ordering_policy_id.empty() &&
        metadata.ordering_policy_id != context.ordering_policy_id) {
        add_compat_issue(result, strict_compatibility, "Ordering policy ID mismatch");
    }
    if (!context.ordering_config_fingerprint.empty() &&
        metadata.ordering_config_fingerprint != context.ordering_config_fingerprint) {
        add_compat_issue(result, strict_compatibility, "Ordering config fingerprint mismatch");
    }
    if (!context.window_config_fingerprint.empty() &&
        metadata.window_config_fingerprint != context.window_config_fingerprint) {
        add_compat_issue(result, strict_compatibility, "Window config fingerprint mismatch");
    }
    if (context.book_schema_version != 0 &&
        metadata.book_schema_version != context.book_schema_version) {
        add_compat_issue(result, strict_compatibility, "Book schema version mismatch");
    }

    if (!result.is_valid) {
        return result;
    }

    BinaryCheckpointSerializer serializer;
    auto state_res = serializer.deserialize_state(payload_bytes);
    if (!state_res.ok()) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Failed to deserialize checkpoint state: " + state_res.error().message);
        return result;
    }

    auto struct_res = validate_state_structure(metadata, state_res.value());
    if (!struct_res.is_valid) {
        return struct_res;
    }

    for (const auto& w : struct_res.warnings) {
        result.warnings.push_back(w);
    }
    if (!result.warnings.empty() && result.status == CheckpointValidationStatus::Valid) {
        result.status = CheckpointValidationStatus::ValidWithWarnings;
    }

    return result;
}

CheckpointValidationResult CheckpointValidator::validate_checkpoint_directory(
    const std::string& checkpoint_dir,
    const ReplayCompatibilityContext& context,
    bool strict_compatibility) const {
    CheckpointValidationResult result;
    const std::filesystem::path dir_path(checkpoint_dir);

    if (!std::filesystem::exists(dir_path) || !std::filesystem::is_directory(dir_path)) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Checkpoint directory does not exist: " + checkpoint_dir);
        return result;
    }

    if (CheckpointStorage::is_incomplete_checkpoint_dir(dir_path)) {
        result.status = CheckpointValidationStatus::Incomplete;
        result.is_valid = false;
        result.errors.push_back("Checkpoint directory is incomplete or temporary: " + checkpoint_dir);
        return result;
    }

    CheckpointStorage storage(dir_path.parent_path().string());
    auto loaded = storage.load_checkpoint(checkpoint_dir);
    if (!loaded.ok()) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back(loaded.error().message);
        return result;
    }

    return validate_checkpoint(
        loaded.value().metadata,
        loaded.value().payload_bytes,
        context,
        strict_compatibility);
}

CheckpointValidationResult CheckpointValidator::validate_state_structure(
    const CheckpointMetadata& metadata,
    const CheckpointState& state) const {
    CheckpointValidationResult result;

    if (state.position.next_selected_cursor < state.position.last_processed_ordinal &&
        state.position.processed_event_count > 0) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Replay position next_selected_cursor < last_processed_ordinal");
        return result;
    }

    std::uint64_t total_bids = 0;
    std::uint64_t total_asks = 0;
    std::uint64_t total_orders = 0;

    for (const auto& inst : state.book.instruments) {
        if (inst.instrument_id.empty()) {
            result.status = CheckpointValidationStatus::Invalid;
            result.is_valid = false;
            result.errors.push_back("InstrumentBookSnapshot has empty instrument_id");
            return result;
        }

        std::unordered_set<std::uint64_t> seen_orders;
        for (const auto& lvl : inst.bids) {
            ++total_bids;
            for (const auto& ord : lvl.orders) {
                if (ord.side != 0) {
                    result.status = CheckpointValidationStatus::Invalid;
                    result.is_valid = false;
                    result.errors.push_back("Bid level contains non-bid order");
                    return result;
                }
                if (ord.remaining_qty == 0) {
                    result.status = CheckpointValidationStatus::Invalid;
                    result.is_valid = false;
                    result.errors.push_back("Order has zero remaining_qty");
                    return result;
                }
                if (!seen_orders.insert(ord.order_id).second) {
                    result.status = CheckpointValidationStatus::Invalid;
                    result.is_valid = false;
                    result.errors.push_back("Duplicate order_id in book snapshot");
                    return result;
                }
                ++total_orders;
            }
        }
        for (const auto& lvl : inst.asks) {
            ++total_asks;
            for (const auto& ord : lvl.orders) {
                if (ord.side != 1) {
                    result.status = CheckpointValidationStatus::Invalid;
                    result.is_valid = false;
                    result.errors.push_back("Ask level contains non-ask order");
                    return result;
                }
                if (ord.remaining_qty == 0) {
                    result.status = CheckpointValidationStatus::Invalid;
                    result.is_valid = false;
                    result.errors.push_back("Order has zero remaining_qty");
                    return result;
                }
                if (!seen_orders.insert(ord.order_id).second) {
                    result.status = CheckpointValidationStatus::Invalid;
                    result.is_valid = false;
                    result.errors.push_back("Duplicate order_id in book snapshot");
                    return result;
                }
                ++total_orders;
            }
        }
    }

    if (metadata.bid_levels != 0 && metadata.bid_levels != total_bids) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Metadata bid_levels count mismatch");
        return result;
    }
    if (metadata.ask_levels != 0 && metadata.ask_levels != total_asks) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Metadata ask_levels count mismatch");
        return result;
    }
    if (metadata.resting_orders != 0 && metadata.resting_orders != total_orders) {
        result.status = CheckpointValidationStatus::Invalid;
        result.is_valid = false;
        result.errors.push_back("Metadata resting_orders count mismatch");
        return result;
    }

    return result;
}

} // namespace lob::replay::checkpointing
