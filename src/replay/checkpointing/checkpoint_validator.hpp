#pragma once

#include "replay/checkpointing/checkpoint_interfaces.hpp"
#include "replay/checkpointing/checkpoint_metadata.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace lob::replay::checkpointing {

class CheckpointValidator final : public ICheckpointValidator {
public:
    static constexpr std::uint32_t kSupportedFormatVersion = 1;

    [[nodiscard]] CheckpointValidationResult validate_checkpoint(
        const CheckpointMetadata& metadata,
        const std::vector<std::uint8_t>& payload_bytes,
        const ReplayCompatibilityContext& context,
        bool strict_compatibility) const override;

    [[nodiscard]] CheckpointValidationResult validate_checkpoint_directory(
        const std::string& checkpoint_dir,
        const ReplayCompatibilityContext& context,
        bool strict_compatibility) const;

    [[nodiscard]] CheckpointValidationResult validate_state_structure(
        const CheckpointMetadata& metadata,
        const CheckpointState& state) const;
};

} // namespace lob::replay::checkpointing
