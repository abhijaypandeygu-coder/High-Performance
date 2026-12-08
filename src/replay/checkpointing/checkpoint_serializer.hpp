#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/checkpointing/checkpoint_interfaces.hpp"
#include "replay/checkpointing/checkpoint_metadata.hpp"
#include "replay/checkpointing/checkpoint_state.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace lob::replay::checkpointing {

class BinaryCheckpointSerializer final : public ICheckpointSerializer {
public:
    static constexpr std::uint32_t kFormatVersion = 1;

    [[nodiscard]] lob::ingestion::sources::Result<std::vector<std::uint8_t>> serialize_state(
        const CheckpointState& state) const override;

    [[nodiscard]] lob::ingestion::sources::Result<CheckpointState> deserialize_state(
        const std::vector<std::uint8_t>& bytes) const override;

    [[nodiscard]] static std::string serialize_manifest_json(const CheckpointMetadata& metadata);

    [[nodiscard]] static lob::ingestion::sources::Result<CheckpointMetadata> deserialize_manifest_json(
        std::string_view json_text);

    [[nodiscard]] static std::string serialize_integrity_json(const CheckpointMetadata& metadata);

    [[nodiscard]] static lob::ingestion::sources::Result<std::pair<std::string, std::string>>
    deserialize_integrity_json(std::string_view json_text);
};

} // namespace lob::replay::checkpointing
