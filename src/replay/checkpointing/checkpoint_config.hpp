#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <string>

namespace lob::replay::checkpointing {

class CheckpointConfigLoader {
public:
    using ResultConfig = lob::ingestion::sources::Result<CheckpointConfig>;

    [[nodiscard]] static ResultConfig load_from_file(const std::string& path);
    [[nodiscard]] static ResultConfig load_from_json_string(const std::string& json_text);
    [[nodiscard]] static ResultConfig validate(CheckpointConfig config);
    [[nodiscard]] static std::string compute_fingerprint(const CheckpointConfig& config);
};

} // namespace lob::replay::checkpointing
