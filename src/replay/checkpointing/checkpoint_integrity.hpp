#pragma once

#include "ingestion/sources/common/source_error.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace lob::replay::checkpointing {

class CheckpointIntegrity {
public:
    [[nodiscard]] static std::string compute_sha256(const std::vector<std::uint8_t>& bytes);
    [[nodiscard]] static std::string compute_sha256(std::string_view text);

    [[nodiscard]] static lob::ingestion::sources::Result<std::string> compute_file_sha256(
        const std::string& file_path);

    [[nodiscard]] static bool verify_sha256(
        const std::vector<std::uint8_t>& bytes,
        std::string_view expected_sha256);

    [[nodiscard]] static lob::ingestion::sources::Result<bool> verify_file_sha256(
        const std::string& file_path,
        std::string_view expected_sha256);
};

} // namespace lob::replay::checkpointing
