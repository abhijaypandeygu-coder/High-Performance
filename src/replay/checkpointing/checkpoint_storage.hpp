#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/checkpointing/checkpoint_metadata.hpp"
#include "replay/checkpointing/checkpoint_types.hpp"

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

namespace lob::replay::checkpointing {

struct LoadedCheckpoint {
    CheckpointMetadata metadata;
    std::vector<std::uint8_t> payload_bytes;
};

class CheckpointStorage {
public:
    explicit CheckpointStorage(std::string root_dir);

    [[nodiscard]] const std::string& root_dir() const noexcept { return root_dir_; }

    [[nodiscard]] std::filesystem::path run_directory(const std::string& run_id) const;
    [[nodiscard]] std::filesystem::path checkpoint_directory(
        const std::string& run_id,
        std::uint64_t sequence_number) const;

    [[nodiscard]] lob::ingestion::sources::Result<CheckpointInfo> save_checkpoint(
        const std::string& run_id,
        CheckpointMetadata metadata,
        const std::vector<std::uint8_t>& payload_bytes,
        std::uint32_t max_retained_checkpoints = 0) const;

    [[nodiscard]] lob::ingestion::sources::Result<LoadedCheckpoint> load_checkpoint(
        const std::string& checkpoint_dir) const;

    [[nodiscard]] lob::ingestion::sources::Result<std::vector<CheckpointInfo>> list_checkpoints(
        const std::string& run_id) const;

    [[nodiscard]] static bool is_incomplete_checkpoint_dir(const std::filesystem::path& dir);

    [[nodiscard]] lob::ingestion::sources::Result<std::uint32_t> cleanup_old_checkpoints(
        const std::string& run_id,
        std::uint32_t max_retained_checkpoints) const;

private:
    std::string root_dir_;

    [[nodiscard]] lob::ingestion::sources::Result<bool> write_index_file(
        const std::filesystem::path& run_dir,
        const std::vector<CheckpointInfo>& infos) const;
};

} // namespace lob::replay::checkpointing
