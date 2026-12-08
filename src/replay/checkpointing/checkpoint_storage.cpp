#include "replay/checkpointing/checkpoint_storage.hpp"

#include "replay/checkpointing/checkpoint_integrity.hpp"
#include "replay/checkpointing/checkpoint_serializer.hpp"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <nlohmann/json.hpp>
#include <system_error>

namespace lob::replay::checkpointing {

using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

namespace {

SourceError make_io_error(std::string msg, std::string path = "") {
    return SourceError{
        "CHECKPOINT_IO_ERROR",
        ErrorCategory::FileAccess,
        ErrorSeverity::FatalSource,
        "checkpoint_storage",
        std::move(path),
        std::nullopt,
        std::nullopt,
        std::move(msg)};
}

bool write_binary_file(const std::filesystem::path& path, const std::vector<std::uint8_t>& data) {
    std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
    if (!ofs.is_open()) {
        return false;
    }
    if (!data.empty()) {
        ofs.write(reinterpret_cast<const char*>(data.data()), static_cast<std::streamsize>(data.size()));
    }
    ofs.flush();
    return ofs.good();
}

bool write_text_file(const std::filesystem::path& path, const std::string& text) {
    std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
    if (!ofs.is_open()) {
        return false;
    }
    ofs.write(text.data(), static_cast<std::streamsize>(text.size()));
    ofs.flush();
    return ofs.good();
}

Result<std::vector<std::uint8_t>> read_binary_file(const std::filesystem::path& path) {
    std::ifstream ifs(path, std::ios::binary | std::ios::ate);
    if (!ifs.is_open()) {
        return Result<std::vector<std::uint8_t>>::failure(
            make_io_error("Failed to open binary file", path.string()));
    }
    const auto size = ifs.tellg();
    if (size < 0) {
        return Result<std::vector<std::uint8_t>>::failure(
            make_io_error("Failed to determine file size", path.string()));
    }
    std::vector<std::uint8_t> buf(static_cast<std::size_t>(size));
    ifs.seekg(0, std::ios::beg);
    if (!buf.empty()) {
        ifs.read(reinterpret_cast<char*>(buf.data()), size);
        if (!ifs.good()) {
            return Result<std::vector<std::uint8_t>>::failure(
                make_io_error("Failed to read binary file", path.string()));
        }
    }
    return Result<std::vector<std::uint8_t>>::success(std::move(buf));
}

Result<std::string> read_text_file(const std::filesystem::path& path) {
    std::ifstream ifs(path, std::ios::binary | std::ios::ate);
    if (!ifs.is_open()) {
        return Result<std::string>::failure(
            make_io_error("Failed to open text file", path.string()));
    }
    const auto size = ifs.tellg();
    if (size < 0) {
        return Result<std::string>::failure(
            make_io_error("Failed to determine file size", path.string()));
    }
    std::string text(static_cast<std::size_t>(size), '\0');
    ifs.seekg(0, std::ios::beg);
    if (!text.empty()) {
        ifs.read(text.data(), size);
        if (!ifs.good()) {
            return Result<std::string>::failure(
                make_io_error("Failed to read text file", path.string()));
        }
    }
    return Result<std::string>::success(std::move(text));
}

CheckpointInfo to_checkpoint_info(
    const CheckpointMetadata& m,
    const std::filesystem::path& dir_path) {
    CheckpointInfo info;
    info.checkpoint_id = m.checkpoint_id;
    info.directory_path = dir_path.string();
    info.format_version = m.format_version;
    info.completion_status = m.creation_status;
    info.sequence_number = m.sequence_number;
    info.last_processed_ordinal = m.last_processed_ordinal;
    info.simulation_timestamp_ns = m.simulation_timestamp_ns;
    info.payload_size_bytes = m.payload_size_bytes;
    info.dataset_id = m.dataset_id;
    return info;
}

} // namespace

CheckpointStorage::CheckpointStorage(std::string root_dir)
    : root_dir_(std::move(root_dir)) {}

std::filesystem::path CheckpointStorage::run_directory(const std::string& run_id) const {
    return std::filesystem::path(root_dir_) / ("run_" + run_id);
}

std::filesystem::path CheckpointStorage::checkpoint_directory(
    const std::string& run_id,
    std::uint64_t sequence_number) const {
    return run_directory(run_id) / ("checkpoint_" + std::to_string(sequence_number));
}

Result<CheckpointInfo> CheckpointStorage::save_checkpoint(
    const std::string& run_id,
    CheckpointMetadata metadata,
    const std::vector<std::uint8_t>& payload_bytes,
    std::uint32_t max_retained_checkpoints) const {
    std::error_code ec;
    const auto run_dir = run_directory(run_id);
    std::filesystem::create_directories(run_dir, ec);
    if (ec) {
        return Result<CheckpointInfo>::failure(
            make_io_error("Failed to create run directory: " + ec.message(), run_dir.string()));
    }

    const auto target_dir = checkpoint_directory(run_id, metadata.sequence_number);
    if (std::filesystem::exists(target_dir, ec)) {
        return Result<CheckpointInfo>::failure(
            make_io_error("Checkpoint directory already exists", target_dir.string()));
    }

    const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
    const auto temp_dir = run_dir /
        ("checkpoint_" + std::to_string(metadata.sequence_number) + ".tmp_" + std::to_string(nonce));

    std::filesystem::create_directories(temp_dir, ec);
    if (ec) {
        return Result<CheckpointInfo>::failure(
            make_io_error("Failed to create temp checkpoint directory: " + ec.message(), temp_dir.string()));
    }

    auto cleanup_temp = [&]() {
        std::error_code rm_ec;
        std::filesystem::remove_all(temp_dir, rm_ec);
    };

    // 1. Write state.bin
    const auto state_path = temp_dir / "state.bin";
    if (!write_binary_file(state_path, payload_bytes)) {
        cleanup_temp();
        return Result<CheckpointInfo>::failure(
            make_io_error("Failed to write state.bin", state_path.string()));
    }

    // 2. Compute checksums and finalize metadata
    metadata.payload_size_bytes = payload_bytes.size();
    metadata.payload_sha256 = CheckpointIntegrity::compute_sha256(payload_bytes);
    metadata.creation_status = CheckpointCompletionStatus::Complete;

    const std::string manifest_json = BinaryCheckpointSerializer::serialize_manifest_json(metadata);
    metadata.metadata_sha256 = CheckpointIntegrity::compute_sha256(manifest_json);

    // 3. Write manifest.json
    const auto manifest_path = temp_dir / "manifest.json";
    if (!write_text_file(manifest_path, manifest_json)) {
        cleanup_temp();
        return Result<CheckpointInfo>::failure(
            make_io_error("Failed to write manifest.json", manifest_path.string()));
    }

    // 4. Write integrity.json
    const std::string integrity_json = BinaryCheckpointSerializer::serialize_integrity_json(metadata);
    const auto integrity_path = temp_dir / "integrity.json";
    if (!write_text_file(integrity_path, integrity_json)) {
        cleanup_temp();
        return Result<CheckpointInfo>::failure(
            make_io_error("Failed to write integrity.json", integrity_path.string()));
    }

    // 5. Atomic rename temp_dir -> target_dir
    std::filesystem::rename(temp_dir, target_dir, ec);
    if (ec) {
        cleanup_temp();
        return Result<CheckpointInfo>::failure(
            make_io_error("Failed to atomically publish checkpoint: " + ec.message(), target_dir.string()));
    }

    // 6. Enforce retention policy & update checkpoint_index.json
    if (max_retained_checkpoints > 0) {
        auto cleanup_res = cleanup_old_checkpoints(run_id, max_retained_checkpoints);
        if (!cleanup_res.ok()) {
            return Result<CheckpointInfo>::failure(cleanup_res.error());
        }
    } else {
        auto list_res = list_checkpoints(run_id);
        if (list_res.ok()) {
            (void)write_index_file(run_dir, list_res.value());
        }
    }

    return Result<CheckpointInfo>::success(to_checkpoint_info(metadata, target_dir));
}

Result<LoadedCheckpoint> CheckpointStorage::load_checkpoint(const std::string& checkpoint_dir) const {
    const std::filesystem::path dir(checkpoint_dir);
    if (is_incomplete_checkpoint_dir(dir)) {
        return Result<LoadedCheckpoint>::failure(
            make_io_error("Checkpoint directory is incomplete or missing required files", checkpoint_dir));
    }

    auto manifest_res = read_text_file(dir / "manifest.json");
    if (!manifest_res.ok()) {
        return Result<LoadedCheckpoint>::failure(manifest_res.error());
    }

    auto meta_res = BinaryCheckpointSerializer::deserialize_manifest_json(manifest_res.value());
    if (!meta_res.ok()) {
        return Result<LoadedCheckpoint>::failure(meta_res.error());
    }

    auto integrity_res = read_text_file(dir / "integrity.json");
    if (!integrity_res.ok()) {
        return Result<LoadedCheckpoint>::failure(integrity_res.error());
    }

    auto int_parsed = BinaryCheckpointSerializer::deserialize_integrity_json(integrity_res.value());
    if (!int_parsed.ok()) {
        return Result<LoadedCheckpoint>::failure(int_parsed.error());
    }

    auto payload_res = read_binary_file(dir / "state.bin");
    if (!payload_res.ok()) {
        return Result<LoadedCheckpoint>::failure(payload_res.error());
    }

    LoadedCheckpoint loaded;
    loaded.metadata = std::move(meta_res.value());
    if (loaded.metadata.payload_sha256.empty()) {
        loaded.metadata.payload_sha256 = int_parsed.value().first;
    }
    if (loaded.metadata.metadata_sha256.empty()) {
        loaded.metadata.metadata_sha256 = int_parsed.value().second;
    }
    loaded.payload_bytes = std::move(payload_res.value());

    return Result<LoadedCheckpoint>::success(std::move(loaded));
}

bool CheckpointStorage::is_incomplete_checkpoint_dir(const std::filesystem::path& dir) {
    std::error_code ec;
    if (!std::filesystem::exists(dir, ec) || !std::filesystem::is_directory(dir, ec)) {
        return true;
    }
    const std::string name = dir.filename().string();
    if (name.find(".tmp") != std::string::npos) {
        return true;
    }
    if (!std::filesystem::exists(dir / "state.bin", ec) ||
        !std::filesystem::exists(dir / "manifest.json", ec) ||
        !std::filesystem::exists(dir / "integrity.json", ec)) {
        return true;
    }
    return false;
}

Result<std::vector<CheckpointInfo>> CheckpointStorage::list_checkpoints(const std::string& run_id) const {
    const auto run_dir = run_directory(run_id);
    std::error_code ec;
    if (!std::filesystem::exists(run_dir, ec)) {
        return Result<std::vector<CheckpointInfo>>::success({});
    }

    std::vector<CheckpointInfo> infos;
    for (const auto& entry : std::filesystem::directory_iterator(run_dir, ec)) {
        if (ec) {
            return Result<std::vector<CheckpointInfo>>::failure(
                make_io_error("Failed to iterate run directory: " + ec.message(), run_dir.string()));
        }
        if (!entry.is_directory()) {
            continue;
        }
        const auto& path = entry.path();
        if (is_incomplete_checkpoint_dir(path)) {
            continue;
        }
        auto manifest_res = read_text_file(path / "manifest.json");
        if (!manifest_res.ok()) {
            continue;
        }
        auto meta_res = BinaryCheckpointSerializer::deserialize_manifest_json(manifest_res.value());
        if (!meta_res.ok()) {
            continue;
        }
        if (meta_res.value().creation_status != CheckpointCompletionStatus::Complete) {
            continue;
        }
        infos.push_back(to_checkpoint_info(meta_res.value(), path));
    }

    std::sort(infos.begin(), infos.end(), [](const CheckpointInfo& a, const CheckpointInfo& b) {
        return a.sequence_number < b.sequence_number;
    });

    return Result<std::vector<CheckpointInfo>>::success(std::move(infos));
}

Result<std::uint32_t> CheckpointStorage::cleanup_old_checkpoints(
    const std::string& run_id,
    std::uint32_t max_retained_checkpoints) const {
    auto list_res = list_checkpoints(run_id);
    if (!list_res.ok()) {
        return Result<std::uint32_t>::failure(list_res.error());
    }

    auto infos = std::move(list_res.value());
    std::uint32_t removed = 0;
    if (max_retained_checkpoints > 0 && infos.size() > max_retained_checkpoints) {
        const std::size_t to_remove = infos.size() - max_retained_checkpoints;
        for (std::size_t i = 0; i < to_remove; ++i) {
            std::error_code ec;
            std::filesystem::remove_all(infos[i].directory_path, ec);
            if (!ec) {
                ++removed;
            }
        }
        infos.erase(infos.begin(), infos.begin() + static_cast<std::ptrdiff_t>(to_remove));
    }

    auto idx_res = write_index_file(run_directory(run_id), infos);
    if (!idx_res.ok()) {
        return Result<std::uint32_t>::failure(idx_res.error());
    }
    return Result<std::uint32_t>::success(removed);
}

Result<bool> CheckpointStorage::write_index_file(
    const std::filesystem::path& run_dir,
    const std::vector<CheckpointInfo>& infos) const {
    nlohmann::json arr = nlohmann::json::array();
    for (const auto& info : infos) {
        nlohmann::json item;
        item["checkpoint_id"] = info.checkpoint_id;
        item["directory_path"] = info.directory_path;
        item["format_version"] = info.format_version;
        item["completion_status"] = to_string(info.completion_status);
        item["sequence_number"] = info.sequence_number;
        item["last_processed_ordinal"] = info.last_processed_ordinal;
        item["simulation_timestamp_ns"] = info.simulation_timestamp_ns;
        item["payload_size_bytes"] = info.payload_size_bytes;
        item["dataset_id"] = info.dataset_id;
        arr.push_back(std::move(item));
    }

    nlohmann::json root;
    root["checkpoints"] = std::move(arr);

    const auto tmp_idx = run_dir / "checkpoint_index.json.tmp";
    const auto final_idx = run_dir / "checkpoint_index.json";
    if (!write_text_file(tmp_idx, root.dump(2))) {
        return Result<bool>::failure(make_io_error("Failed to write checkpoint_index.json.tmp", tmp_idx.string()));
    }
    std::error_code ec;
    std::filesystem::rename(tmp_idx, final_idx, ec);
    if (ec) {
        std::filesystem::remove(tmp_idx, ec);
        return Result<bool>::failure(make_io_error("Failed to rename checkpoint_index.json", final_idx.string()));
    }
    return Result<bool>::success(true);
}

} // namespace lob::replay::checkpointing
