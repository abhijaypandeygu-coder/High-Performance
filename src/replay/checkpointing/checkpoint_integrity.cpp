#include "replay/checkpointing/checkpoint_integrity.hpp"

#include "ingestion/data_quality/sha256.hpp"

namespace lob::replay::checkpointing {

using lob::ingestion::data_quality::Sha256;
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

std::string CheckpointIntegrity::compute_sha256(const std::vector<std::uint8_t>& bytes) {
    if (bytes.empty()) {
        return Sha256::hash_string(std::string_view{});
    }
    const auto* ptr = reinterpret_cast<const char*>(bytes.data());
    return Sha256::hash_string(std::string_view(ptr, bytes.size()));
}

std::string CheckpointIntegrity::compute_sha256(std::string_view text) {
    return Sha256::hash_string(text);
}

Result<std::string> CheckpointIntegrity::compute_file_sha256(const std::string& file_path) {
    bool ok = false;
    std::string digest = Sha256::hash_file(file_path, ok);
    if (!ok) {
        return Result<std::string>::failure(SourceError{
            "CHECKPOINT_IO_ERROR",
            ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource,
            "checkpoint_integrity",
            file_path,
            std::nullopt,
            std::nullopt,
            "Failed to compute SHA-256 for file: " + file_path});
    }
    return Result<std::string>::success(std::move(digest));
}

bool CheckpointIntegrity::verify_sha256(
    const std::vector<std::uint8_t>& bytes,
    std::string_view expected_sha256) {
    if (expected_sha256.empty()) {
        return false;
    }
    return compute_sha256(bytes) == expected_sha256;
}

Result<bool> CheckpointIntegrity::verify_file_sha256(
    const std::string& file_path,
    std::string_view expected_sha256) {
    if (expected_sha256.empty()) {
        return Result<bool>::success(false);
    }
    auto digest_res = compute_file_sha256(file_path);
    if (!digest_res.ok()) {
        return Result<bool>::failure(digest_res.error());
    }
    return Result<bool>::success(digest_res.value() == expected_sha256);
}

} // namespace lob::replay::checkpointing
