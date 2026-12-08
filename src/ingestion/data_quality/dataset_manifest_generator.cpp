#include "ingestion/data_quality/dataset_manifest.hpp"

#include <chrono>
#include <filesystem>

#include "ingestion/data_quality/sha256.hpp"

namespace lob::ingestion::data_quality {

namespace fs = std::filesystem;

FileIntegrityMetadata DatasetManifestGenerator::compute_file_integrity(
    const std::string& file_path,
    std::string format,
    std::uint64_t record_count) {
    FileIntegrityMetadata meta;
    meta.file_name = fs::path(file_path).filename().string();
    meta.file_format = std::move(format);
    meta.record_count = record_count;

    std::error_code ec;
    meta.file_size_bytes = fs::file_size(file_path, ec);
    bool ok = false;
    meta.sha256_checksum = Sha256::hash_file(file_path, ok);
    return meta;
}

DatasetManifest DatasetManifestGenerator::generate(
    std::string dataset_id,
    std::string dataset_name,
    std::string storage_location,
    const IngestionRunMetadata& run_meta,
    const RecordCountSummary& counts,
    const SequenceGapReport& gaps,
    const DuplicateEventReport& duplicates,
    const TimestampAnomalyReport& timestamps,
    const SourceCoverageReport& coverage,
    const IngestionConfigurationManifest& config,
    const QualityAssessmentReport& assessment,
    std::vector<FileIntegrityMetadata> files) {
    DatasetManifest m;
    m.dataset_id = std::move(dataset_id);
    m.dataset_name = std::move(dataset_name);
    m.storage_location = std::move(storage_location);
    m.created_at_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    m.run_metadata = run_meta;
    m.record_counts = counts;
    m.sequence_gaps = gaps;
    m.duplicates = duplicates;
    m.timestamp_anomalies = timestamps;
    m.coverage = coverage;
    m.configuration = config;
    m.quality_assessment = assessment;
    m.files = std::move(files);
    return m;
}

} // namespace lob::ingestion::data_quality
