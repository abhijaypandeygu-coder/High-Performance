#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace lob::ingestion::data_quality {

enum class RunStatus {
    Running,
    Completed,
    CompletedWithWarnings,
    Failed
};

inline std::string to_string(RunStatus status) {
    switch (status) {
        case RunStatus::Running: return "RUNNING";
        case RunStatus::Completed: return "COMPLETED";
        case RunStatus::CompletedWithWarnings: return "COMPLETED_WITH_WARNINGS";
        case RunStatus::Failed: return "FAILED";
    }
    return "UNKNOWN";
}

enum class PipelineStage {
    SourceIngestion,
    SchemaValidation,
    TimestampNormalization,
    SequenceIntegrity,
    EventNormalization,
    FinalDataset
};

inline std::string to_string(PipelineStage stage) {
    switch (stage) {
        case PipelineStage::SourceIngestion: return "source_ingestion";
        case PipelineStage::SchemaValidation: return "schema_validation";
        case PipelineStage::TimestampNormalization: return "timestamp_normalization";
        case PipelineStage::SequenceIntegrity: return "sequence_integrity";
        case PipelineStage::EventNormalization: return "event_normalization";
        case PipelineStage::FinalDataset: return "final_dataset";
    }
    return "unknown";
}

struct IngestionRunMetadata {
    std::string ingestion_run_id;
    std::int64_t start_timestamp_ns{0};
    std::optional<std::int64_t> end_timestamp_ns;
    RunStatus run_status{RunStatus::Running};
    std::vector<std::string> source_ids;
    std::string configuration_fingerprint;
    std::string application_version{"0.1.0"};
};

class IngestionRunTracker {
public:
    IngestionRunMetadata start_run(std::string run_id,
                                   std::vector<std::string> source_ids,
                                   std::string config_fingerprint = "",
                                   std::string app_version = "0.1.0");

    void complete_run(RunStatus status);

    [[nodiscard]] const IngestionRunMetadata& metadata() const noexcept { return meta_; }

private:
    IngestionRunMetadata meta_;
};

} // namespace lob::ingestion::data_quality
