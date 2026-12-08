#include "ingestion/data_quality/ingestion_run_metadata.hpp"

#include <chrono>

namespace lob::ingestion::data_quality {

namespace {

std::int64_t now_epoch_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

} // namespace

IngestionRunMetadata IngestionRunTracker::start_run(std::string run_id,
                                                    std::vector<std::string> source_ids,
                                                    std::string config_fingerprint,
                                                    std::string app_version) {
    meta_ = IngestionRunMetadata{};
    meta_.ingestion_run_id = std::move(run_id);
    meta_.start_timestamp_ns = now_epoch_ns();
    meta_.run_status = RunStatus::Running;
    meta_.source_ids = std::move(source_ids);
    meta_.configuration_fingerprint = std::move(config_fingerprint);
    meta_.application_version = std::move(app_version);
    return meta_;
}

void IngestionRunTracker::complete_run(RunStatus status) {
    meta_.end_timestamp_ns = now_epoch_ns();
    meta_.run_status = status;
}

} // namespace lob::ingestion::data_quality
