#pragma once

#include <string>

#include "ingestion/data_quality/dataset_manifest.hpp"
#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::data_quality {

class ReportPersistenceManager {
public:
    static sources::Result<void> write_all_reports(const std::string& output_dir,
                                                   const DatasetManifest& manifest,
                                                   const RejectionReport& rejections);
};

} // namespace lob::ingestion::data_quality
