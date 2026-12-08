#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/sequence_integrity/sequence_integrity_coordinator.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"

namespace lob::ingestion::data_quality {

struct DuplicateEventDetail {
    std::string duplicate_id;
    std::string source_record_id;
    std::string source_id;
    std::string scope_id;
    std::uint64_t sequence_number{0};
    std::string event_fingerprint;
    sequence_integrity::DuplicateClassification classification{sequence_integrity::DuplicateClassification::None};
    sequence_integrity::SequenceDisposition disposition{sequence_integrity::SequenceDisposition::AcceptAndFlag};
};

struct DuplicateEventReport {
    std::uint64_t exact_duplicate_count{0};
    std::uint64_t conflicting_duplicate_count{0};
    std::uint64_t potential_duplicate_count{0};
    std::uint64_t total_duplicate_records{0};
    double duplicate_rate_pct{0.0};
    std::unordered_map<std::string, std::uint64_t> duplicates_by_scope;
    std::vector<DuplicateEventDetail> duplicate_details;
};

class DuplicateEventReportBuilder {
public:
    void add_sequence_result(const std::string& source_id,
                             const std::string& source_record_id,
                             const sequence_integrity::SequenceIntegrityEventResult& res);

    [[nodiscard]] DuplicateEventReport build(std::uint64_t total_records_received) const;

private:
    std::uint64_t exact_count_{0};
    std::uint64_t conflicting_count_{0};
    std::uint64_t potential_count_{0};
    std::unordered_map<std::string, std::uint64_t> by_scope_;
    std::vector<DuplicateEventDetail> details_;
};

} // namespace lob::ingestion::data_quality
