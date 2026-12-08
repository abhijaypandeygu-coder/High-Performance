#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sequence_integrity/sequence_types.hpp"
#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::sequence_integrity {

struct SequencePolicy {
    bool enabled{true};
    SequenceNumericType numeric_type{SequenceNumericType::Uint64};
    std::string sequence_field{"source_sequence"};
    bool allow_metadata_fallback{true};
    bool required{true};
    std::uint64_t expected_step{1};
    bool allow_synthetic_sequence{false};
    bool allow_wraparound{false};

    std::vector<SequenceScopeDimension> scope_dimensions{
        SequenceScopeDimension::Source,
        SequenceScopeDimension::Instrument
    };
    std::string venue_metadata_field{"venue"};
    std::string channel_metadata_field{"channel"};
    std::string session_metadata_field{"session_id"};
    std::string partition_metadata_field{"partition"};
    bool prefer_internal_instrument_id{true};

    std::uint64_t burst_gap_threshold{5};
    std::uint64_t large_gap_threshold{100};
    std::uint64_t catastrophic_gap_threshold{10000};
    std::size_t duplicate_window_size{1024};
    std::size_t reorder_window_size{64};

    SequenceDisposition missing_sequence_disposition{SequenceDisposition::Quarantine};
    SequenceDisposition malformed_sequence_disposition{SequenceDisposition::Quarantine};
    SequenceDisposition duplicate_disposition{SequenceDisposition::Exclude};
    SequenceDisposition conflicting_duplicate_disposition{SequenceDisposition::Quarantine};
    SequenceDisposition out_of_order_disposition{SequenceDisposition::AcceptAndFlag};
    SequenceDisposition gap_disposition{SequenceDisposition::AcceptAndFlag};
};

struct SequenceIntegrityConfig {
    std::string config_version{"1.0.0"};
    bool enabled{true};
    SequencePolicy default_policy;
    std::unordered_map<std::string, SequencePolicy> source_overrides;

    [[nodiscard]] const SequencePolicy& for_source(const std::string& source_id) const noexcept {
        auto it = source_overrides.find(source_id);
        if (it != source_overrides.end()) {
            return it->second;
        }
        return default_policy;
    }
};

class SequenceConfigLoader {
public:
    static sources::Result<SequenceIntegrityConfig> load_from_file(const std::string& file_path);
    static sources::Result<SequenceIntegrityConfig> load_from_json(
        const nlohmann::json& j,
        const std::string& context = "sequence_integrity.json");
};

} // namespace lob::ingestion::sequence_integrity
