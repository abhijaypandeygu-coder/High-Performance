#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "ingestion/sources/common/source_error.hpp"
#include "replay/ordering/ordering_types.hpp"

namespace lob::replay::ordering {

struct OrderingConfiguration {
    std::string config_version{"1.0.0"};
    OrderingMode mode{OrderingMode::SequenceFirst};
    TimestampField primary_timestamp_field{TimestampField::Exchange};
    std::vector<TimestampField> fallback_timestamp_fields{
        TimestampField::Receive,
        TimestampField::Ingestion
    };
    SequenceScopeMode sequence_scope_mode{SequenceScopeMode::PerSourceInstrument};
    MissingFieldPolicy missing_timestamp_policy{MissingFieldPolicy::Fallback};
    MissingFieldPolicy missing_sequence_policy{MissingFieldPolicy::Fallback};
    UnknownSourcePolicy unknown_source_policy{UnknownSourcePolicy::Reject};
    std::int32_t default_unknown_source_priority{1000};
    bool allow_negative_priorities{false};
    bool allow_equal_priorities{true};
    bool detect_timestamp_regression{true};
    bool detect_sequence_regression{true};
    bool detect_duplicate_sequence{true};
    bool detect_duplicate_ordering_key{true};
    bool fail_on_cross_source_sequence_conflict{false};
    std::map<std::string, std::int32_t> source_priorities;
    std::vector<TieBreakerType> tie_breakers{
        TieBreakerType::SourcePriority,
        TieBreakerType::SourceId,
        TieBreakerType::SourceSequence,
        TieBreakerType::StableInputOrdinal
    };
    std::string configuration_fingerprint;
};

class OrderingConfigLoader {
public:
    [[nodiscard]] static lob::ingestion::sources::Result<OrderingConfiguration> load_from_file(
        const std::string& file_path);

    [[nodiscard]] static lob::ingestion::sources::Result<OrderingConfiguration> load_from_json_string(
        const std::string& json_text);

    [[nodiscard]] static lob::ingestion::sources::Result<void> validate(
        const OrderingConfiguration& config);

    [[nodiscard]] static std::string compute_fingerprint(
        const OrderingConfiguration& config);
};

} // namespace lob::replay::ordering
