#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "replay/window/replay_window_result.hpp"

namespace lob::replay::window {

struct ReplayWindowConfiguration {
    std::string config_version{"1.0.0"};
    TimestampField timestamp_field{TimestampField::Exchange};

    std::optional<std::int64_t> replay_start_ns;
    std::optional<std::int64_t> replay_end_ns;
    bool inclusive_start{true};
    bool inclusive_end{true};

    FilterMode instrument_filter_mode{FilterMode::All};
    std::vector<std::string> instrument_ids;

    FilterMode source_filter_mode{FilterMode::All};
    std::vector<std::string> source_ids;

    FilterMode event_type_filter_mode{FilterMode::All};
    std::vector<lob::ingestion::event_normalization::CanonicalEventType> event_types;

    UnknownIdentifierPolicy unknown_instrument_policy{UnknownIdentifierPolicy::ExcludeAndReport};
    UnknownIdentifierPolicy unknown_source_policy{UnknownIdentifierPolicy::ExcludeAndReport};
    MissingTimestampPolicy missing_timestamp_policy{MissingTimestampPolicy::ExcludeAndReport};

    IntervalMode interval_mode{IntervalMode::DatasetRange};
    std::uint64_t interval_duration_value{0};
    DurationUnit interval_duration_unit{DurationUnit::Seconds};
    std::vector<TimeWindow> custom_windows;

    bool fail_on_empty_selection{false};
    bool detect_unordered_input{true};

    std::string configuration_fingerprint;
};

class ReplayWindowConfigLoader {
public:
    [[nodiscard]] static lob::ingestion::sources::Result<ReplayWindowConfiguration> load_from_file(
        const std::string& file_path);

    [[nodiscard]] static lob::ingestion::sources::Result<ReplayWindowConfiguration> load_from_json_string(
        const std::string& json_text);

    [[nodiscard]] static lob::ingestion::sources::Result<std::int64_t> parse_iso8601_ns(
        const std::string& iso_text);

    [[nodiscard]] static std::string compute_fingerprint(
        const ReplayWindowConfiguration& config);
};

} // namespace lob::replay::window
