#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/clock/replay_clock_state.hpp"

#include <cstdint>
#include <optional>
#include <string>

namespace lob::replay::clock {

struct ReplayClockConfiguration {
    ReplayMode mode{ReplayMode::RealTime};
    ReplaySpeed speed{1, 1};
    SimulationTimePolicy simulation_time_policy{SimulationTimePolicy::EventTimeFollowing};
    std::optional<std::int64_t> initial_simulation_time_ns;
    MissingTimestampPolicy missing_timestamp_policy{MissingTimestampPolicy::Reject};
    std::int64_t fallback_timestamp_ns{0};
    TimestampRegressionPolicy regression_policy{TimestampRegressionPolicy::Fail};
    std::uint64_t max_pacing_sleep_ns{1'000'000'000ULL};
    std::uint64_t spin_threshold_ns{50'000ULL};
    bool start_paused{false};
    std::string fingerprint_sha256;
};

class ReplayClockConfigLoader {
public:
    using ResultConfig = lob::ingestion::sources::Result<ReplayClockConfiguration>;

    [[nodiscard]] static ResultConfig load_from_file(const std::string& path);
    [[nodiscard]] static ResultConfig load_from_json_string(const std::string& json_text);
    [[nodiscard]] static ResultConfig validate(ReplayClockConfiguration config);
    [[nodiscard]] static std::string compute_fingerprint(const ReplayClockConfiguration& config);
};

} // namespace lob::replay::clock
