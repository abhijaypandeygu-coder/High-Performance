#pragma once

#include "ingestion/sources/common/source_error.hpp"
#include "replay/clock/replay_clock_state.hpp"

#include <cstdint>
#include <optional>
#include <string>

namespace lob::replay::clock {

struct SimulationTimeUpdate {
    std::int64_t effective_timestamp_ns{0};
    std::int64_t current_simulation_time_ns{0};
    bool initialized_on_this_event{false};
    bool skipped{false};
    bool missing{false};
    bool regressed{false};
    std::string note;
};

class SimulationTimeManager {
public:
    using ResultUpdate = lob::ingestion::sources::Result<SimulationTimeUpdate>;
    using ResultVoid = lob::ingestion::sources::Result<void>;

    SimulationTimeManager(
        SimulationTimePolicy policy,
        MissingTimestampPolicy missing_policy,
        TimestampRegressionPolicy regression_policy,
        std::int64_t fallback_timestamp_ns = 0);

    ResultVoid initialize(std::optional<std::int64_t> explicit_initial_ns = std::nullopt);

    ResultUpdate observe_event_timestamp(std::optional<std::int64_t> event_timestamp_ns);

    ResultUpdate advance_to(std::int64_t target_simulation_time_ns);

    void reset();

    [[nodiscard]] bool is_initialized() const noexcept { return initialized_; }
    [[nodiscard]] std::int64_t current_time_ns() const noexcept { return current_sim_time_ns_; }
    [[nodiscard]] std::optional<std::int64_t> last_valid_timestamp_ns() const noexcept {
        return last_valid_timestamp_ns_;
    }
    [[nodiscard]] SimulationTimePolicy policy() const noexcept { return policy_; }
    [[nodiscard]] MissingTimestampPolicy missing_policy() const noexcept { return missing_policy_; }
    [[nodiscard]] TimestampRegressionPolicy regression_policy() const noexcept { return regression_policy_; }

    [[nodiscard]] std::uint64_t regression_count() const noexcept { return regression_count_; }
    [[nodiscard]] std::uint64_t missing_count() const noexcept { return missing_count_; }
    [[nodiscard]] std::uint64_t skipped_count() const noexcept { return skipped_count_; }

private:
    SimulationTimePolicy policy_;
    MissingTimestampPolicy missing_policy_;
    TimestampRegressionPolicy regression_policy_;
    std::int64_t fallback_timestamp_ns_{0};

    bool initialized_{false};
    std::int64_t current_sim_time_ns_{0};
    std::optional<std::int64_t> last_valid_timestamp_ns_;

    std::uint64_t regression_count_{0};
    std::uint64_t missing_count_{0};
    std::uint64_t skipped_count_{0};
};

} // namespace lob::replay::clock
