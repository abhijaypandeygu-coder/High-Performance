#pragma once

#include "ingestion/sources/common/source_error.hpp"

#include <cstdint>
#include <optional>

namespace lob::replay::clock {

enum class StepKind {
    None,
    SingleEvent,
    MultiEvent,
    TimestampGroup,
    TargetSimTime
};

class StepController {
public:
    using ResultVoid = lob::ingestion::sources::Result<void>;

    StepController() = default;

    ResultVoid request_step_one();
    ResultVoid request_step_events(std::uint64_t count);
    ResultVoid request_step_timestamp_group(std::optional<std::int64_t> group_timestamp_ns);
    ResultVoid request_step_until_sim_time(std::int64_t target_sim_time_ns);

    void cancel() noexcept;

    [[nodiscard]] bool is_active() const noexcept { return kind_ != StepKind::None; }
    [[nodiscard]] StepKind kind() const noexcept { return kind_; }
    [[nodiscard]] std::uint64_t remaining_events() const noexcept { return remaining_events_; }
    [[nodiscard]] std::optional<std::int64_t> target_timestamp_ns() const noexcept { return target_timestamp_ns_; }
    [[nodiscard]] std::optional<std::int64_t> target_sim_time_ns() const noexcept { return target_sim_time_ns_; }

    [[nodiscard]] bool should_allow_next(
        std::optional<std::int64_t> next_event_ts_ns,
        std::int64_t current_sim_time_ns) const noexcept;

    // Returns true if the active step completed as a result of consuming this event.
    bool on_event_consumed(
        std::optional<std::int64_t> next_event_ts_ns_after_consume) noexcept;

private:
    StepKind kind_{StepKind::None};
    std::uint64_t remaining_events_{0};
    std::optional<std::int64_t> target_timestamp_ns_;
    std::optional<std::int64_t> target_sim_time_ns_;
};

} // namespace lob::replay::clock
