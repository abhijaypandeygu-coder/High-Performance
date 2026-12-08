#pragma once

#include "replay/checkpointing/checkpoint_types.hpp"

#include <cstdint>
#include <optional>
#include <string>

namespace lob::replay::checkpointing {

struct SchedulerTriggerDecision {
    bool should_checkpoint{false};
    std::string reason;
};

class CheckpointScheduler {
public:
    explicit CheckpointScheduler(CheckpointConfig config = {});

    [[nodiscard]] const CheckpointConfig& config() const noexcept { return config_; }

    void request_manual_checkpoint(std::string reason = "manual");
    [[nodiscard]] bool has_pending_manual_request() const noexcept { return manual_pending_; }

    [[nodiscard]] SchedulerTriggerDecision evaluate(
        std::uint64_t current_ordinal,
        std::int64_t current_sim_time_ns,
        bool at_safe_boundary = true) const;

    void mark_checkpoint_taken(std::uint64_t ordinal, std::int64_t sim_time_ns);
    void reset();

private:
    CheckpointConfig config_;
    bool has_last_checkpoint_{false};
    std::uint64_t last_checkpoint_ordinal_{0};
    std::int64_t last_checkpoint_sim_time_ns_{0};
    bool manual_pending_{false};
    std::string manual_reason_{"manual"};
};

} // namespace lob::replay::checkpointing
