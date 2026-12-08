#pragma once

#include <cstddef>
#include <cstdint>
#include <set>
#include <string>

#include "replay/dispatch/event_dispatch_config.hpp"
#include "replay/dispatch/event_dispatch_interfaces.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

class BackPressureController final : public IBackPressureController {
public:
    explicit BackPressureController(const EventDispatchConfig& config);

    BackPressureController(BackPressurePolicy policy,
                           std::uint64_t high_watermark_queue_depth,
                           std::uint64_t low_watermark_queue_depth);

    [[nodiscard]] BackPressureState evaluate(std::size_t current_queue_depth,
                                             bool handler_back_pressured) override;

    [[nodiscard]] BackPressureState current_state() const override {
        return state_;
    }

    void reset() override;

    void signal_handler_back_pressure(const std::string& handler_id, bool active);

    [[nodiscard]] BackPressureState update_queue_depth(std::size_t depth);

    [[nodiscard]] bool should_block() const noexcept;

    [[nodiscard]] std::uint64_t transition_count() const noexcept {
        return transition_count_;
    }

    [[nodiscard]] BackPressurePolicy policy() const noexcept {
        return policy_;
    }

    [[nodiscard]] std::size_t current_queue_depth() const noexcept {
        return current_queue_depth_;
    }

    [[nodiscard]] bool any_handler_back_pressured() const noexcept {
        return !back_pressured_handlers_.empty();
    }

private:
    void transition_to(BackPressureState next_state) noexcept;

    BackPressurePolicy policy_{BackPressurePolicy::Block};
    std::uint64_t high_watermark_queue_depth_{1024};
    std::uint64_t low_watermark_queue_depth_{256};

    std::size_t current_queue_depth_{0};
    std::set<std::string> back_pressured_handlers_;
    BackPressureState state_{BackPressureState::Normal};
    std::uint64_t transition_count_{0};
};

} // namespace lob::replay::dispatch
