#pragma once

#include "replay/clock/replay_clock_config.hpp"
#include "replay/clock/replay_clock_diagnostics.hpp"
#include "replay/clock/replay_clock_interface.hpp"
#include "replay/clock/replay_clock_state_machine.hpp"
#include "replay/clock/replay_pacer.hpp"
#include "replay/clock/replay_speed_controller.hpp"
#include "replay/clock/simulation_time_manager.hpp"
#include "replay/clock/step_controller.hpp"
#include "replay/clock/wall_clock_provider.hpp"
#include "replay/ordering/ordering_types.hpp"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

namespace lob::replay::clock {

class ReplayClock final : public IReplayClock {
public:
    ReplayClock(
        const lob::replay::ordering::OrderingResult& ordering_result,
        ReplayClockConfiguration config = ReplayClockConfiguration{},
        std::shared_ptr<IWallClockProvider> wall_clock = nullptr);

    ResultVoid start() override;
    ResultVoid pause() override;
    ResultVoid resume() override;
    ResultVoid stop() override;

    ResultVoid set_speed(ReplaySpeed speed, std::string reason = {}) override;

    ResultVoid step_one() override;
    ResultVoid step_events(std::uint64_t count) override;
    ResultVoid step_timestamp_group() override;
    ResultVoid step_until_sim_time(std::int64_t target_sim_time_ns);

    [[nodiscard]] EventEligibility poll_next() override;
    ResultEligibility advance_if_eligible() override;

    [[nodiscard]] std::int64_t current_simulation_time() const noexcept override;
    [[nodiscard]] ReplayClockState state() const override;

    [[nodiscard]] ReplaySpeed speed() const noexcept { return speed_controller_.current_speed(); }
    [[nodiscard]] const ReplayClockConfiguration& config() const noexcept { return config_; }
    [[nodiscard]] std::uint64_t next_ordinal() const noexcept { return next_ordinal_; }
    [[nodiscard]] std::uint64_t total_events() const noexcept {
        return static_cast<std::uint64_t>(ordering_result_.ordered_events.size());
    }

    [[nodiscard]] ReplayClockDiagnosticsSnapshot diagnostics_snapshot() const;

private:
    [[nodiscard]] std::optional<std::int64_t> event_timestamp_at(std::uint64_t ordinal) const noexcept;
    void sync_diagnostics_cursor() noexcept;

    const lob::replay::ordering::OrderingResult& ordering_result_;
    ReplayClockConfiguration config_;
    std::shared_ptr<IWallClockProvider> wall_clock_;

    ReplayClockStateMachine state_machine_;
    SimulationTimeManager sim_time_manager_;
    ReplaySpeedController speed_controller_;
    ReplayPacer pacer_;
    StepController step_controller_;
    ReplayClockDiagnostics diagnostics_;

    std::uint64_t next_ordinal_{0};
};

} // namespace lob::replay::clock
