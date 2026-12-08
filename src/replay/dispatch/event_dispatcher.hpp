#pragma once

#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/dispatch/back_pressure_controller.hpp"
#include "replay/dispatch/error_policy_manager.hpp"
#include "replay/dispatch/event_context.hpp"
#include "replay/dispatch/event_dispatch_config.hpp"
#include "replay/dispatch/event_dispatch_interfaces.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"
#include "replay/dispatch/event_execution_engine.hpp"
#include "replay/dispatch/event_handler_registry.hpp"
#include "replay/dispatch/event_processing_metrics.hpp"
#include "replay/dispatch/event_router.hpp"
#include "replay/dispatch/handler_error_manager.hpp"
#include "replay/dispatch/invalid_event_quarantine.hpp"
#include "replay/dispatch/invalid_event_validator.hpp"

namespace lob::replay::dispatch {

class EventDispatcher : public IEventDispatcher {
public:
    explicit EventDispatcher(EventDispatchConfig config = {});

    [[nodiscard]] DispatchResult dispatch(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        const EventContext& context) override;

    [[nodiscard]] std::vector<DispatchResult> dispatch_batch(
        const std::vector<lob::ingestion::event_normalization::NormalizedMarketEvent>& events,
        const std::vector<EventContext>& contexts);

    [[nodiscard]] bool is_halted() const override {
        return halted_;
    }

    [[nodiscard]] DispatchMetricsSnapshot metrics() const override;

    void reset() override;

    [[nodiscard]] const EventDispatchConfig& config() const noexcept {
        return config_;
    }

    [[nodiscard]] EventHandlerRegistry& registry() noexcept {
        return registry_;
    }

    [[nodiscard]] const EventHandlerRegistry& registry() const noexcept {
        return registry_;
    }

    [[nodiscard]] EventRouter& router() noexcept {
        return router_;
    }

    [[nodiscard]] const EventRouter& router() const noexcept {
        return router_;
    }

    [[nodiscard]] BackPressureController& back_pressure() noexcept {
        return back_pressure_;
    }

    [[nodiscard]] const BackPressureController& back_pressure() const noexcept {
        return back_pressure_;
    }

    [[nodiscard]] HandlerErrorManager& error_manager() noexcept {
        return error_manager_;
    }

    [[nodiscard]] const HandlerErrorManager& error_manager() const noexcept {
        return error_manager_;
    }

    [[nodiscard]] InvalidEventQuarantine& quarantine() noexcept {
        return quarantine_;
    }

    [[nodiscard]] const InvalidEventQuarantine& quarantine() const noexcept {
        return quarantine_;
    }

    void set_halt_on_invalid_event(bool halt) noexcept {
        halt_on_invalid_event_ = halt;
    }

    [[nodiscard]] bool halt_on_invalid_event() const noexcept {
        return halt_on_invalid_event_;
    }

private:
    InvalidEventRecord build_quarantine_record(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        const EventContext& context,
        const std::string& error_code,
        const std::string& reason) const;

    EventDispatchConfig config_;
    EventHandlerRegistry registry_;
    EventRouter router_;
    InvalidEventValidator validator_;
    EventExecutionEngine execution_engine_;
    BackPressureController back_pressure_;
    EventProcessingMetrics metrics_;
    HandlerErrorManager error_manager_;
    InvalidEventQuarantine quarantine_;
    bool halted_{false};
    bool halt_on_invalid_event_{false};
};

} // namespace lob::replay::dispatch
