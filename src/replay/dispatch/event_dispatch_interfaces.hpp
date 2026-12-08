#pragma once

#include <cstddef>
#include <string>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "replay/dispatch/event_context.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

class IEventHandler {
public:
    virtual ~IEventHandler() = default;

    [[nodiscard]] virtual std::string handler_id() const = 0;
    [[nodiscard]] virtual std::string handler_name() const = 0;

    [[nodiscard]] virtual HandlerResult handle_event(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        const EventContext& context) = 0;

    [[nodiscard]] virtual bool is_back_pressured() const {
        return false;
    }

    virtual void reset() {}
};

class IEventDispatcher {
public:
    virtual ~IEventDispatcher() = default;

    [[nodiscard]] virtual DispatchResult dispatch(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        const EventContext& context) = 0;

    [[nodiscard]] virtual bool is_halted() const = 0;
    [[nodiscard]] virtual DispatchMetricsSnapshot metrics() const = 0;
    virtual void reset() = 0;
};

class IBackPressureController {
public:
    virtual ~IBackPressureController() = default;

    [[nodiscard]] virtual BackPressureState evaluate(
        std::size_t current_queue_depth,
        bool handler_back_pressured) = 0;

    [[nodiscard]] virtual BackPressureState current_state() const = 0;
    virtual void reset() = 0;
};

class IInvalidEventQuarantine {
public:
    virtual ~IInvalidEventQuarantine() = default;

    [[nodiscard]] virtual lob::ingestion::sources::Result<void> quarantine(
        const InvalidEventRecord& record) = 0;

    [[nodiscard]] virtual QuarantineSummary summary() const = 0;

    [[nodiscard]] virtual lob::ingestion::sources::Result<void> flush() = 0;
};

} // namespace lob::replay::dispatch
