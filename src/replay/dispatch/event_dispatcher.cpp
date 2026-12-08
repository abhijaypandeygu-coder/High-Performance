#include "replay/dispatch/event_dispatcher.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>

namespace lob::replay::dispatch {

namespace {

using lob::ingestion::event_normalization::NormalizedMarketEvent;

std::int64_t extract_event_timestamp_ns(const NormalizedMarketEvent& event,
                                        const EventContext& context) {
    if (event.timestamps.exchange_timestamp.epoch_nanoseconds.has_value() &&
        *event.timestamps.exchange_timestamp.epoch_nanoseconds > 0) {
        return *event.timestamps.exchange_timestamp.epoch_nanoseconds;
    }
    if (event.timestamps.receive_timestamp.epoch_nanoseconds.has_value() &&
        *event.timestamps.receive_timestamp.epoch_nanoseconds > 0) {
        return *event.timestamps.receive_timestamp.epoch_nanoseconds;
    }
    if (event.primary_event_time_ns.has_value() && *event.primary_event_time_ns > 0) {
        return *event.primary_event_time_ns;
    }
    return context.event_time_ns;
}

} // namespace

EventDispatcher::EventDispatcher(EventDispatchConfig config)
    : config_(std::move(config)),
      registry_(config_.fail_on_duplicate_handler_id),
      router_(registry_, config_.enable_validation),
      back_pressure_(config_),
      quarantine_(config_.quarantine_directory, config_.run_id) {}

InvalidEventRecord EventDispatcher::build_quarantine_record(
    const NormalizedMarketEvent& event,
    const EventContext& context,
    const std::string& error_code,
    const std::string& reason) const {
    InvalidEventRecord rec;
    rec.event_id = event.event_id;
    rec.replay_sequence = context.replay_sequence;
    rec.instrument_id = !event.instrument_id.empty()
                            ? event.instrument_id
                            : (!event.symbol.empty() ? event.symbol : context.instrument_id);
    rec.event_type = event.event_type;
    rec.timestamp_ns = extract_event_timestamp_ns(event, context);
    rec.failure_reason = reason;
    rec.error_code = error_code;
    rec.source_id = !event.source.source_id.empty() ? event.source.source_id : context.source_id;

    nlohmann::json payload_summary{
        {"event_id", event.event_id},
        {"instrument_id", event.instrument_id},
        {"symbol", event.symbol},
        {"venue_id", event.venue_id},
        {"event_type", lob::ingestion::event_normalization::to_string(event.event_type)},
        {"replay_sequence", context.replay_sequence}
    };
    rec.raw_payload_json = payload_summary.dump();
    return rec;
}

DispatchResult EventDispatcher::dispatch(const NormalizedMarketEvent& event,
                                         const EventContext& context) {
    const auto start = std::chrono::steady_clock::now();

    DispatchResult result;
    result.event_id = event.event_id;
    result.replay_sequence = context.replay_sequence;
    result.back_pressure_state = back_pressure_.current_state();

    auto finalize = [&]() -> DispatchResult {
        const auto end = std::chrono::steady_clock::now();
        const auto elapsed_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count());
        result.total_dispatch_time_ns = elapsed_ns;
        metrics_.record_dispatch_duration_ns(elapsed_ns);
        return result;
    };

    if (halted_) {
        result.status = DispatchStatus::Halted;
        result.error_message = "EventDispatcher is halted";
        return result;
    }

    metrics_.record_received();
    metrics_.record_event_type(event.event_type);

    const auto bp_state = back_pressure_.evaluate(
        back_pressure_.current_queue_depth(),
        back_pressure_.any_handler_back_pressured());
    result.back_pressure_state = bp_state;

    if (back_pressure_.should_block()) {
        metrics_.record_back_pressure();
        if (config_.back_pressure_policy == BackPressurePolicy::FailFast) {
            halted_ = true;
        }
        result.status = DispatchStatus::BackPressureBlocked;
        result.error_message = "Dispatch blocked due to back-pressure";
        return finalize();
    }

    if (config_.enable_validation) {
        const auto validation = validator_.validate(event);
        if (!validation.valid) {
            const auto rec = build_quarantine_record(
                event, context, validation.error_code, validation.reason);
            (void)quarantine_.quarantine(rec);
            metrics_.record_quarantined();
            result.status = DispatchStatus::InvalidEventQuarantined;
            result.quarantined = true;
            result.error_message = validation.reason;
            if (halt_on_invalid_event_) {
                halted_ = true;
            }
            return finalize();
        }
    }

    const auto route_res = router_.route(event);
    if (!route_res.valid) {
        const auto rec = build_quarantine_record(
            event, context, route_res.error_code, route_res.error_message);
        (void)quarantine_.quarantine(rec);
        metrics_.record_quarantined();
        result.status = DispatchStatus::InvalidEventQuarantined;
        result.quarantined = true;
        result.error_message = route_res.error_message;
        if (halt_on_invalid_event_) {
            halted_ = true;
        }
        return finalize();
    }

    if (route_res.handlers.empty()) {
        metrics_.record_unhandled();
        if (config_.allow_unhandled_events) {
            metrics_.record_succeeded();
            result.status = DispatchStatus::Success;
        } else {
            result.status = DispatchStatus::NoHandlerRegistered;
            result.error_message = "No handler registered for event type";
        }
        return finalize();
    }

    metrics_.record_dispatched();

    EventContext exec_ctx = context;
    exec_ctx.back_pressure_state = bp_state;

    const auto outcome = execution_engine_.execute(
        event, exec_ctx, route_res.handlers, config_.error_policy);

    for (const auto& rec : outcome.handler_records) {
        metrics_.record_handler_invocation(
            rec.handler_id, rec.result.ok, rec.result.execution_time_ns);
        back_pressure_.signal_handler_back_pressure(
            rec.handler_id, rec.result.back_pressure_requested);
        if (!rec.result.ok) {
            error_manager_.record_error(
                event.event_id,
                context.replay_sequence,
                rec.handler_id,
                rec.result,
                extract_event_timestamp_ns(event, context));
        }
    }

    result.handlers_invoked = outcome.handlers_invoked;
    result.handlers_succeeded = outcome.handlers_succeeded;
    result.handlers_failed = outcome.handlers_failed;
    result.back_pressure_state = back_pressure_.current_state();

    if (outcome.any_back_pressure_requested) {
        metrics_.record_back_pressure();
    }

    if (outcome.handlers_failed > 0) {
        metrics_.record_failed();
        result.error_message = outcome.first_error_message;
        if (outcome.quarantine_requested) {
            const auto rec = build_quarantine_record(
                event, context, "HANDLER_ERROR", outcome.first_error_message);
            (void)quarantine_.quarantine(rec);
            metrics_.record_quarantined();
            result.quarantined = true;
        }
        if (outcome.halt_requested) {
            halted_ = true;
        }
        result.status = DispatchStatus::HandlerFailed;
    } else {
        metrics_.record_succeeded();
        result.status = DispatchStatus::Success;
    }

    return finalize();
}

std::vector<DispatchResult> EventDispatcher::dispatch_batch(
    const std::vector<NormalizedMarketEvent>& events,
    const std::vector<EventContext>& contexts) {
    std::vector<DispatchResult> results;
    results.reserve(events.size());
    for (std::size_t i = 0; i < events.size(); ++i) {
        EventContext ctx;
        if (i < contexts.size()) {
            ctx = contexts[i];
        } else {
            ctx.replay_sequence = static_cast<std::uint64_t>(i + 1);
        }
        results.push_back(dispatch(events[i], ctx));
    }
    return results;
}

DispatchMetricsSnapshot EventDispatcher::metrics() const {
    return metrics_.snapshot();
}

void EventDispatcher::reset() {
    halted_ = false;
    router_.reset_stats();
    back_pressure_.reset();
    metrics_.reset();
    error_manager_.clear();
    quarantine_.reset();
    for (const auto& reg : registry_.list_handlers()) {
        if (reg.handler) {
            reg.handler->reset();
        }
    }
}

} // namespace lob::replay::dispatch
