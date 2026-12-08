#include "replay/dispatch/event_execution_engine.hpp"

#include <chrono>
#include <exception>

#include "replay/dispatch/event_dispatch_interfaces.hpp"

namespace lob::replay::dispatch {

EventExecutionOutcome EventExecutionEngine::execute(
    const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
    const EventContext& context,
    const std::vector<HandlerRegistration>& handlers,
    ErrorPolicy error_policy) const {
    EventExecutionOutcome outcome;
    outcome.handler_records.reserve(handlers.size());

    const auto total_start = std::chrono::steady_clock::now();

    for (const auto& registration : handlers) {
        if (!registration.enabled || !registration.handler) {
            continue;
        }

        const bool pre_bp = registration.handler->is_back_pressured();
        const auto handler_start = std::chrono::steady_clock::now();
        HandlerResult result;

        try {
            result = registration.handler->handle_event(event, context);
        } catch (const std::exception& ex) {
            result = HandlerResult::failure(
                "HANDLER_EXCEPTION",
                ex.what(),
                HandlerErrorSeverity::Recoverable,
                0,
                registration.handler->is_back_pressured());
        } catch (...) {
            result = HandlerResult::failure(
                "HANDLER_UNKNOWN_EXCEPTION",
                "Unknown non-std exception thrown by event handler",
                HandlerErrorSeverity::Recoverable,
                0,
                registration.handler->is_back_pressured());
        }

        const auto handler_end = std::chrono::steady_clock::now();
        const auto elapsed_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(handler_end - handler_start)
                .count());
        result.execution_time_ns = elapsed_ns;

        if (pre_bp || registration.handler->is_back_pressured()) {
            result.back_pressure_requested = true;
        }

        if (result.back_pressure_requested) {
            outcome.any_back_pressure_requested = true;
        }

        ++outcome.handlers_invoked;
        const ErrorAction action = ErrorPolicyManager::evaluate(error_policy, result);

        if (result.ok) {
            ++outcome.handlers_succeeded;
        } else {
            ++outcome.handlers_failed;
            if (outcome.first_error_message.empty()) {
                outcome.first_error_message = result.error_message;
            }
        }

        outcome.handler_records.push_back(HandlerExecutionRecord{
            registration.handler_id,
            result,
            action
        });

        if (ErrorPolicyManager::should_halt_replay(action)) {
            outcome.halt_requested = true;
            break;
        }

        if (action == ErrorAction::QuarantineEvent) {
            outcome.quarantine_requested = true;
            break;
        }

        if (ErrorPolicyManager::should_stop_event_handlers(action)) {
            break;
        }
    }

    const auto total_end = std::chrono::steady_clock::now();
    outcome.total_execution_time_ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(total_end - total_start).count());

    return outcome;
}

} // namespace lob::replay::dispatch
