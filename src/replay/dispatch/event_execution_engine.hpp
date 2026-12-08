#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/dispatch/error_policy_manager.hpp"
#include "replay/dispatch/event_context.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

struct HandlerExecutionRecord {
    std::string handler_id;
    HandlerResult result;
    ErrorAction error_action{ErrorAction::Continue};
};

struct EventExecutionOutcome {
    std::vector<HandlerExecutionRecord> handler_records;
    std::uint32_t handlers_invoked{0};
    std::uint32_t handlers_succeeded{0};
    std::uint32_t handlers_failed{0};
    bool any_back_pressure_requested{false};
    bool halt_requested{false};
    bool quarantine_requested{false};
    std::uint64_t total_execution_time_ns{0};
    std::string first_error_message;
};

class EventExecutionEngine {
public:
    [[nodiscard]] EventExecutionOutcome execute(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event,
        const EventContext& context,
        const std::vector<HandlerRegistration>& handlers,
        ErrorPolicy error_policy) const;
};

} // namespace lob::replay::dispatch
