#include "replay/dispatch/event_router.hpp"

#include <variant>

namespace lob::replay::dispatch {

namespace {

using lob::ingestion::event_normalization::AddOrderEvent;
using lob::ingestion::event_normalization::CancelOrderEvent;
using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::DepthSnapshotEvent;
using lob::ingestion::event_normalization::ModifyOrderEvent;
using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::ingestion::event_normalization::TradeEvent;

} // namespace

EventRouter::EventRouter(const EventHandlerRegistry& registry, bool enable_validation)
    : registry_(registry), enable_validation_(enable_validation) {}

bool EventRouter::payload_matches_event_type(const NormalizedMarketEvent& event) noexcept {
    switch (event.event_type) {
        case CanonicalEventType::AddOrder:
            return std::holds_alternative<AddOrderEvent>(event.payload);
        case CanonicalEventType::CancelOrder:
            return std::holds_alternative<CancelOrderEvent>(event.payload);
        case CanonicalEventType::ModifyOrder:
            return std::holds_alternative<ModifyOrderEvent>(event.payload);
        case CanonicalEventType::Trade:
            return std::holds_alternative<TradeEvent>(event.payload);
        case CanonicalEventType::DepthSnapshot:
            return std::holds_alternative<DepthSnapshotEvent>(event.payload);
        case CanonicalEventType::Unknown:
            return false;
    }
    return false;
}

RouteResult EventRouter::route(const NormalizedMarketEvent& event) {
    RouteResult result;

    if (enable_validation_ && !payload_matches_event_type(event)) {
        result.valid = false;
        result.error_code = "PAYLOAD_TYPE_MISMATCH";
        result.error_message = "NormalizedMarketEvent event_type (" +
                               to_string(event.event_type) +
                               ") does not match payload variant index " +
                               std::to_string(event.payload.index());
        return result;
    }

    const auto& matched = registry_.handlers_for_type(event.event_type);
    if (matched.empty()) {
        result.unhandled = true;
        unhandled_counts_[event.event_type]++;
        total_unhandled_++;
        return result;
    }

    result.handlers = matched;
    return result;
}

const std::map<CanonicalEventType, std::uint64_t>& EventRouter::unhandled_counts() const noexcept {
    return unhandled_counts_;
}

std::uint64_t EventRouter::total_unhandled() const noexcept {
    return total_unhandled_;
}

void EventRouter::reset_stats() {
    unhandled_counts_.clear();
    total_unhandled_ = 0;
}

} // namespace lob::replay::dispatch
