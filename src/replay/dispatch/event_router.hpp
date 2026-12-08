#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"
#include "replay/dispatch/event_handler_registry.hpp"

namespace lob::replay::dispatch {

struct RouteResult {
    bool valid{true};
    std::string error_code;
    std::string error_message;
    std::vector<HandlerRegistration> handlers;
    bool unhandled{false};
};

class EventRouter {
public:
    explicit EventRouter(const EventHandlerRegistry& registry, bool enable_validation = true);

    [[nodiscard]] static bool payload_matches_event_type(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event) noexcept;

    [[nodiscard]] RouteResult route(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event);

    [[nodiscard]] const std::map<lob::ingestion::event_normalization::CanonicalEventType, std::uint64_t>&
    unhandled_counts() const noexcept;

    [[nodiscard]] std::uint64_t total_unhandled() const noexcept;

    void reset_stats();

private:
    const EventHandlerRegistry& registry_;
    bool enable_validation_{true};
    std::map<lob::ingestion::event_normalization::CanonicalEventType, std::uint64_t> unhandled_counts_;
    std::uint64_t total_unhandled_{0};
};

} // namespace lob::replay::dispatch
