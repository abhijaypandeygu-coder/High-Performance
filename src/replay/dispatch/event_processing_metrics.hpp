#pragma once

#include <cstdint>
#include <map>
#include <string>

#include "ingestion/event_normalization/event_types.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

class EventProcessingMetrics {
public:
    void record_received() noexcept;
    void record_dispatched() noexcept;
    void record_succeeded() noexcept;
    void record_failed() noexcept;
    void record_quarantined() noexcept;
    void record_unhandled() noexcept;
    void record_back_pressure() noexcept;

    void record_event_type(lob::ingestion::event_normalization::CanonicalEventType event_type);
    void record_handler_invocation(const std::string& handler_id,
                                   bool ok,
                                   std::uint64_t duration_ns);
    void record_dispatch_duration_ns(std::uint64_t duration_ns) noexcept;

    [[nodiscard]] DispatchMetricsSnapshot snapshot() const;
    void reset();

private:
    std::uint64_t total_received_{0};
    std::uint64_t total_dispatched_{0};
    std::uint64_t total_succeeded_{0};
    std::uint64_t total_failed_{0};
    std::uint64_t total_quarantined_{0};
    std::uint64_t total_unhandled_{0};
    std::uint64_t back_pressure_events_{0};
    std::map<std::string, std::uint64_t> counts_by_event_type_;
    std::map<std::string, std::uint64_t> counts_by_handler_;
    std::uint64_t total_dispatch_time_ns_{0};
    std::uint64_t max_dispatch_time_ns_{0};
    std::uint64_t duration_samples_{0};
};

} // namespace lob::replay::dispatch
