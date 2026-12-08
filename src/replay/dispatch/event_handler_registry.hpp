#pragma once

#include <array>
#include <cstddef>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/event_normalization/event_types.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

class EventHandlerRegistry {
public:
    static constexpr std::size_t kEventTypeCount = 6;

    explicit EventHandlerRegistry(bool fail_on_duplicate_handler_id = true);

    [[nodiscard]] lob::ingestion::sources::Result<void> register_handler(
        HandlerRegistration registration);

    [[nodiscard]] lob::ingestion::sources::Result<void> unregister_handler(
        const std::string& handler_id);

    [[nodiscard]] lob::ingestion::sources::Result<void> set_handler_enabled(
        const std::string& handler_id,
        bool enabled);

    [[nodiscard]] bool has_handler(const std::string& handler_id) const;

    [[nodiscard]] const std::vector<HandlerRegistration>& handlers_for_type(
        lob::ingestion::event_normalization::CanonicalEventType event_type) const;

    [[nodiscard]] std::vector<HandlerRegistration> list_handlers() const;

    [[nodiscard]] std::size_t size() const noexcept;

    void clear();

private:
    static std::size_t event_type_index(
        lob::ingestion::event_normalization::CanonicalEventType event_type) noexcept;

    void rebuild_index();

    bool fail_on_duplicate_handler_id_{true};
    std::unordered_map<std::string, HandlerRegistration> handlers_by_id_;
    std::array<std::vector<HandlerRegistration>, kEventTypeCount> indexed_handlers_;
};

} // namespace lob::replay::dispatch
