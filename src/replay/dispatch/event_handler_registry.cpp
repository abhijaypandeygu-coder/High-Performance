#include "replay/dispatch/event_handler_registry.hpp"

#include <algorithm>
#include <utility>

#include "replay/dispatch/event_dispatch_interfaces.hpp"

namespace lob::replay::dispatch {

namespace {

using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::sources::ErrorCategory;
using lob::ingestion::sources::ErrorSeverity;
using lob::ingestion::sources::Result;
using lob::ingestion::sources::SourceError;

SourceError make_registry_error(std::string code, std::string message) {
    SourceError err;
    err.code = std::move(code);
    err.category = ErrorCategory::Configuration;
    err.severity = ErrorSeverity::ConfigurationIntervention;
    err.context = "EventHandlerRegistry";
    err.message = std::move(message);
    return err;
}

bool handler_registration_less(const HandlerRegistration& lhs, const HandlerRegistration& rhs) {
    if (lhs.priority != rhs.priority) {
        return lhs.priority < rhs.priority;
    }
    return lhs.handler_id < rhs.handler_id;
}

} // namespace

EventHandlerRegistry::EventHandlerRegistry(bool fail_on_duplicate_handler_id)
    : fail_on_duplicate_handler_id_(fail_on_duplicate_handler_id) {}

Result<void> EventHandlerRegistry::register_handler(HandlerRegistration registration) {
    if (registration.handler_id.empty()) {
        return Result<void>::failure(
            make_registry_error("INVALID_HANDLER_ID", "handler_id must not be empty"));
    }
    if (!registration.handler) {
        return Result<void>::failure(
            make_registry_error("NULL_HANDLER", "handler pointer must not be null for handler_id: " + registration.handler_id));
    }

    const auto it = handlers_by_id_.find(registration.handler_id);
    if (it != handlers_by_id_.end()) {
        if (fail_on_duplicate_handler_id_) {
            return Result<void>::failure(
                make_registry_error("DUPLICATE_HANDLER_ID",
                                    "Handler already registered with handler_id: " + registration.handler_id));
        }
    }

    if (registration.handler_name.empty()) {
        registration.handler_name = registration.handler->handler_name();
    }

    const std::string key = registration.handler_id;
    handlers_by_id_[key] = std::move(registration);
    rebuild_index();
    return Result<void>::success();
}

Result<void> EventHandlerRegistry::unregister_handler(const std::string& handler_id) {
    const auto it = handlers_by_id_.find(handler_id);
    if (it == handlers_by_id_.end()) {
        return Result<void>::failure(
            make_registry_error("HANDLER_NOT_FOUND", "No handler registered with handler_id: " + handler_id));
    }
    handlers_by_id_.erase(it);
    rebuild_index();
    return Result<void>::success();
}

Result<void> EventHandlerRegistry::set_handler_enabled(const std::string& handler_id, bool enabled) {
    const auto it = handlers_by_id_.find(handler_id);
    if (it == handlers_by_id_.end()) {
        return Result<void>::failure(
            make_registry_error("HANDLER_NOT_FOUND", "No handler registered with handler_id: " + handler_id));
    }
    it->second.enabled = enabled;
    rebuild_index();
    return Result<void>::success();
}

bool EventHandlerRegistry::has_handler(const std::string& handler_id) const {
    return handlers_by_id_.find(handler_id) != handlers_by_id_.end();
}

const std::vector<HandlerRegistration>& EventHandlerRegistry::handlers_for_type(
    CanonicalEventType event_type) const {
    static const std::vector<HandlerRegistration> kEmpty;
    const auto idx = event_type_index(event_type);
    if (idx >= kEventTypeCount) {
        return kEmpty;
    }
    return indexed_handlers_[idx];
}

std::vector<HandlerRegistration> EventHandlerRegistry::list_handlers() const {
    std::vector<HandlerRegistration> result;
    result.reserve(handlers_by_id_.size());
    for (const auto& [id, reg] : handlers_by_id_) {
        result.push_back(reg);
    }
    std::sort(result.begin(), result.end(), handler_registration_less);
    return result;
}

std::size_t EventHandlerRegistry::size() const noexcept {
    return handlers_by_id_.size();
}

void EventHandlerRegistry::clear() {
    handlers_by_id_.clear();
    for (auto& bucket : indexed_handlers_) {
        bucket.clear();
    }
}

std::size_t EventHandlerRegistry::event_type_index(CanonicalEventType event_type) noexcept {
    switch (event_type) {
        case CanonicalEventType::AddOrder: return 0;
        case CanonicalEventType::CancelOrder: return 1;
        case CanonicalEventType::ModifyOrder: return 2;
        case CanonicalEventType::Trade: return 3;
        case CanonicalEventType::DepthSnapshot: return 4;
        case CanonicalEventType::Unknown: return 5;
    }
    return 5;
}

void EventHandlerRegistry::rebuild_index() {
    for (auto& bucket : indexed_handlers_) {
        bucket.clear();
    }

    for (const auto& [id, reg] : handlers_by_id_) {
        if (!reg.enabled) {
            continue;
        }
        std::array<bool, kEventTypeCount> added{};
        for (const auto event_type : reg.subscribed_types) {
            const auto idx = event_type_index(event_type);
            if (idx < kEventTypeCount && !added[idx]) {
                indexed_handlers_[idx].push_back(reg);
                added[idx] = true;
            }
        }
    }

    for (auto& bucket : indexed_handlers_) {
        std::sort(bucket.begin(), bucket.end(), handler_registration_less);
    }
}

} // namespace lob::replay::dispatch
