#include "replay/dispatch/handler_error_manager.hpp"

#include <utility>

namespace lob::replay::dispatch {

void HandlerErrorManager::record_error(HandlerErrorRecord record) {
    if (record.severity == HandlerErrorSeverity::Fatal) {
        has_fatal_error_ = true;
    }
    errors_.push_back(std::move(record));
}

void HandlerErrorManager::record_error(const std::string& event_id,
                                       std::uint64_t replay_sequence,
                                       const std::string& handler_id,
                                       const HandlerResult& result,
                                       std::int64_t timestamp_ns) {
    HandlerErrorRecord record;
    record.event_id = event_id;
    record.replay_sequence = replay_sequence;
    record.handler_id = handler_id;
    record.error_code = result.error_code;
    record.error_message = result.error_message;
    record.severity = result.severity;
    record.timestamp_ns = timestamp_ns;
    record_error(std::move(record));
}

void HandlerErrorManager::clear() noexcept {
    errors_.clear();
    has_fatal_error_ = false;
}

} // namespace lob::replay::dispatch
