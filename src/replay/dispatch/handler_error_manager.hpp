#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

struct HandlerErrorRecord {
    std::string event_id;
    std::uint64_t replay_sequence{0};
    std::string handler_id;
    std::string error_code;
    std::string error_message;
    HandlerErrorSeverity severity{HandlerErrorSeverity::Recoverable};
    std::int64_t timestamp_ns{0};
};

class HandlerErrorManager {
public:
    void record_error(HandlerErrorRecord record);

    void record_error(const std::string& event_id,
                      std::uint64_t replay_sequence,
                      const std::string& handler_id,
                      const HandlerResult& result,
                      std::int64_t timestamp_ns);

    [[nodiscard]] const std::vector<HandlerErrorRecord>& errors() const noexcept {
        return errors_;
    }

    [[nodiscard]] std::size_t error_count() const noexcept {
        return errors_.size();
    }

    [[nodiscard]] bool has_fatal_error() const noexcept {
        return has_fatal_error_;
    }

    void clear() noexcept;

private:
    std::vector<HandlerErrorRecord> errors_;
    bool has_fatal_error_{false};
};

} // namespace lob::replay::dispatch
