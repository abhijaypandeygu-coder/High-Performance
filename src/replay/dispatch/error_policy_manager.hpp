#pragma once

#include <string>

#include "replay/dispatch/event_dispatch_types.hpp"

namespace lob::replay::dispatch {

enum class ErrorAction {
    Continue,
    SkipEvent,
    QuarantineEvent,
    HaltReplay
};

inline std::string to_string(ErrorAction action) {
    switch (action) {
        case ErrorAction::Continue: return "Continue";
        case ErrorAction::SkipEvent: return "SkipEvent";
        case ErrorAction::QuarantineEvent: return "QuarantineEvent";
        case ErrorAction::HaltReplay: return "HaltReplay";
    }
    return "Unknown";
}

class ErrorPolicyManager {
public:
    [[nodiscard]] static ErrorAction evaluate(ErrorPolicy policy, const HandlerResult& result) noexcept;

    [[nodiscard]] static bool should_halt_replay(ErrorAction action) noexcept {
        return action == ErrorAction::HaltReplay;
    }

    [[nodiscard]] static bool should_stop_event_handlers(ErrorAction action) noexcept {
        return action == ErrorAction::HaltReplay ||
               action == ErrorAction::QuarantineEvent ||
               action == ErrorAction::SkipEvent;
    }
};

} // namespace lob::replay::dispatch
