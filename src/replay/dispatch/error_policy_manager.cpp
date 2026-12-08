#include "replay/dispatch/error_policy_manager.hpp"

namespace lob::replay::dispatch {

ErrorAction ErrorPolicyManager::evaluate(ErrorPolicy policy, const HandlerResult& result) noexcept {
    if (result.ok) {
        return ErrorAction::Continue;
    }

    if (result.severity == HandlerErrorSeverity::Fatal) {
        return ErrorAction::HaltReplay;
    }

    switch (policy) {
        case ErrorPolicy::FailFast:
            return ErrorAction::HaltReplay;
        case ErrorPolicy::QuarantineAndContinue:
            return ErrorAction::QuarantineEvent;
        case ErrorPolicy::SkipAndLog:
            return ErrorAction::SkipEvent;
    }

    return ErrorAction::HaltReplay;
}

} // namespace lob::replay::dispatch
