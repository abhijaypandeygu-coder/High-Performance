#pragma once

#include <string>
#include <utility>

#include "ingestion/event_normalization/normalized_event.hpp"

namespace lob::replay::dispatch {

struct ValidationOutcome {
    bool valid{true};
    std::string error_code;
    std::string reason;

    [[nodiscard]] static ValidationOutcome ok() {
        return ValidationOutcome{true, {}, {}};
    }

    [[nodiscard]] static ValidationOutcome fail(std::string code, std::string msg) {
        return ValidationOutcome{false, std::move(code), std::move(msg)};
    }
};

class InvalidEventValidator {
public:
    [[nodiscard]] ValidationOutcome validate(
        const lob::ingestion::event_normalization::NormalizedMarketEvent& event) const;
};

} // namespace lob::replay::dispatch
