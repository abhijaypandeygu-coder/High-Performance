#pragma once

#include "ingestion/validation/rules/ivalidation_rule.hpp"

namespace lob::ingestion::validation {

class TickSizeRule final : public IValidationRule {
public:
    [[nodiscard]] std::string rule_id() const override { return "tick_size_rule"; }

    void validate(const sources::RawMarketRecord& record,
                  const ValidationContext& context,
                  RecordValidationState& state,
                  ValidationReport& report) const override;
};

} // namespace lob::ingestion::validation
