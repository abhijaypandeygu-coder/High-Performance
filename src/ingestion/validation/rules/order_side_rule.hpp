#pragma once

#include "ingestion/validation/rules/ivalidation_rule.hpp"

namespace lob::ingestion::validation {

class OrderSideRule final : public IValidationRule {
public:
    [[nodiscard]] std::string rule_id() const override { return "order_side_rule"; }

    void validate(const sources::RawMarketRecord& record,
                  const ValidationContext& context,
                  RecordValidationState& state,
                  ValidationReport& report) const override;
};

} // namespace lob::ingestion::validation
