#pragma once

#include "ingestion/validation/rules/ivalidation_rule.hpp"

namespace lob::ingestion::validation {

class PriceQuantityRule final : public IValidationRule {
public:
    [[nodiscard]] std::string rule_id() const override { return "price_quantity_rule"; }

    void validate(const sources::RawMarketRecord& record,
                  const ValidationContext& context,
                  RecordValidationState& state,
                  ValidationReport& report) const override;
};

} // namespace lob::ingestion::validation
