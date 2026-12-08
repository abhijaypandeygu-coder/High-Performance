#pragma once

#include <string>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/validation/engine/validation_context.hpp"
#include "ingestion/validation/engine/validation_report.hpp"

namespace lob::ingestion::validation {

class IValidationRule {
public:
    virtual ~IValidationRule() = default;

    [[nodiscard]] virtual std::string rule_id() const = 0;

    virtual void validate(const sources::RawMarketRecord& record,
                          const ValidationContext& context,
                          RecordValidationState& state,
                          ValidationReport& report) const = 0;
};

inline void add_validation_error(ValidationReport& report,
                                 const ValidationContext& context,
                                 ValidationError err) {
    if (!context.config.policies.collect_all_errors && !report.errors.empty()) {
        return;
    }
    bool has_cat = false;
    for (const auto& c : report.categories) {
        if (c == err.category) {
            has_cat = true;
            break;
        }
    }
    if (!has_cat) {
        report.categories.push_back(err.category);
    }
    report.errors.push_back(std::move(err));
}

} // namespace lob::ingestion::validation
