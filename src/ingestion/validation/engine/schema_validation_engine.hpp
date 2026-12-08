#pragma once

#include <memory>
#include <span>
#include <string>
#include <vector>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/validation/engine/validation_context.hpp"
#include "ingestion/validation/engine/validation_report.hpp"
#include "ingestion/validation/rules/ivalidation_rule.hpp"

namespace lob::ingestion::validation {

class SchemaValidationEngine {
public:
    SchemaValidationEngine();

    void register_rule(std::unique_ptr<IValidationRule> rule);
    void register_default_rules();

    [[nodiscard]] ValidationReport validate(const sources::RawMarketRecord& record,
                                            const ValidationContext& context,
                                            std::uint64_t record_index = 0) const;

    [[nodiscard]] BatchValidationReport validate_batch(
        std::span<const sources::RawMarketRecord> records,
        const ValidationContext& context,
        std::uint64_t starting_index = 0) const;

    [[nodiscard]] std::size_t rule_count() const noexcept { return rules_.size(); }

private:
    std::vector<std::unique_ptr<IValidationRule>> rules_;
};

} // namespace lob::ingestion::validation
