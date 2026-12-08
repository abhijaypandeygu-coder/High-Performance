#pragma once

#include <string>
#include <unordered_map>

#include "ingestion/sequence_integrity/sequence_config.hpp"
#include "ingestion/sequence_integrity/sequence_scope.hpp"
#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/sources/common/source_error.hpp"

namespace lob::ingestion::sequence_integrity {

class SequenceScopeResolver {
public:
    SequenceScopeResolver() = default;

    [[nodiscard]] sources::Result<SequenceScopeKey> resolve(
        const sources::RawMarketRecord& record,
        const SequencePolicy& policy) const;

    [[nodiscard]] sources::Result<SequenceScopeKey> resolve(
        const sources::RawMarketRecord& record,
        const std::unordered_map<std::string, std::string>& extra_metadata,
        const SequencePolicy& policy) const;
};

} // namespace lob::ingestion::sequence_integrity
