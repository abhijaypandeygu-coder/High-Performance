#pragma once

#include <cstddef>
#include <string>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/sources/common/source_metrics.hpp"
#include "ingestion/sources/common/source_status.hpp"
#include "ingestion/sources/interfaces/source_types.hpp"

namespace lob::ingestion::sources {

struct SourceConfig;

class IMarketDataSource {
public:
    virtual ~IMarketDataSource() = default;

    [[nodiscard]] virtual SourceType type() const noexcept = 0;
    [[nodiscard]] virtual const std::string& source_id() const noexcept = 0;

    virtual Result<void> initialize(const SourceConfig& config) = 0;
    virtual Result<ReadBatchResult> read_batch(std::size_t batch_size) = 0;

    [[nodiscard]] virtual bool has_more() const noexcept = 0;
    [[nodiscard]] virtual SourceStatus status() const = 0;
    [[nodiscard]] virtual SourceMetrics metrics() const = 0;

    virtual void request_stop() noexcept = 0;
    virtual Result<void> close() = 0;
};

} // namespace lob::ingestion::sources
