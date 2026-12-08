#pragma once

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/sources/common/source_metrics.hpp"
#include "ingestion/sources/common/source_status.hpp"
#include "ingestion/sources/config/source_config.hpp"
#include "ingestion/sources/interfaces/imarket_data_source.hpp"

namespace lob::ingestion::sources {

using SourceFactory = std::function<std::unique_ptr<IMarketDataSource>(const SourceConfig&)>;
using BatchConsumer = std::function<bool(const std::string& source_id, const ReadBatchResult& batch)>;

class SourceRegistry {
public:
    SourceRegistry() = default;
    ~SourceRegistry();

    SourceRegistry(const SourceRegistry&) = delete;
    SourceRegistry& operator=(const SourceRegistry&) = delete;

    void register_factory(SourceType type, SourceFactory factory);

    Result<void> register_source(std::unique_ptr<IMarketDataSource> source, SourceConfig config);
    Result<void> register_from_config(const MultiSourceConfig& multi_config);

    Result<void> initialize_all();
    Result<void> close_all();

    Result<void> run_sequential(const BatchConsumer& consumer);

    [[nodiscard]] bool has_source(const std::string& source_id) const;
    [[nodiscard]] std::vector<std::string> source_ids() const;
    [[nodiscard]] Result<SourceStatus> status(const std::string& source_id) const;
    [[nodiscard]] Result<SourceMetrics> metrics(const std::string& source_id) const;
    [[nodiscard]] std::vector<SourceMetrics> all_metrics() const;
    [[nodiscard]] const std::vector<SourceError>& session_errors() const noexcept;

private:
    struct RegisteredSource {
        SourceConfig config;
        std::unique_ptr<IMarketDataSource> instance;
        std::size_t registration_order{0};
    };

    std::unordered_map<SourceType, SourceFactory> factories_;
    std::vector<RegisteredSource> sources_;
    std::unordered_map<std::string, std::size_t> index_by_id_;
    std::vector<SourceError> session_errors_;
};

} // namespace lob::ingestion::sources
