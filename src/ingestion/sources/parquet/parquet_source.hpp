#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/sources/config/source_config.hpp"
#include "ingestion/sources/interfaces/imarket_data_source.hpp"

namespace arrow {
class Array;
class DataType;
class RecordBatch;
class RecordBatchReader;
class Schema;
} // namespace arrow

namespace parquet::arrow {
class FileReader;
} // namespace parquet::arrow

namespace lob::ingestion::sources {

class ParquetSource final : public IMarketDataSource {
public:
    ParquetSource();
    ~ParquetSource() override;

    ParquetSource(const ParquetSource&) = delete;
    ParquetSource& operator=(const ParquetSource&) = delete;

    [[nodiscard]] SourceType type() const noexcept override { return SourceType::Parquet; }
    [[nodiscard]] const std::string& source_id() const noexcept override { return config_.source_id; }

    Result<void> initialize(const SourceConfig& config) override;
    Result<ReadBatchResult> read_batch(std::size_t batch_size) override;

    [[nodiscard]] bool has_more() const noexcept override;
    [[nodiscard]] SourceStatus status() const override;
    [[nodiscard]] SourceMetrics metrics() const override;

    void request_stop() noexcept override { stop_requested_ = true; }
    Result<void> close() override;

    [[nodiscard]] std::size_t current_file_index() const noexcept { return current_file_idx_; }
    [[nodiscard]] std::size_t total_files() const noexcept { return files_.size(); }

private:
    struct ColumnIndices {
        std::optional<int> timestamp;
        std::optional<int> instrument;
        std::optional<int> price;
        std::optional<int> quantity;
        std::optional<int> side;
        std::optional<int> event_type;
        std::optional<int> order_id;
        std::optional<int> sequence;
    };

    Result<void> open_next_file();
    Result<void> inspect_schema(const std::shared_ptr<arrow::Schema>& schema, const std::string& path);

    SourceConfig config_;
    std::vector<std::string> files_;
    std::size_t current_file_idx_{0};
    std::uint64_t current_file_row_{0};
    std::uint64_t total_row_index_{0};
    std::uint64_t batch_counter_{0};
    ColumnIndices col_indices_;
    TimestampPrecision ts_precision_{TimestampPrecision::Nanoseconds};

    std::unique_ptr<parquet::arrow::FileReader> arrow_reader_;
    std::shared_ptr<arrow::RecordBatchReader> batch_reader_;
    std::shared_ptr<arrow::RecordBatch> pending_batch_;
    std::int64_t pending_row_offset_{0};

    SourceState state_{SourceState::Uninitialized};
    std::optional<SourceError> last_error_;
    SourceMetrics metrics_;
    bool stop_requested_{false};
};

} // namespace lob::ingestion::sources
