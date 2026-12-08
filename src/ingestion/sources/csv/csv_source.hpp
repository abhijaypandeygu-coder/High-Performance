#pragma once

#include <cstddef>
#include <cstdint>
#include <fstream>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/sources/config/source_config.hpp"
#include "ingestion/sources/interfaces/imarket_data_source.hpp"

namespace lob::ingestion::sources {

class CsvSource final : public IMarketDataSource {
public:
    CsvSource() = default;
    ~CsvSource() override;

    CsvSource(const CsvSource&) = delete;
    CsvSource& operator=(const CsvSource&) = delete;

    [[nodiscard]] SourceType type() const noexcept override { return SourceType::Csv; }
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
        std::optional<std::size_t> timestamp;
        std::optional<std::size_t> instrument;
        std::optional<std::size_t> price;
        std::optional<std::size_t> quantity;
        std::optional<std::size_t> side;
        std::optional<std::size_t> event_type;
        std::optional<std::size_t> order_id;
        std::optional<std::size_t> sequence;
    };

    Result<void> open_next_file();
    Result<void> parse_header_and_map_columns();
    bool read_logical_row(std::string& out_raw_row, bool& out_unclosed_quote);
    bool parse_row_fields(const std::string& raw_row, std::vector<std::string>& fields, std::string& err_msg) const;

    SourceConfig config_;
    std::vector<std::string> files_;
    std::size_t current_file_idx_{0};
    std::ifstream current_stream_;
    std::uint64_t current_file_line_{0};
    std::uint64_t total_row_index_{0};
    std::uint64_t batch_counter_{0};
    std::size_t expected_columns_{0};
    ColumnIndices col_indices_;

    std::vector<std::string> reusable_fields_;
    std::string reusable_raw_row_;

    SourceState state_{SourceState::Uninitialized};
    std::optional<SourceError> last_error_;
    SourceMetrics metrics_;
    bool stop_requested_{false};
};

} // namespace lob::ingestion::sources
