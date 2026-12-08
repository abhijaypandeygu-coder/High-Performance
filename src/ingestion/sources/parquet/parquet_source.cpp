#include "ingestion/sources/parquet/parquet_source.hpp"

#ifdef LOB_HAS_PARQUET

#include <algorithm>
#include <cctype>
#include <chrono>
#include <filesystem>

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/reader.h>
#include <parquet/properties.h>

namespace lob::ingestion::sources {

namespace {

namespace fs = std::filesystem;

std::int64_t now_epoch_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

std::string to_lower_ascii(std::string s) {
    for (char& c : s) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return s;
}

SourceError make_parquet_error(std::string code,
                               ErrorCategory category,
                               ErrorSeverity severity,
                               const std::string& source_id,
                               const std::string& context,
                               std::optional<std::uint64_t> batch_idx,
                               std::optional<std::uint64_t> record_idx,
                               std::string message) {
    return SourceError{
        std::move(code), category, severity, source_id, context,
        batch_idx, record_idx, std::move(message)
    };
}

bool is_supported_scalar_type(arrow::Type::type t) {
    switch (t) {
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::INT64:
        case arrow::Type::UINT8:
        case arrow::Type::UINT16:
        case arrow::Type::UINT32:
        case arrow::Type::UINT64:
        case arrow::Type::FLOAT:
        case arrow::Type::DOUBLE:
        case arrow::Type::STRING:
        case arrow::Type::LARGE_STRING:
        case arrow::Type::TIMESTAMP:
        case arrow::Type::DECIMAL128:
            return true;
        default:
            return false;
    }
}

TimestampPrecision map_arrow_time_unit(arrow::TimeUnit::type unit) {
    switch (unit) {
        case arrow::TimeUnit::SECOND: return TimestampPrecision::Seconds;
        case arrow::TimeUnit::MILLI: return TimestampPrecision::Milliseconds;
        case arrow::TimeUnit::MICRO: return TimestampPrecision::Microseconds;
        case arrow::TimeUnit::NANO: return TimestampPrecision::Nanoseconds;
    }
    return TimestampPrecision::Unknown;
}

std::optional<std::string> extract_string_value(const arrow::Array& arr, std::int64_t row) {
    if (arr.IsNull(row)) {
        return std::nullopt;
    }
    switch (arr.type_id()) {
        case arrow::Type::STRING:
            return std::string(static_cast<const arrow::StringArray&>(arr).GetView(row));
        case arrow::Type::LARGE_STRING:
            return std::string(static_cast<const arrow::LargeStringArray&>(arr).GetView(row));
        case arrow::Type::INT64:
            return std::to_string(static_cast<const arrow::Int64Array&>(arr).Value(row));
        case arrow::Type::INT32:
            return std::to_string(static_cast<const arrow::Int32Array&>(arr).Value(row));
        case arrow::Type::UINT64:
            return std::to_string(static_cast<const arrow::UInt64Array&>(arr).Value(row));
        case arrow::Type::UINT32:
            return std::to_string(static_cast<const arrow::UInt32Array&>(arr).Value(row));
        case arrow::Type::DOUBLE:
            return std::to_string(static_cast<const arrow::DoubleArray&>(arr).Value(row));
        case arrow::Type::FLOAT:
            return std::to_string(static_cast<const arrow::FloatArray&>(arr).Value(row));
        case arrow::Type::DECIMAL128:
            return static_cast<const arrow::Decimal128Array&>(arr).FormatValue(row);
        default:
            return std::nullopt;
    }
}

std::optional<std::int64_t> extract_i64_value(const arrow::Array& arr, std::int64_t row) {
    if (arr.IsNull(row)) {
        return std::nullopt;
    }
    switch (arr.type_id()) {
        case arrow::Type::INT64:
            return static_cast<const arrow::Int64Array&>(arr).Value(row);
        case arrow::Type::INT32:
            return static_cast<std::int64_t>(static_cast<const arrow::Int32Array&>(arr).Value(row));
        case arrow::Type::UINT64:
            return static_cast<std::int64_t>(static_cast<const arrow::UInt64Array&>(arr).Value(row));
        case arrow::Type::UINT32:
            return static_cast<std::int64_t>(static_cast<const arrow::UInt32Array&>(arr).Value(row));
        case arrow::Type::TIMESTAMP:
            return static_cast<const arrow::TimestampArray&>(arr).Value(row);
        default:
            return std::nullopt;
    }
}

std::optional<std::uint64_t> extract_u64_value(const arrow::Array& arr, std::int64_t row) {
    if (arr.IsNull(row)) {
        return std::nullopt;
    }
    switch (arr.type_id()) {
        case arrow::Type::UINT64:
            return static_cast<const arrow::UInt64Array&>(arr).Value(row);
        case arrow::Type::UINT32:
            return static_cast<std::uint64_t>(static_cast<const arrow::UInt32Array&>(arr).Value(row));
        case arrow::Type::INT64: {
            auto v = static_cast<const arrow::Int64Array&>(arr).Value(row);
            return v >= 0 ? std::optional<std::uint64_t>(static_cast<std::uint64_t>(v)) : std::nullopt;
        }
        case arrow::Type::INT32: {
            auto v = static_cast<const arrow::Int32Array&>(arr).Value(row);
            return v >= 0 ? std::optional<std::uint64_t>(static_cast<std::uint64_t>(v)) : std::nullopt;
        }
        default:
            return std::nullopt;
    }
}

} // namespace

ParquetSource::ParquetSource() = default;

ParquetSource::~ParquetSource() {
    (void)close();
}

Result<void> ParquetSource::initialize(const SourceConfig& config) {
    const auto t0 = std::chrono::steady_clock::now();
    (void)close();

    config_ = config;
    stop_requested_ = false;
    files_.clear();
    current_file_idx_ = 0;
    current_file_row_ = 0;
    total_row_index_ = 0;
    batch_counter_ = 0;
    last_error_.reset();
    metrics_ = SourceMetrics{};
    metrics_.source_id = config_.source_id;

    std::error_code ec;
    const fs::path target(config_.path);
    if (!fs::exists(target, ec)) {
        auto err = make_parquet_error(
            "PARQUET_MISSING_PATH", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "Parquet path does not exist: " + config_.path);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (fs::is_regular_file(target, ec)) {
        files_.push_back(target.string());
    } else if (fs::is_directory(target, ec)) {
        for (const auto& entry : fs::recursive_directory_iterator(target, ec)) {
            if (entry.is_regular_file(ec) && to_lower_ascii(entry.path().extension().string()) == ".parquet") {
                files_.push_back(entry.path().string());
            }
        }
        std::sort(files_.begin(), files_.end());
    } else {
        auto err = make_parquet_error(
            "PARQUET_INVALID_PATH", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "Parquet path is neither file nor directory: " + config_.path);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (files_.empty()) {
        auto err = make_parquet_error(
            "PARQUET_NO_FILES", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "No Parquet files found at: " + config_.path);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    auto open_res = open_next_file();
    if (!open_res.ok()) {
        return open_res;
    }

    state_ = SourceState::Initialized;
    const auto t1 = std::chrono::steady_clock::now();
    metrics_.initialization_duration_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count();
    return Result<void>::success();
}

Result<void> ParquetSource::open_next_file() {
    arrow_reader_.reset();
    batch_reader_.reset();
    pending_batch_.reset();
    pending_row_offset_ = 0;
    current_file_row_ = 0;

    if (current_file_idx_ >= files_.size()) {
        return Result<void>::success();
    }

    const std::string& path = files_[current_file_idx_];
    std::error_code ec;
    const auto fsize = fs::file_size(path, ec);
    if (!ec) {
        metrics_.total_bytes_read += fsize;
    }

    auto infile_res = arrow::io::ReadableFile::Open(path, arrow::default_memory_pool());
    if (!infile_res.ok()) {
        auto err = make_parquet_error(
            "PARQUET_OPEN_FAILED", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            path, std::nullopt, std::nullopt,
            "Failed to open Parquet file: " + infile_res.status().ToString());
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    parquet::ArrowReaderProperties props;
    props.set_batch_size(static_cast<int64_t>(std::max<std::size_t>(1, config_.batch_size)));

    try {
        auto pq_reader = parquet::ParquetFileReader::Open(*infile_res);
        auto make_status = parquet::arrow::FileReader::Make(
            arrow::default_memory_pool(),
            std::move(pq_reader),
            props,
            &arrow_reader_);
        if (!make_status.ok()) {
            auto err = make_parquet_error(
                "PARQUET_CORRUPT_FILE", ErrorCategory::FileAccess,
                ErrorSeverity::FatalSource, config_.source_id,
                path, std::nullopt, std::nullopt,
                "Failed to initialize Arrow Parquet FileReader: " + make_status.ToString());
            last_error_ = err;
            state_ = SourceState::Failed;
            metrics_.source_errors++;
            return Result<void>::failure(err);
        }
    } catch (const std::exception& ex) {
        auto err = make_parquet_error(
            "PARQUET_CORRUPT_FILE", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            path, std::nullopt, std::nullopt,
            std::string("Failed to parse Parquet metadata (corrupted or invalid file): ") + ex.what());
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    std::shared_ptr<arrow::Schema> schema;
    auto schema_status = arrow_reader_->GetSchema(&schema);
    if (!schema_status.ok() || !schema) {
        auto err = make_parquet_error(
            "PARQUET_SCHEMA_READ_FAILED", ErrorCategory::Schema,
            ErrorSeverity::FatalSource, config_.source_id,
            path, std::nullopt, std::nullopt,
            "Failed to read Parquet Arrow schema: " + schema_status.ToString());
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    auto inspect_res = inspect_schema(schema, path);
    if (!inspect_res.ok()) {
        return inspect_res;
    }

    std::vector<int> row_groups(arrow_reader_->num_row_groups());
    for (int i = 0; i < arrow_reader_->num_row_groups(); ++i) {
        row_groups[i] = i;
    }
    auto rbr_status = arrow_reader_->GetRecordBatchReader(row_groups, &batch_reader_);
    if (!rbr_status.ok() || !batch_reader_) {
        auto err = make_parquet_error(
            "PARQUET_READER_INIT_FAILED", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            path, std::nullopt, std::nullopt,
            "Failed to create RecordBatchReader: " + rbr_status.ToString());
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }
    return Result<void>::success();
}

Result<void> ParquetSource::inspect_schema(const std::shared_ptr<arrow::Schema>& schema, const std::string& path) {
    col_indices_ = ColumnIndices{};
    ts_precision_ = config_.parquet.timestamp_precision;

    auto find_col = [&](const std::string& internal_name,
                        const std::vector<std::string>& fallbacks) -> std::optional<int> {
        auto it = config_.column_mapping.find(internal_name);
        if (it != config_.column_mapping.end()) {
            const int idx = schema->GetFieldIndex(it->second);
            return idx >= 0 ? std::optional<int>(idx) : std::nullopt;
        }
        for (const auto& fb : fallbacks) {
            for (int i = 0; i < schema->num_fields(); ++i) {
                if (to_lower_ascii(schema->field(i)->name()) == fb) {
                    return i;
                }
            }
        }
        return std::nullopt;
    };

    col_indices_.timestamp = find_col("timestamp", {"timestamp", "ts", "time"});
    col_indices_.instrument = find_col("instrument", {"instrument", "symbol", "ticker"});
    col_indices_.price = find_col("price", {"price", "px"});
    col_indices_.quantity = find_col("quantity", {"quantity", "qty", "size", "volume"});
    col_indices_.side = find_col("side", {"side"});
    col_indices_.event_type = find_col("event_type", {"event_type", "type", "action"});
    col_indices_.order_id = find_col("order_id", {"order_id", "oid"});
    col_indices_.sequence = find_col("sequence", {"sequence", "seq"});

    for (const auto& [idx, name] : {
             std::pair{col_indices_.timestamp, "timestamp"},
             std::pair{col_indices_.instrument, "instrument"},
             std::pair{col_indices_.price, "price"},
             std::pair{col_indices_.quantity, "quantity"},
             std::pair{col_indices_.side, "side"},
             std::pair{col_indices_.event_type, "event_type"}
         }) {
        if (!idx.has_value()) {
            auto err = make_parquet_error(
                "PARQUET_MISSING_REQUIRED_COLUMN", ErrorCategory::Schema,
                ErrorSeverity::ConfigurationIntervention, config_.source_id,
                path, std::nullopt, std::nullopt,
                std::string("Missing required Parquet column for '") + name + "'");
            last_error_ = err;
            state_ = SourceState::Failed;
            metrics_.source_errors++;
            return Result<void>::failure(err);
        }
        const auto& field = schema->field(*idx);
        if (!is_supported_scalar_type(field->type()->id())) {
            auto err = make_parquet_error(
                "PARQUET_UNSUPPORTED_TYPE", ErrorCategory::Schema,
                ErrorSeverity::ConfigurationIntervention, config_.source_id,
                path, std::nullopt, std::nullopt,
                "Unsupported Arrow data type for column '" + field->name() + "': " + field->type()->ToString());
            last_error_ = err;
            state_ = SourceState::Failed;
            metrics_.source_errors++;
            return Result<void>::failure(err);
        }
    }

    const auto& ts_type = schema->field(*col_indices_.timestamp)->type();
    if (ts_type->id() == arrow::Type::TIMESTAMP) {
        ts_precision_ = map_arrow_time_unit(
            std::static_pointer_cast<arrow::TimestampType>(ts_type)->unit());
    }

    return Result<void>::success();
}

Result<ReadBatchResult> ParquetSource::read_batch(std::size_t batch_size) {
    if (state_ == SourceState::Uninitialized || state_ == SourceState::Failed || state_ == SourceState::Closed) {
        return Result<ReadBatchResult>::failure(make_parquet_error(
            "PARQUET_INVALID_STATE", ErrorCategory::Internal,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "Cannot read Parquet batch in state: " + to_string(state_)));
    }

    const auto t0 = std::chrono::steady_clock::now();
    state_ = SourceState::Active;

    ReadBatchResult out;
    out.batch_index = batch_counter_++;
    out.records.reserve(batch_size);

    while (out.records.size() < batch_size && !stop_requested_ && current_file_idx_ < files_.size()) {
        if (!pending_batch_ || pending_row_offset_ >= pending_batch_->num_rows()) {
            pending_batch_.reset();
            pending_row_offset_ = 0;

            auto next_status = batch_reader_->ReadNext(&pending_batch_);
            if (!next_status.ok()) {
                auto err = make_parquet_error(
                    "PARQUET_READ_ERROR", ErrorCategory::FileAccess,
                    ErrorSeverity::FatalSource, config_.source_id,
                    files_[current_file_idx_], out.batch_index, current_file_row_,
                    "Parquet read failure: " + next_status.ToString());
                last_error_ = err;
                state_ = SourceState::Failed;
                metrics_.source_errors++;
                return Result<ReadBatchResult>::failure(err);
            }

            if (!pending_batch_) {
                ++current_file_idx_;
                if (current_file_idx_ < files_.size()) {
                    auto open_res = open_next_file();
                    if (!open_res.ok()) {
                        return Result<ReadBatchResult>::failure(open_res.error());
                    }
                }
                continue;
            }
        }

        const auto& ts_arr = *pending_batch_->column(*col_indices_.timestamp);
        const auto& inst_arr = *pending_batch_->column(*col_indices_.instrument);
        const auto& px_arr = *pending_batch_->column(*col_indices_.price);
        const auto& qty_arr = *pending_batch_->column(*col_indices_.quantity);
        const auto& side_arr = *pending_batch_->column(*col_indices_.side);
        const auto& ev_arr = *pending_batch_->column(*col_indices_.event_type);
        const arrow::Array* oid_arr = col_indices_.order_id.has_value()
            ? pending_batch_->column(*col_indices_.order_id).get()
            : nullptr;
        const arrow::Array* seq_arr = col_indices_.sequence.has_value()
            ? pending_batch_->column(*col_indices_.sequence).get()
            : nullptr;

        const std::string& cur_file = files_[current_file_idx_];
        const std::int64_t recv_ts = now_epoch_ns();

        while (pending_row_offset_ < pending_batch_->num_rows() &&
               out.records.size() < batch_size &&
               !stop_requested_) {
            const std::int64_t r = pending_row_offset_++;
            ++current_file_row_;
            ++total_row_index_;

            auto ts_val = extract_i64_value(ts_arr, r);
            auto inst_val = extract_string_value(inst_arr, r);
            auto px_val = extract_string_value(px_arr, r);
            auto qty_val = extract_string_value(qty_arr, r);
            auto side_val = extract_string_value(side_arr, r);
            auto ev_val = extract_string_value(ev_arr, r);

            if (!ts_val.has_value() || !inst_val.has_value() || !px_val.has_value() ||
                !qty_val.has_value() || !side_val.has_value() || !ev_val.has_value()) {
                auto err = make_parquet_error(
                    "PARQUET_NULL_REQUIRED_FIELD", ErrorCategory::Schema,
                    ErrorSeverity::RecoverableRecord, config_.source_id,
                    cur_file, out.batch_index, current_file_row_,
                    "Null value in required Parquet field at row " + std::to_string(current_file_row_));
                metrics_.malformed_records++;
                metrics_.source_errors++;
                last_error_ = err;
                if (config_.error_policy == ErrorHandlingPolicy::FailFast) {
                    state_ = SourceState::Failed;
                    return Result<ReadBatchResult>::failure(err);
                }
                out.rejected_records.push_back(RejectedRecord{
                    total_row_index_,
                    cur_file + ":" + std::to_string(current_file_row_),
                    std::move(err)
                });
                continue;
            }

            RawMarketRecord rec;
            rec.source_id = config_.source_id;
            rec.source_instrument_id = std::move(*inst_val);
            rec.raw_event_type = std::move(*ev_val);
            rec.raw_side = std::move(*side_val);
            rec.raw_price = std::move(*px_val);
            rec.raw_quantity = std::move(*qty_val);
            if (oid_arr) {
                rec.raw_order_id = extract_string_value(*oid_arr, r);
            }
            rec.source_timestamp = ts_val;
            rec.source_timestamp_precision = ts_precision_;
            rec.receive_timestamp = recv_ts;
            if (seq_arr) {
                rec.source_sequence = extract_u64_value(*seq_arr, r);
            }
            rec.source_metadata = cur_file + ":" + std::to_string(current_file_row_);
            out.records.push_back(std::move(rec));
        }
    }

    if (current_file_idx_ >= files_.size() || stop_requested_) {
        out.end_of_stream = true;
        state_ = SourceState::Drained;
    }

    const auto t1 = std::chrono::steady_clock::now();
    const double batch_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    metrics_.total_records_read += out.records.size();
    metrics_.total_batches_read += 1;
    metrics_.total_read_time_ms += batch_ms;
    metrics_.max_batch_latency_ms = std::max(metrics_.max_batch_latency_ms, batch_ms);

    return Result<ReadBatchResult>::success(std::move(out));
}

bool ParquetSource::has_more() const noexcept {
    return !stop_requested_ &&
           current_file_idx_ < files_.size() &&
           (state_ == SourceState::Initialized || state_ == SourceState::Active);
}

SourceStatus ParquetSource::status() const {
    return SourceStatus{
        config_.source_id,
        state_,
        last_error_.has_value() ? last_error_->message : std::string{},
        last_error_,
        metrics_.total_records_read,
        metrics_.total_batches_read,
        has_more()
    };
}

SourceMetrics ParquetSource::metrics() const {
    auto m = metrics_;
    m.completion_status = state_;
    return m;
}

Result<void> ParquetSource::close() {
    pending_batch_.reset();
    batch_reader_.reset();
    arrow_reader_.reset();
    if (state_ != SourceState::Failed) {
        state_ = SourceState::Closed;
    }
    return Result<void>::success();
}

} // namespace lob::ingestion::sources

#else

namespace parquet::arrow {
class FileReader {};
} // namespace parquet::arrow

namespace lob::ingestion::sources {

ParquetSource::~ParquetSource() = default;

Result<void> ParquetSource::initialize(const SourceConfig& config) {
    config_ = config;
    state_ = SourceState::Failed;
    auto err = SourceError{
        "PARQUET_NOT_ENABLED", ErrorCategory::Configuration,
        ErrorSeverity::ConfigurationIntervention, config_.source_id,
        config_.path, std::nullopt, std::nullopt,
        "Parquet support is disabled (build with -DLOB_ENABLE_PARQUET=ON)"
    };
    last_error_ = err;
    return Result<void>::failure(err);
}

Result<ReadBatchResult> ParquetSource::read_batch(std::size_t) {
    return Result<ReadBatchResult>::failure(*last_error_);
}

bool ParquetSource::has_more() const noexcept { return false; }

SourceStatus ParquetSource::status() const {
    return SourceStatus{config_.source_id, state_, "", last_error_, 0, 0, false};
}

SourceMetrics ParquetSource::metrics() const {
    return SourceMetrics{config_.source_id};
}

Result<void> ParquetSource::close() {
    state_ = SourceState::Closed;
    return Result<void>::success();
}

} // namespace lob::ingestion::sources

#endif // LOB_HAS_PARQUET
