#include "ingestion/sources/csv/csv_source.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <filesystem>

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

std::optional<std::int64_t> try_parse_i64(const std::string& s) {
    if (s.empty()) return std::nullopt;
    try {
        std::size_t pos = 0;
        long long val = std::stoll(s, &pos, 10);
        if (pos != s.size()) return std::nullopt;
        return static_cast<std::int64_t>(val);
    } catch (...) {
        return std::nullopt;
    }
}

std::optional<std::uint64_t> try_parse_u64(const std::string& s) {
    if (s.empty() || s[0] == '-') return std::nullopt;
    try {
        std::size_t pos = 0;
        unsigned long long val = std::stoull(s, &pos, 10);
        if (pos != s.size()) return std::nullopt;
        return static_cast<std::uint64_t>(val);
    } catch (...) {
        return std::nullopt;
    }
}

SourceError make_csv_error(std::string code,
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

} // namespace

CsvSource::~CsvSource() {
    (void)close();
}

Result<void> CsvSource::initialize(const SourceConfig& config) {
    const auto t0 = std::chrono::steady_clock::now();
    (void)close();

    config_ = config;
    stop_requested_ = false;
    files_.clear();
    current_file_idx_ = 0;
    current_file_line_ = 0;
    total_row_index_ = 0;
    batch_counter_ = 0;
    expected_columns_ = 0;
    last_error_.reset();
    metrics_ = SourceMetrics{};
    metrics_.source_id = config_.source_id;

    const std::string enc = to_lower_ascii(config_.csv.encoding);
    if (enc != "utf-8" && enc != "utf8" && enc != "ascii") {
        auto err = make_csv_error(
            "CSV_UNSUPPORTED_ENCODING", ErrorCategory::Configuration,
            ErrorSeverity::ConfigurationIntervention, config_.source_id,
            config_.csv.encoding, std::nullopt, std::nullopt,
            "Unsupported CSV encoding: " + config_.csv.encoding);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    std::error_code ec;
    const fs::path target(config_.path);
    if (!fs::exists(target, ec)) {
        auto err = make_csv_error(
            "CSV_MISSING_PATH", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "CSV path does not exist: " + config_.path);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (fs::is_regular_file(target, ec)) {
        files_.push_back(target.string());
    } else if (fs::is_directory(target, ec)) {
        auto collect = [&](auto&& it) {
            for (const auto& entry : it) {
                if (entry.is_regular_file(ec) && to_lower_ascii(entry.path().extension().string()) == ".csv") {
                    files_.push_back(entry.path().string());
                }
            }
        };
        if (config_.csv.recursive) {
            collect(fs::recursive_directory_iterator(target, ec));
        } else {
            collect(fs::directory_iterator(target, ec));
        }
        std::sort(files_.begin(), files_.end());
    } else {
        auto err = make_csv_error(
            "CSV_INVALID_PATH_TYPE", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "Path is neither a regular file nor a directory: " + config_.path);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (files_.empty()) {
        auto err = make_csv_error(
            "CSV_NO_FILES_FOUND", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "No CSV files found at: " + config_.path);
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

Result<void> CsvSource::open_next_file() {
    if (current_stream_.is_open()) {
        current_stream_.close();
    }
    if (current_file_idx_ >= files_.size()) {
        return Result<void>::success();
    }

    const std::string& path = files_[current_file_idx_];
    current_stream_.open(path, std::ios::in | std::ios::binary);
    if (!current_stream_.is_open()) {
        auto err = make_csv_error(
            "CSV_OPEN_FAILED", ErrorCategory::FileAccess,
            ErrorSeverity::FatalSource, config_.source_id,
            path, std::nullopt, std::nullopt,
            "Failed to open CSV file (missing or permission denied): " + path);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    current_file_line_ = 0;
    return parse_header_and_map_columns();
}

Result<void> CsvSource::parse_header_and_map_columns() {
    const std::string& path = files_[current_file_idx_];
    col_indices_ = ColumnIndices{};
    expected_columns_ = 0;

    auto resolve_col = [&](const std::vector<std::string>& headers,
                           const std::string& internal_name,
                           const std::vector<std::string>& fallback_names) -> std::optional<std::size_t> {
        std::string target_name;
        auto it = config_.column_mapping.find(internal_name);
        if (it != config_.column_mapping.end()) {
            target_name = it->second;
            if (!config_.csv.has_header) {
                auto idx = try_parse_u64(target_name);
                if (idx.has_value()) {
                    return static_cast<std::size_t>(*idx);
                }
                return std::nullopt;
            }
            for (std::size_t i = 0; i < headers.size(); ++i) {
                if (headers[i] == target_name) {
                    return i;
                }
            }
            return std::nullopt;
        }

        if (!config_.csv.has_header) {
            return std::nullopt;
        }

        for (const auto& fb : fallback_names) {
            for (std::size_t i = 0; i < headers.size(); ++i) {
                if (to_lower_ascii(headers[i]) == fb) {
                    return i;
                }
            }
        }
        return std::nullopt;
    };

    if (config_.csv.has_header) {
        bool unclosed_quote = false;
        if (!read_logical_row(reusable_raw_row_, unclosed_quote)) {
            auto err = make_csv_error(
                "CSV_EMPTY_FILE", ErrorCategory::Schema,
                ErrorSeverity::FatalSource, config_.source_id,
                path, std::nullopt, 0,
                "CSV file is empty (missing header): " + path);
            last_error_ = err;
            state_ = SourceState::Failed;
            metrics_.source_errors++;
            return Result<void>::failure(err);
        }
        ++current_file_line_;
        metrics_.total_bytes_read += reusable_raw_row_.size() + 1;

        if (unclosed_quote) {
            auto err = make_csv_error(
                "CSV_MALFORMED_HEADER", ErrorCategory::Parsing,
                ErrorSeverity::FatalSource, config_.source_id,
                path, std::nullopt, 1,
                "Malformed CSV header (unclosed quote) in: " + path);
            last_error_ = err;
            state_ = SourceState::Failed;
            metrics_.source_errors++;
            return Result<void>::failure(err);
        }

        std::string parse_err;
        if (!parse_row_fields(reusable_raw_row_, reusable_fields_, parse_err) || reusable_fields_.empty()) {
            auto err = make_csv_error(
                "CSV_INVALID_HEADER", ErrorCategory::Schema,
                ErrorSeverity::FatalSource, config_.source_id,
                path, std::nullopt, 1,
                "Invalid CSV header: " + parse_err);
            last_error_ = err;
            state_ = SourceState::Failed;
            metrics_.source_errors++;
            return Result<void>::failure(err);
        }

        expected_columns_ = reusable_fields_.size();
        col_indices_.timestamp = resolve_col(reusable_fields_, "timestamp", {"timestamp", "ts", "time"});
        col_indices_.instrument = resolve_col(reusable_fields_, "instrument", {"instrument", "symbol", "ticker"});
        col_indices_.price = resolve_col(reusable_fields_, "price", {"price", "px"});
        col_indices_.quantity = resolve_col(reusable_fields_, "quantity", {"quantity", "qty", "size", "volume"});
        col_indices_.side = resolve_col(reusable_fields_, "side", {"side"});
        col_indices_.event_type = resolve_col(reusable_fields_, "event_type", {"event_type", "type", "action"});
        col_indices_.order_id = resolve_col(reusable_fields_, "order_id", {"order_id", "oid"});
        col_indices_.sequence = resolve_col(reusable_fields_, "sequence", {"sequence", "seq"});
    } else {
        std::vector<std::string> empty_headers;
        col_indices_.timestamp = resolve_col(empty_headers, "timestamp", {});
        col_indices_.instrument = resolve_col(empty_headers, "instrument", {});
        col_indices_.price = resolve_col(empty_headers, "price", {});
        col_indices_.quantity = resolve_col(empty_headers, "quantity", {});
        col_indices_.side = resolve_col(empty_headers, "side", {});
        col_indices_.event_type = resolve_col(empty_headers, "event_type", {});
        col_indices_.order_id = resolve_col(empty_headers, "order_id", {});
        col_indices_.sequence = resolve_col(empty_headers, "sequence", {});
    }

    auto check_required = [&](const std::optional<std::size_t>& idx, const char* name) -> Result<void> {
        if (!idx.has_value()) {
            auto err = make_csv_error(
                "CSV_MISSING_REQUIRED_COLUMN", ErrorCategory::Schema,
                ErrorSeverity::ConfigurationIntervention, config_.source_id,
                path, std::nullopt, current_file_line_,
                std::string("Missing required CSV column mapping for '") + name + "' in: " + path);
            last_error_ = err;
            state_ = SourceState::Failed;
            metrics_.source_errors++;
            return Result<void>::failure(err);
        }
        return Result<void>::success();
    };

    for (const auto& [opt, name] : {
             std::pair{col_indices_.timestamp, "timestamp"},
             std::pair{col_indices_.instrument, "instrument"},
             std::pair{col_indices_.price, "price"},
             std::pair{col_indices_.quantity, "quantity"},
             std::pair{col_indices_.side, "side"},
             std::pair{col_indices_.event_type, "event_type"}
         }) {
        auto r = check_required(opt, name);
        if (!r.ok()) return r;
    }

    return Result<void>::success();
}

bool CsvSource::read_logical_row(std::string& out_raw_row, bool& out_unclosed_quote) {
    out_raw_row.clear();
    out_unclosed_quote = false;
    bool in_quotes = false;
    bool any_read = false;

    const char quote = config_.csv.quote_char;
    const char escape = config_.csv.escape_char;

    char ch = '\0';
    while (current_stream_.get(ch)) {
        any_read = true;
        if (ch == '\r') {
            if (current_stream_.peek() == '\n') {
                current_stream_.get(ch);
                if (!in_quotes) {
                    return true;
                }
                out_raw_row.push_back('\n');
                continue;
            }
            if (!in_quotes) {
                return true;
            }
            out_raw_row.push_back(ch);
            continue;
        }
        if (ch == '\n' && !in_quotes) {
            return true;
        }

        if (escape != quote && ch == escape && in_quotes) {
            out_raw_row.push_back(ch);
            char next_ch = '\0';
            if (current_stream_.get(next_ch)) {
                out_raw_row.push_back(next_ch);
            }
            continue;
        }

        if (ch == quote) {
            if (in_quotes && current_stream_.peek() == quote) {
                out_raw_row.push_back(ch);
                char next_q = '\0';
                current_stream_.get(next_q);
                out_raw_row.push_back(next_q);
                continue;
            }
            in_quotes = !in_quotes;
        }

        out_raw_row.push_back(ch);
    }

    if (any_read && in_quotes) {
        out_unclosed_quote = true;
    }
    return any_read;
}

bool CsvSource::parse_row_fields(const std::string& raw_row,
                                 std::vector<std::string>& fields,
                                 std::string& err_msg) const {
    fields.clear();
    const char delim = config_.csv.delimiter;
    const char quote = config_.csv.quote_char;
    const char escape = config_.csv.escape_char;

    std::string current;
    bool in_quotes = false;
    bool field_started_quoted = false;
    bool expect_delim_or_end = false;

    for (std::size_t i = 0; i < raw_row.size(); ++i) {
        char c = raw_row[i];
        if (in_quotes) {
            if (escape != quote && c == escape) {
                if (i + 1 < raw_row.size()) {
                    current.push_back(raw_row[++i]);
                } else {
                    err_msg = "Trailing escape character inside quoted field";
                    return false;
                }
            } else if (c == quote) {
                if (i + 1 < raw_row.size() && raw_row[i + 1] == quote) {
                    current.push_back(quote);
                    ++i;
                } else {
                    in_quotes = false;
                    expect_delim_or_end = true;
                }
            } else {
                current.push_back(c);
            }
        } else {
            if (expect_delim_or_end) {
                if (c == delim) {
                    fields.push_back(std::move(current));
                    current.clear();
                    field_started_quoted = false;
                    expect_delim_or_end = false;
                } else {
                    err_msg = "Unexpected character after closing quote";
                    return false;
                }
            } else if (c == quote && current.empty() && !field_started_quoted) {
                in_quotes = true;
                field_started_quoted = true;
            } else if (c == delim) {
                fields.push_back(std::move(current));
                current.clear();
                field_started_quoted = false;
            } else {
                current.push_back(c);
            }
        }
    }

    if (in_quotes) {
        err_msg = "Unclosed quoted field";
        return false;
    }

    fields.push_back(std::move(current));
    return true;
}

Result<ReadBatchResult> CsvSource::read_batch(std::size_t batch_size) {
    if (state_ == SourceState::Uninitialized || state_ == SourceState::Failed || state_ == SourceState::Closed) {
        auto err = make_csv_error(
            "CSV_INVALID_STATE", ErrorCategory::Internal,
            ErrorSeverity::FatalSource, config_.source_id,
            config_.path, std::nullopt, std::nullopt,
            "Cannot read batch in state: " + to_string(state_));
        return Result<ReadBatchResult>::failure(err);
    }

    const auto t0 = std::chrono::steady_clock::now();
    state_ = SourceState::Active;

    ReadBatchResult batch;
    batch.batch_index = batch_counter_++;
    batch.records.reserve(batch_size);

    while (batch.records.size() < batch_size && !stop_requested_ && current_file_idx_ < files_.size()) {
        bool unclosed_quote = false;
        if (!read_logical_row(reusable_raw_row_, unclosed_quote)) {
            ++current_file_idx_;
            if (current_file_idx_ < files_.size()) {
                auto next_res = open_next_file();
                if (!next_res.ok()) {
                    return Result<ReadBatchResult>::failure(next_res.error());
                }
            }
            continue;
        }

        ++current_file_line_;
        ++total_row_index_;
        metrics_.total_bytes_read += reusable_raw_row_.size() + 1;

        if (reusable_raw_row_.empty()) {
            continue;
        }

        const std::string& cur_file = files_[current_file_idx_];

        if (unclosed_quote) {
            auto err = make_csv_error(
                "CSV_UNCLOSED_QUOTE", ErrorCategory::Parsing,
                ErrorSeverity::RecoverableRecord, config_.source_id,
                cur_file, batch.batch_index, current_file_line_,
                "Unexpected EOF / unclosed quote at line " + std::to_string(current_file_line_));
            metrics_.malformed_records++;
            metrics_.source_errors++;
            last_error_ = err;
            if (config_.error_policy == ErrorHandlingPolicy::FailFast) {
                state_ = SourceState::Failed;
                return Result<ReadBatchResult>::failure(err);
            }
            batch.rejected_records.push_back(RejectedRecord{total_row_index_, reusable_raw_row_, std::move(err)});
            continue;
        }

        std::string parse_err;
        if (!parse_row_fields(reusable_raw_row_, reusable_fields_, parse_err)) {
            auto err = make_csv_error(
                "CSV_MALFORMED_ROW", ErrorCategory::Parsing,
                ErrorSeverity::RecoverableRecord, config_.source_id,
                cur_file, batch.batch_index, current_file_line_,
                "Malformed CSV row at line " + std::to_string(current_file_line_) + ": " + parse_err);
            metrics_.malformed_records++;
            metrics_.source_errors++;
            last_error_ = err;
            if (config_.error_policy == ErrorHandlingPolicy::FailFast) {
                state_ = SourceState::Failed;
                return Result<ReadBatchResult>::failure(err);
            }
            batch.rejected_records.push_back(RejectedRecord{total_row_index_, reusable_raw_row_, std::move(err)});
            continue;
        }

        if (expected_columns_ > 0 && reusable_fields_.size() != expected_columns_) {
            auto err = make_csv_error(
                "CSV_COLUMN_COUNT_MISMATCH", ErrorCategory::Parsing,
                ErrorSeverity::RecoverableRecord, config_.source_id,
                cur_file, batch.batch_index, current_file_line_,
                "Column count mismatch at line " + std::to_string(current_file_line_) +
                    ": expected " + std::to_string(expected_columns_) +
                    ", got " + std::to_string(reusable_fields_.size()));
            metrics_.malformed_records++;
            metrics_.source_errors++;
            last_error_ = err;
            if (config_.error_policy == ErrorHandlingPolicy::FailFast) {
                state_ = SourceState::Failed;
                return Result<ReadBatchResult>::failure(err);
            }
            batch.rejected_records.push_back(RejectedRecord{total_row_index_, reusable_raw_row_, std::move(err)});
            continue;
        }

        auto safe_get = [&](const std::optional<std::size_t>& idx) -> const std::string& {
            static const std::string kEmpty;
            if (!idx.has_value() || *idx >= reusable_fields_.size()) return kEmpty;
            return reusable_fields_[*idx];
        };

        RawMarketRecord rec;
        rec.source_id = config_.source_id;
        rec.source_instrument_id = safe_get(col_indices_.instrument);
        rec.raw_event_type = safe_get(col_indices_.event_type);
        rec.raw_side = safe_get(col_indices_.side);
        rec.raw_price = safe_get(col_indices_.price);
        rec.raw_quantity = safe_get(col_indices_.quantity);

        if (col_indices_.order_id.has_value()) {
            const auto& oid = safe_get(col_indices_.order_id);
            if (!oid.empty()) rec.raw_order_id = oid;
        }

        rec.source_timestamp = try_parse_i64(safe_get(col_indices_.timestamp));
        rec.source_timestamp_precision = TimestampPrecision::Nanoseconds;
        rec.receive_timestamp = now_epoch_ns();

        if (col_indices_.sequence.has_value()) {
            rec.source_sequence = try_parse_u64(safe_get(col_indices_.sequence));
        }

        rec.source_metadata = cur_file + ":" + std::to_string(current_file_line_);
        batch.records.push_back(std::move(rec));
    }

    if (current_file_idx_ >= files_.size() || stop_requested_) {
        batch.end_of_stream = true;
        state_ = SourceState::Drained;
    }

    const auto t1 = std::chrono::steady_clock::now();
    const double batch_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    metrics_.total_records_read += batch.records.size();
    metrics_.total_batches_read += 1;
    metrics_.total_read_time_ms += batch_ms;
    metrics_.max_batch_latency_ms = std::max(metrics_.max_batch_latency_ms, batch_ms);

    return Result<ReadBatchResult>::success(std::move(batch));
}

bool CsvSource::has_more() const noexcept {
    return !stop_requested_ &&
           current_file_idx_ < files_.size() &&
           (state_ == SourceState::Initialized || state_ == SourceState::Active);
}

SourceStatus CsvSource::status() const {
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

SourceMetrics CsvSource::metrics() const {
    auto m = metrics_;
    m.completion_status = state_;
    return m;
}

Result<void> CsvSource::close() {
    if (current_stream_.is_open()) {
        current_stream_.close();
    }
    if (state_ != SourceState::Failed) {
        state_ = SourceState::Closed;
    }
    return Result<void>::success();
}

} // namespace lob::ingestion::sources
