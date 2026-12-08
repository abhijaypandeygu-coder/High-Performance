#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/sources/interfaces/source_types.hpp"

namespace lob::ingestion::sources {

struct CsvOptions {
    char delimiter{','};
    char quote_char{'"'};
    char escape_char{'"'};
    bool has_header{true};
    std::string encoding{"utf-8"};
    bool recursive{false};
};

struct ParquetOptions {
    bool partitioned{false};
    TimestampPrecision timestamp_precision{TimestampPrecision::Nanoseconds};
};

struct SyntheticOptions {
    std::uint64_t seed{42};
    std::uint64_t event_count{10000};
    std::string scenario{"normal"};
    std::string instrument{"SYNTH"};
    std::int64_t initial_price_ticks{10000};
    double tick_size{0.01};
    std::int64_t lot_size{1};
    std::int64_t spread_ticks{2};
    double buy_ratio{0.5};
    double volatility{0.001};
    double arrival_rate_per_sec{1000.0};
    double session_duration_sec{60.0};
    bool invalid_data_mode{false};
};

struct ProviderOptions {
    std::string provider_name{"mock"};
    std::string api_key_env;
    std::string api_secret_env;
    std::string endpoint;
    bool streaming{false};
    std::uint32_t max_reconnect_attempts{3};
    std::uint32_t reconnect_backoff_ms{500};
    std::uint32_t rate_limit_per_sec{10};
    std::uint32_t timeout_ms{5000};
    std::string start_date;
    std::string end_date;
};

struct SourceConfig {
    std::string source_id;
    SourceType type{SourceType::Csv};
    std::string name;
    bool enabled{true};
    std::string path;
    std::size_t batch_size{10000};
    int priority{100};
    std::string instrument_mapping_path;
    ErrorHandlingPolicy error_policy{ErrorHandlingPolicy::QuarantineAndContinue};
    std::vector<std::string> instruments;
    std::unordered_map<std::string, std::string> column_mapping;

    CsvOptions csv;
    ParquetOptions parquet;
    SyntheticOptions synthetic;
    ProviderOptions provider;
    nlohmann::json extra_config;
};

struct MultiSourceConfig {
    std::vector<SourceConfig> sources;
};

class SourceConfigLoader {
public:
    static Result<SourceConfig> parse_source(const nlohmann::json& j);
    static Result<MultiSourceConfig> load_from_file(const std::string& file_path);
    static Result<MultiSourceConfig> load_from_json(const nlohmann::json& j);
    static Result<void> validate_source(const SourceConfig& config);
    static Result<void> validate_multi_source(const MultiSourceConfig& config);
};

} // namespace lob::ingestion::sources
