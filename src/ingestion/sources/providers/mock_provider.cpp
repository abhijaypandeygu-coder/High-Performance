#include "ingestion/sources/providers/mock_provider.hpp"

#include <algorithm>
#include <chrono>
#include <thread>

namespace lob::ingestion::sources {

namespace {

std::int64_t now_epoch_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

SourceError make_provider_error(std::string code,
                                ErrorCategory category,
                                ErrorSeverity severity,
                                const std::string& source_id,
                                const std::string& context,
                                std::optional<std::uint64_t> batch_idx,
                                std::string message) {
    return SourceError{
        std::move(code), category, severity, source_id, context,
        batch_idx, std::nullopt, std::move(message)
    };
}

} // namespace

MockProviderAdapter::~MockProviderAdapter() {
    (void)close();
}

void MockProviderAdapter::set_failure_mode(MockFailureMode mode, std::uint32_t fail_count) {
    failure_mode_ = mode;
    remaining_failures_ = fail_count;
}

void MockProviderAdapter::set_total_events(std::uint64_t total_events) {
    total_events_ = total_events;
}

void MockProviderAdapter::set_capabilities(ProviderCapabilities caps) {
    capabilities_ = std::move(caps);
}

ProviderCapabilities MockProviderAdapter::capabilities() const {
    return capabilities_;
}

Result<void> MockProviderAdapter::initialize(const SourceConfig& config) {
    const auto t0 = std::chrono::steady_clock::now();
    config_ = config;
    stop_requested_ = false;
    events_emitted_ = 0;
    batch_counter_ = 0;
    next_sequence_ = 1;
    authenticated_ = false;
    connected_ = false;
    last_error_.reset();

    metrics_ = SourceMetrics{};
    metrics_.source_id = config_.source_id;

    if (capabilities_.provider_name.empty()) {
        capabilities_.provider_name = config_.provider.provider_name;
        capabilities_.supported_asset_classes = {"EQUITY"};
        capabilities_.supported_instruments = config_.instruments.empty()
            ? std::vector<std::string>{"RELIANCE", "AAPL"}
            : config_.instruments;
        capabilities_.supports_historical = !config_.provider.streaming;
        capabilities_.supports_streaming = config_.provider.streaming;
        capabilities_.supports_market_by_price = true;
        capabilities_.supports_order_by_order = false; // Do not claim L3 when only L2 is supported
        capabilities_.available_event_types = {"DEPTH_UPDATE", "TRADE"};
        capabilities_.timestamp_precision = TimestampPrecision::Nanoseconds;
        capabilities_.rate_limit_per_sec = config_.provider.rate_limit_per_sec;
    }

    credentials_ = ProviderCredentials::from_env(
        config_.provider.api_key_env, config_.provider.api_secret_env);

    auto auth_res = authenticate();
    if (!auth_res.ok()) {
        return auth_res;
    }

    auto conn_res = connect();
    if (!conn_res.ok()) {
        return conn_res;
    }

    state_ = SourceState::Initialized;
    const auto t1 = std::chrono::steady_clock::now();
    metrics_.initialization_duration_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count();
    return Result<void>::success();
}

Result<void> MockProviderAdapter::authenticate() {
    metrics_.provider_request_count++;

    if (failure_mode_ == MockFailureMode::AuthFailure) {
        auto err = make_provider_error(
            "PROVIDER_AUTH_FAILED", ErrorCategory::Authentication,
            ErrorSeverity::ConfigurationIntervention, config_.source_id,
            capabilities_.provider_name, std::nullopt,
            "Provider authentication failed (credentials invalid or rejected)");
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (failure_mode_ == MockFailureMode::ExpiredToken) {
        auto err = make_provider_error(
            "PROVIDER_TOKEN_EXPIRED", ErrorCategory::Authentication,
            ErrorSeverity::ConfigurationIntervention, config_.source_id,
            capabilities_.provider_name, std::nullopt,
            "Provider access token has expired");
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (!config_.provider.api_key_env.empty() && !credentials_.has_api_key()) {
        auto err = make_provider_error(
            "PROVIDER_MISSING_CREDENTIALS", ErrorCategory::Authentication,
            ErrorSeverity::ConfigurationIntervention, config_.source_id,
            config_.provider.api_key_env, std::nullopt,
            "Missing environment variable for provider API key: " + config_.provider.api_key_env);
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    authenticated_ = true;
    return Result<void>::success();
}

Result<void> MockProviderAdapter::connect() {
    metrics_.provider_request_count++;

    if (failure_mode_ == MockFailureMode::NetworkFailure) {
        auto err = make_provider_error(
            "PROVIDER_NETWORK_ERROR", ErrorCategory::Network,
            ErrorSeverity::TemporaryProvider, config_.source_id,
            config_.provider.endpoint, std::nullopt,
            "Network failure connecting to provider endpoint");
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (failure_mode_ == MockFailureMode::Timeout) {
        auto err = make_provider_error(
            "PROVIDER_TIMEOUT", ErrorCategory::Network,
            ErrorSeverity::TemporaryProvider, config_.source_id,
            config_.provider.endpoint, std::nullopt,
            "Connection timed out after " + std::to_string(config_.provider.timeout_ms) + " ms");
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    if (failure_mode_ == MockFailureMode::ProviderDowntime) {
        auto err = make_provider_error(
            "PROVIDER_UNAVAILABLE", ErrorCategory::Provider,
            ErrorSeverity::TemporaryProvider, config_.source_id,
            capabilities_.provider_name, std::nullopt,
            "Provider service unavailable (503)");
        last_error_ = err;
        state_ = SourceState::Failed;
        metrics_.source_errors++;
        return Result<void>::failure(err);
    }

    connected_ = true;
    return Result<void>::success();
}

Result<void> MockProviderAdapter::disconnect() {
    connected_ = false;
    return Result<void>::success();
}

Result<void> MockProviderAdapter::attempt_reconnect() {
    connected_ = false;
    for (std::uint32_t attempt = 1; attempt <= config_.provider.max_reconnect_attempts; ++attempt) {
        metrics_.reconnection_attempts++;
        if (failure_mode_ == MockFailureMode::DisconnectThenReconnect && remaining_failures_ > 0) {
            --remaining_failures_;
            if (remaining_failures_ == 0) {
                failure_mode_ = MockFailureMode::None;
                connected_ = true;
                return Result<void>::success();
            }
        }
    }
    auto err = make_provider_error(
        "PROVIDER_RECONNECT_EXHAUSTED", ErrorCategory::Network,
        ErrorSeverity::FatalSource, config_.source_id,
        capabilities_.provider_name, batch_counter_,
        "Exceeded maximum reconnection attempts (" +
            std::to_string(config_.provider.max_reconnect_attempts) + ")");
    last_error_ = err;
    state_ = SourceState::Failed;
    metrics_.source_errors++;
    return Result<void>::failure(err);
}

Result<ReadBatchResult> MockProviderAdapter::read_batch(std::size_t batch_size) {
    if (state_ == SourceState::Uninitialized || state_ == SourceState::Failed || state_ == SourceState::Closed) {
        return Result<ReadBatchResult>::failure(make_provider_error(
            "PROVIDER_INVALID_STATE", ErrorCategory::Internal,
            ErrorSeverity::FatalSource, config_.source_id,
            capabilities_.provider_name, std::nullopt,
            "Cannot read from provider in state: " + to_string(state_)));
    }

    const auto t0 = std::chrono::steady_clock::now();
    state_ = SourceState::Active;
    metrics_.provider_request_count++;

    if (failure_mode_ == MockFailureMode::RateLimit && remaining_failures_ > 0) {
        --remaining_failures_;
        metrics_.provider_rate_limit_events++;
        metrics_.source_errors++;
        auto err = make_provider_error(
            "PROVIDER_RATE_LIMITED", ErrorCategory::Provider,
            ErrorSeverity::TemporaryProvider, config_.source_id,
            capabilities_.provider_name, batch_counter_,
            "Provider API rate limit exceeded (429)");
        last_error_ = err;
        return Result<ReadBatchResult>::failure(err);
    }

    if ((failure_mode_ == MockFailureMode::DisconnectThenReconnect ||
         failure_mode_ == MockFailureMode::PermanentDisconnect) &&
        remaining_failures_ > 0) {
        auto rec_res = attempt_reconnect();
        if (!rec_res.ok()) {
            return Result<ReadBatchResult>::failure(rec_res.error());
        }
    }

    ReadBatchResult batch;
    batch.batch_index = batch_counter_++;

    if (failure_mode_ == MockFailureMode::MalformedResponse && remaining_failures_ > 0) {
        --remaining_failures_;
        auto err = make_provider_error(
            "PROVIDER_MALFORMED_RESPONSE", ErrorCategory::Parsing,
            ErrorSeverity::RecoverableRecord, config_.source_id,
            capabilities_.provider_name, batch.batch_index,
            "Malformed JSON payload received from provider");
        metrics_.malformed_records++;
        metrics_.source_errors++;
        last_error_ = err;
        if (config_.error_policy == ErrorHandlingPolicy::FailFast) {
            state_ = SourceState::Failed;
            return Result<ReadBatchResult>::failure(err);
        }
        batch.rejected_records.push_back(RejectedRecord{next_sequence_++, "{corrupt_json", std::move(err)});
    }

    const std::string& inst = capabilities_.supported_instruments.empty()
        ? std::string{"MOCK"}
        : capabilities_.supported_instruments.front();

    batch.records.reserve(batch_size);
    while (batch.records.size() < batch_size && events_emitted_ < total_events_ && !stop_requested_) {
        RawMarketRecord rec;
        rec.source_id = config_.source_id;
        rec.source_instrument_id = inst;
        rec.raw_event_type = (events_emitted_ % 4 == 0) ? "TRADE" : "DEPTH_UPDATE";
        rec.raw_side = (events_emitted_ % 2 == 0) ? "BUY" : "SELL";
        rec.raw_price = "100.05";
        rec.raw_quantity = "50";
        rec.source_timestamp = 1700000000000000000LL + static_cast<std::int64_t>(events_emitted_ * 1000000ULL);
        rec.source_timestamp_precision = capabilities_.timestamp_precision;
        rec.receive_timestamp = now_epoch_ns();
        rec.source_sequence = next_sequence_++;
        rec.source_metadata = "provider=" + capabilities_.provider_name;

        batch.records.push_back(std::move(rec));
        ++events_emitted_;
    }

    if (events_emitted_ >= total_events_ || stop_requested_) {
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

bool MockProviderAdapter::has_more() const noexcept {
    return !stop_requested_ &&
           events_emitted_ < total_events_ &&
           (state_ == SourceState::Initialized || state_ == SourceState::Active);
}

SourceStatus MockProviderAdapter::status() const {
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

SourceMetrics MockProviderAdapter::metrics() const {
    auto m = metrics_;
    m.completion_status = state_;
    return m;
}

Result<void> MockProviderAdapter::close() {
    (void)disconnect();
    if (state_ != SourceState::Failed) {
        state_ = SourceState::Closed;
    }
    return Result<void>::success();
}

} // namespace lob::ingestion::sources
