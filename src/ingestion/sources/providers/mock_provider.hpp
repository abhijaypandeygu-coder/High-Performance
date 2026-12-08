#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "ingestion/sources/config/source_config.hpp"
#include "ingestion/sources/providers/provider_adapter.hpp"

namespace lob::ingestion::sources {

enum class MockFailureMode {
    None,
    AuthFailure,
    ExpiredToken,
    NetworkFailure,
    Timeout,
    RateLimit,
    MalformedResponse,
    ProviderDowntime,
    DisconnectThenReconnect,
    PermanentDisconnect
};

class MockProviderAdapter final : public IProviderAdapter {
public:
    MockProviderAdapter() = default;
    ~MockProviderAdapter() override;

    void set_failure_mode(MockFailureMode mode, std::uint32_t fail_count = 1);
    void set_total_events(std::uint64_t total_events);
    void set_capabilities(ProviderCapabilities caps);

    [[nodiscard]] const std::string& source_id() const noexcept override { return config_.source_id; }

    Result<void> initialize(const SourceConfig& config) override;
    Result<void> authenticate() override;
    Result<void> connect() override;
    Result<void> disconnect() override;

    Result<ReadBatchResult> read_batch(std::size_t batch_size) override;
    [[nodiscard]] bool has_more() const noexcept override;
    [[nodiscard]] SourceStatus status() const override;
    [[nodiscard]] SourceMetrics metrics() const override;
    void request_stop() noexcept override { stop_requested_ = true; }
    Result<void> close() override;

    [[nodiscard]] ProviderCapabilities capabilities() const override;

private:
    Result<void> attempt_reconnect();

    SourceConfig config_;
    ProviderCapabilities capabilities_;
    ProviderCredentials credentials_;

    MockFailureMode failure_mode_{MockFailureMode::None};
    std::uint32_t remaining_failures_{0};
    std::uint64_t total_events_{100};
    std::uint64_t events_emitted_{0};
    std::uint64_t batch_counter_{0};
    std::uint64_t next_sequence_{1};

    bool authenticated_{false};
    bool connected_{false};
    bool stop_requested_{false};

    SourceState state_{SourceState::Uninitialized};
    std::optional<SourceError> last_error_;
    SourceMetrics metrics_;
};

} // namespace lob::ingestion::sources
