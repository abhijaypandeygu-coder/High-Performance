#pragma once

#include <cstdint>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "ingestion/sources/config/source_config.hpp"
#include "ingestion/sources/interfaces/imarket_data_source.hpp"

namespace lob::ingestion::sources {

enum class SyntheticScenario {
    Normal,
    HighVolume,
    LowLiquidity,
    HighVolatility,
    SuddenPriceMovement,
    SpreadWidening,
    LiquidityDepletion,
    CancellationBurst,
    AggressiveMarketOrders
};

SyntheticScenario parse_synthetic_scenario(const std::string& name);

class SyntheticSource final : public IMarketDataSource {
public:
    SyntheticSource() = default;
    ~SyntheticSource() override = default;

    [[nodiscard]] SourceType type() const noexcept override { return SourceType::Synthetic; }
    [[nodiscard]] const std::string& source_id() const noexcept override { return config_.source_id; }

    Result<void> initialize(const SourceConfig& config) override;
    Result<ReadBatchResult> read_batch(std::size_t batch_size) override;

    [[nodiscard]] bool has_more() const noexcept override;
    [[nodiscard]] SourceStatus status() const override;
    [[nodiscard]] SourceMetrics metrics() const override;

    void request_stop() noexcept override { stop_requested_ = true; }
    Result<void> close() override;

private:
    struct ActiveOrder {
        std::uint64_t order_id{0};
        bool is_buy{true};
        std::int64_t price_ticks{0};
        std::int64_t qty_lots{1};
    };

    RawMarketRecord generate_next_event();
    std::string format_price(std::int64_t price_ticks) const;

    SourceConfig config_;
    SyntheticScenario scenario_{SyntheticScenario::Normal};
    std::mt19937_64 rng_;

    std::uint64_t events_generated_{0};
    std::uint64_t batch_counter_{0};
    std::uint64_t next_order_id_{1};
    std::int64_t current_mid_ticks_{10000};
    std::int64_t current_spread_ticks_{2};
    std::int64_t current_sim_time_ns_{1700000000000000000LL};
    std::int64_t session_end_ns_{0};

    std::vector<ActiveOrder> active_orders_;
    SourceState state_{SourceState::Uninitialized};
    std::optional<SourceError> last_error_;
    SourceMetrics metrics_;
    bool stop_requested_{false};
};

} // namespace lob::ingestion::sources
