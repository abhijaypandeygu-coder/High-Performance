#include "ingestion/sources/synthetic/synthetic_source.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <fmt/format.h>

namespace lob::ingestion::sources {

namespace {

std::int64_t now_epoch_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

} // namespace

SyntheticScenario parse_synthetic_scenario(const std::string& name) {
    if (name == "high_volume") return SyntheticScenario::HighVolume;
    if (name == "low_liquidity") return SyntheticScenario::LowLiquidity;
    if (name == "high_volatility") return SyntheticScenario::HighVolatility;
    if (name == "sudden_price_movement") return SyntheticScenario::SuddenPriceMovement;
    if (name == "spread_widening") return SyntheticScenario::SpreadWidening;
    if (name == "liquidity_depletion") return SyntheticScenario::LiquidityDepletion;
    if (name == "cancellation_burst") return SyntheticScenario::CancellationBurst;
    if (name == "aggressive_market_orders") return SyntheticScenario::AggressiveMarketOrders;
    return SyntheticScenario::Normal;
}

Result<void> SyntheticSource::initialize(const SourceConfig& config) {
    const auto t0 = std::chrono::steady_clock::now();

    auto valid = SourceConfigLoader::validate_source(config);
    if (!valid.ok()) {
        last_error_ = valid.error();
        state_ = SourceState::Failed;
        return valid;
    }

    config_ = config;
    scenario_ = parse_synthetic_scenario(config_.synthetic.scenario);
    rng_.seed(config_.synthetic.seed);

    events_generated_ = 0;
    batch_counter_ = 0;
    next_order_id_ = 1;
    current_mid_ticks_ = config_.synthetic.initial_price_ticks;
    current_spread_ticks_ = std::max<std::int64_t>(1, config_.synthetic.spread_ticks);
    current_sim_time_ns_ = 1700000000000000000LL;
    session_end_ns_ = current_sim_time_ns_ +
        static_cast<std::int64_t>(config_.synthetic.session_duration_sec * 1e9);

    active_orders_.clear();
    active_orders_.reserve(1024);
    stop_requested_ = false;
    last_error_.reset();

    metrics_ = SourceMetrics{};
    metrics_.source_id = config_.source_id;
    state_ = SourceState::Initialized;

    const auto t1 = std::chrono::steady_clock::now();
    metrics_.initialization_duration_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count();
    return Result<void>::success();
}

std::string SyntheticSource::format_price(std::int64_t price_ticks) const {
    const double px = static_cast<double>(price_ticks) * config_.synthetic.tick_size;
    return fmt::format("{:.6f}", px);
}

RawMarketRecord SyntheticSource::generate_next_event() {
    const double base_rate = std::max(1.0, config_.synthetic.arrival_rate_per_sec);
    double rate_mult = 1.0;
    double add_prob = 0.45;
    double cancel_prob = 0.25;
    double modify_prob = 0.15;
    double trade_prob = 0.10;
    double vol_ticks = std::max(1.0, config_.synthetic.volatility * static_cast<double>(current_mid_ticks_));

    switch (scenario_) {
        case SyntheticScenario::HighVolume:
            rate_mult = 10.0;
            break;
        case SyntheticScenario::LowLiquidity:
            rate_mult = 0.2;
            add_prob = 0.30;
            cancel_prob = 0.40;
            break;
        case SyntheticScenario::HighVolatility:
            vol_ticks *= 5.0;
            break;
        case SyntheticScenario::SuddenPriceMovement:
            if (events_generated_ > config_.synthetic.event_count / 3 &&
                events_generated_ < config_.synthetic.event_count / 2) {
                current_mid_ticks_ += 3;
            }
            break;
        case SyntheticScenario::SpreadWidening:
            current_spread_ticks_ = std::max<std::int64_t>(2, config_.synthetic.spread_ticks * 4);
            break;
        case SyntheticScenario::LiquidityDepletion:
            add_prob = 0.15;
            cancel_prob = 0.55;
            trade_prob = 0.20;
            modify_prob = 0.10;
            break;
        case SyntheticScenario::CancellationBurst:
            add_prob = 0.20;
            cancel_prob = 0.65;
            modify_prob = 0.05;
            trade_prob = 0.05;
            break;
        case SyntheticScenario::AggressiveMarketOrders:
            add_prob = 0.25;
            cancel_prob = 0.15;
            modify_prob = 0.10;
            trade_prob = 0.45;
            break;
        case SyntheticScenario::Normal:
            break;
    }

    const double mean_dt_ns = 1e9 / (base_rate * rate_mult);
    std::exponential_distribution<double> dt_dist(1.0 / std::max(1.0, mean_dt_ns));
    current_sim_time_ns_ += std::max<std::int64_t>(1, static_cast<std::int64_t>(dt_dist(rng_)));

    // Random walk mid price
    std::normal_distribution<double> walk_dist(0.0, vol_ticks * 0.25);
    std::int64_t delta = static_cast<std::int64_t>(std::llround(walk_dist(rng_)));
    current_mid_ticks_ = std::max<std::int64_t>(10, current_mid_ticks_ + delta);

    RawMarketRecord rec;
    rec.source_id = config_.source_id;
    rec.source_instrument_id = config_.synthetic.instrument;
    rec.source_timestamp = current_sim_time_ns_;
    rec.source_timestamp_precision = TimestampPrecision::Nanoseconds;
    rec.receive_timestamp = now_epoch_ns();
    rec.source_sequence = events_generated_ + 1;
    rec.source_metadata = "scenario=" + config_.synthetic.scenario;

    if (events_generated_ == 0) {
        rec.raw_event_type = "SNAPSHOT";
        rec.raw_side = "BUY";
        rec.raw_price = format_price(current_mid_ticks_ - current_spread_ticks_ / 2);
        rec.raw_quantity = std::to_string(config_.synthetic.lot_size * 10);
        rec.raw_order_id = "SYN_SNAP_0";
        ++events_generated_;
        return rec;
    }

    std::uniform_real_distribution<double> u01(0.0, 1.0);
    const double r = u01(rng_);
    const bool is_buy = u01(rng_) < config_.synthetic.buy_ratio;

    if (config_.synthetic.invalid_data_mode && (events_generated_ % 50 == 0)) {
        rec.raw_event_type = "INVALID_EVENT";
        rec.raw_side = "UNKNOWN";
        rec.raw_price = "-1.0";
        rec.raw_quantity = "0";
        ++events_generated_;
        return rec;
    }

    std::uniform_int_distribution<std::int64_t> lot_mult_dist(1, 10);
    std::uniform_int_distribution<std::int64_t> depth_offset_dist(0, 5);

    const std::int64_t half_spread = std::max<std::int64_t>(1, current_spread_ticks_ / 2);
    const std::int64_t best_bid = std::max<std::int64_t>(1, current_mid_ticks_ - half_spread);
    const std::int64_t best_ask = current_mid_ticks_ + half_spread;

    if (r < add_prob || active_orders_.empty()) {
        const std::int64_t px_ticks = is_buy
            ? std::max<std::int64_t>(1, best_bid - depth_offset_dist(rng_))
            : best_ask + depth_offset_dist(rng_);
        const std::int64_t qty = lot_mult_dist(rng_) * config_.synthetic.lot_size;
        const std::uint64_t oid = next_order_id_++;

        active_orders_.push_back(ActiveOrder{oid, is_buy, px_ticks, qty});
        rec.raw_event_type = "ADD";
        rec.raw_side = is_buy ? "BUY" : "SELL";
        rec.raw_price = format_price(px_ticks);
        rec.raw_quantity = std::to_string(qty);
        rec.raw_order_id = "SYN_" + std::to_string(oid);
    } else if (r < add_prob + cancel_prob) {
        std::uniform_int_distribution<std::size_t> idx_dist(0, active_orders_.size() - 1);
        const std::size_t idx = idx_dist(rng_);
        const ActiveOrder ord = active_orders_[idx];
        active_orders_[idx] = active_orders_.back();
        active_orders_.pop_back();

        rec.raw_event_type = "CANCEL";
        rec.raw_side = ord.is_buy ? "BUY" : "SELL";
        rec.raw_price = format_price(ord.price_ticks);
        rec.raw_quantity = std::to_string(ord.qty_lots);
        rec.raw_order_id = "SYN_" + std::to_string(ord.order_id);
    } else if (r < add_prob + cancel_prob + modify_prob) {
        std::uniform_int_distribution<std::size_t> idx_dist(0, active_orders_.size() - 1);
        const std::size_t idx = idx_dist(rng_);
        ActiveOrder& ord = active_orders_[idx];
        ord.qty_lots = lot_mult_dist(rng_) * config_.synthetic.lot_size;

        rec.raw_event_type = "MODIFY";
        rec.raw_side = ord.is_buy ? "BUY" : "SELL";
        rec.raw_price = format_price(ord.price_ticks);
        rec.raw_quantity = std::to_string(ord.qty_lots);
        rec.raw_order_id = "SYN_" + std::to_string(ord.order_id);
    } else if (r < add_prob + cancel_prob + modify_prob + trade_prob) {
        const std::int64_t px_ticks = is_buy ? best_ask : best_bid;
        const std::int64_t qty = lot_mult_dist(rng_) * config_.synthetic.lot_size;
        rec.raw_event_type = "TRADE";
        rec.raw_side = is_buy ? "BUY" : "SELL";
        rec.raw_price = format_price(px_ticks);
        rec.raw_quantity = std::to_string(qty);
    } else {
        const std::int64_t px_ticks = is_buy ? best_bid : best_ask;
        const std::int64_t qty = lot_mult_dist(rng_) * config_.synthetic.lot_size;
        rec.raw_event_type = "DEPTH_UPDATE";
        rec.raw_side = is_buy ? "BUY" : "SELL";
        rec.raw_price = format_price(px_ticks);
        rec.raw_quantity = std::to_string(qty);
    }

    ++events_generated_;
    return rec;
}

Result<ReadBatchResult> SyntheticSource::read_batch(std::size_t batch_size) {
    if (state_ == SourceState::Uninitialized || state_ == SourceState::Failed || state_ == SourceState::Closed) {
        return Result<ReadBatchResult>::failure(SourceError{
            "SYNTH_INVALID_STATE",
            ErrorCategory::Internal,
            ErrorSeverity::FatalSource,
            config_.source_id,
            "synthetic",
            std::nullopt,
            std::nullopt,
            "Cannot read batch in state: " + to_string(state_)
        });
    }

    const auto t0 = std::chrono::steady_clock::now();
    state_ = SourceState::Active;

    ReadBatchResult batch;
    batch.batch_index = batch_counter_++;
    batch.records.reserve(batch_size);

    while (batch.records.size() < batch_size &&
           events_generated_ < config_.synthetic.event_count &&
           !stop_requested_) {
        batch.records.push_back(generate_next_event());
    }

    if (events_generated_ >= config_.synthetic.event_count || stop_requested_) {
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

bool SyntheticSource::has_more() const noexcept {
    return !stop_requested_ &&
           events_generated_ < config_.synthetic.event_count &&
           (state_ == SourceState::Initialized || state_ == SourceState::Active);
}

SourceStatus SyntheticSource::status() const {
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

SourceMetrics SyntheticSource::metrics() const {
    auto m = metrics_;
    m.completion_status = state_;
    return m;
}

Result<void> SyntheticSource::close() {
    if (state_ != SourceState::Failed) {
        state_ = SourceState::Closed;
    }
    return Result<void>::success();
}

} // namespace lob::ingestion::sources
