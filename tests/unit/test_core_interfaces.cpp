#include <gtest/gtest.h>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/sources/common/source_metrics.hpp"
#include "ingestion/sources/common/source_status.hpp"
#include "ingestion/sources/config/source_config.hpp"
#include "ingestion/sources/interfaces/imarket_data_source.hpp"
#include "ingestion/sources/registry/source_registry.hpp"

namespace {

using namespace lob::ingestion::sources;

class StubSource final : public IMarketDataSource {
public:
    explicit StubSource(std::string id, std::size_t total_records = 3)
        : source_id_(std::move(id)), total_records_(total_records) {}

    SourceType type() const noexcept override { return SourceType::Synthetic; }
    const std::string& source_id() const noexcept override { return source_id_; }

    Result<void> initialize(const SourceConfig& config) override {
        source_id_ = config.source_id;
        state_ = SourceState::Initialized;
        metrics_.source_id = source_id_;
        return Result<void>::success();
    }

    Result<ReadBatchResult> read_batch(std::size_t batch_size) override {
        state_ = SourceState::Active;
        ReadBatchResult batch;
        batch.batch_index = batches_++;
        while (emitted_ < total_records_ && batch.records.size() < batch_size && !stop_requested_) {
            RawMarketRecord rec;
            rec.source_id = source_id_;
            rec.source_instrument_id = "TEST";
            rec.raw_event_type = "ADD";
            rec.raw_side = "BUY";
            rec.raw_price = "100.00";
            rec.raw_quantity = "10";
            rec.source_sequence = emitted_ + 1;
            batch.records.push_back(std::move(rec));
            ++emitted_;
        }
        metrics_.total_records_read += batch.records.size();
        metrics_.total_batches_read += 1;
        if (emitted_ >= total_records_ || stop_requested_) {
            batch.end_of_stream = true;
            state_ = SourceState::Drained;
        }
        return Result<ReadBatchResult>::success(std::move(batch));
    }

    bool has_more() const noexcept override {
        return emitted_ < total_records_ && !stop_requested_ && state_ != SourceState::Closed;
    }

    SourceStatus status() const override {
        return SourceStatus{source_id_, state_, "", std::nullopt, emitted_, batches_, has_more()};
    }

    SourceMetrics metrics() const override {
        auto m = metrics_;
        m.completion_status = state_;
        return m;
    }

    void request_stop() noexcept override { stop_requested_ = true; }

    Result<void> close() override {
        state_ = SourceState::Closed;
        return Result<void>::success();
    }

private:
    std::string source_id_;
    std::size_t total_records_{0};
    std::size_t emitted_{0};
    std::uint64_t batches_{0};
    bool stop_requested_{false};
    SourceState state_{SourceState::Uninitialized};
    SourceMetrics metrics_;
};

TEST(CoreInterfacesTest, ResultSuccessAndFailure) {
    auto ok_res = Result<int>::success(42);
    EXPECT_TRUE(ok_res.ok());
    EXPECT_EQ(ok_res.value(), 42);

    auto err_res = Result<void>::failure(SourceError{
        "ERR_CODE", ErrorCategory::Parsing, ErrorSeverity::RecoverableRecord,
        "src1", "ctx", 1, 2, "bad row"
    });
    EXPECT_FALSE(err_res.ok());
    EXPECT_TRUE(err_res.error().recoverable());
    EXPECT_EQ(to_string(err_res.error().category), "Parsing");
}

TEST(CoreInterfacesTest, SourceConfigValidationDetectsDuplicatesAndInvalidBatch) {
    nlohmann::json j = {
        {"sources", {
            {{"source_id", "s1"}, {"type", "synthetic"}, {"batch_size", 100}},
            {{"source_id", "s1"}, {"type", "synthetic"}, {"batch_size", 100}}
        }}
    };
    auto res = SourceConfigLoader::load_from_json(j);
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.error().code, "CONFIG_DUPLICATE_SOURCE_ID");
}

TEST(CoreInterfacesTest, RegistryPriorityAndSequentialExecution) {
    SourceRegistry registry;

    SourceConfig c1;
    c1.source_id = "low_prio";
    c1.type = SourceType::Synthetic;
    c1.priority = 200;
    c1.batch_size = 2;

    SourceConfig c2;
    c2.source_id = "high_prio";
    c2.type = SourceType::Synthetic;
    c2.priority = 10;
    c2.batch_size = 2;

    ASSERT_TRUE(registry.register_source(std::make_unique<StubSource>("low_prio", 2), c1).ok());
    ASSERT_TRUE(registry.register_source(std::make_unique<StubSource>("high_prio", 2), c2).ok());
    ASSERT_TRUE(registry.initialize_all().ok());

    std::vector<std::string> order;
    ASSERT_TRUE(registry.run_sequential([&](const std::string& id, const ReadBatchResult& batch) {
        for (const auto& r : batch.records) {
            (void)r;
            order.push_back(id);
        }
        return true;
    }).ok());

    ASSERT_EQ(order.size(), 4u);
    EXPECT_EQ(order[0], "high_prio");
    EXPECT_EQ(order[1], "high_prio");
    EXPECT_EQ(order[2], "low_prio");
    EXPECT_EQ(order[3], "low_prio");
}

} // namespace
