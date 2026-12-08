#include <gtest/gtest.h>

#include "ingestion/sources/providers/mock_provider.hpp"

namespace {

using namespace lob::ingestion::sources;

SourceConfig make_provider_cfg(bool streaming = false) {
    SourceConfig cfg;
    cfg.source_id = "mock_prov";
    cfg.type = SourceType::ExternalProvider;
    cfg.instruments = {"RELIANCE"};
    cfg.provider.provider_name = "mock_l2";
    cfg.provider.streaming = streaming;
    cfg.provider.max_reconnect_attempts = 3;
    cfg.provider.timeout_ms = 1000;
    return cfg;
}

TEST(ProviderAdapterTest, InitializesAndExposesAccurateCapabilities) {
    MockProviderAdapter prov;
    prov.set_total_events(50);
    ASSERT_TRUE(prov.initialize(make_provider_cfg(false)).ok());

    const auto caps = prov.capabilities();
    EXPECT_TRUE(caps.supports_historical);
    EXPECT_TRUE(caps.supports_market_by_price);
    EXPECT_FALSE(caps.supports_order_by_order);

    auto b = prov.read_batch(50);
    ASSERT_TRUE(b.ok());
    EXPECT_EQ(b.value().records.size(), 50u);
    EXPECT_TRUE(b.value().end_of_stream);
}

TEST(ProviderAdapterTest, HandlesAuthExpiredTokenNetworkAndTimeoutFailures) {
    {
        MockProviderAdapter p;
        p.set_failure_mode(MockFailureMode::AuthFailure);
        auto r = p.initialize(make_provider_cfg());
        EXPECT_FALSE(r.ok());
        EXPECT_EQ(r.error().category, ErrorCategory::Authentication);
    }
    {
        MockProviderAdapter p;
        p.set_failure_mode(MockFailureMode::ExpiredToken);
        auto r = p.initialize(make_provider_cfg());
        EXPECT_FALSE(r.ok());
        EXPECT_EQ(r.error().code, "PROVIDER_TOKEN_EXPIRED");
    }
    {
        MockProviderAdapter p;
        p.set_failure_mode(MockFailureMode::NetworkFailure);
        auto r = p.initialize(make_provider_cfg());
        EXPECT_FALSE(r.ok());
        EXPECT_EQ(r.error().category, ErrorCategory::Network);
    }
    {
        MockProviderAdapter p;
        p.set_failure_mode(MockFailureMode::Timeout);
        auto r = p.initialize(make_provider_cfg());
        EXPECT_FALSE(r.ok());
        EXPECT_EQ(r.error().code, "PROVIDER_TIMEOUT");
    }
}

TEST(ProviderAdapterTest, HandlesRateLimitMalformedResponseAndReconnection) {
    MockProviderAdapter p;
    p.set_total_events(10);
    ASSERT_TRUE(p.initialize(make_provider_cfg(true)).ok());

    p.set_failure_mode(MockFailureMode::RateLimit, 1);
    auto rl = p.read_batch(5);
    EXPECT_FALSE(rl.ok());
    EXPECT_EQ(rl.error().code, "PROVIDER_RATE_LIMITED");
    EXPECT_TRUE(rl.error().recoverable());
    EXPECT_EQ(p.metrics().provider_rate_limit_events, 1u);

    p.set_failure_mode(MockFailureMode::DisconnectThenReconnect, 2);
    auto rec = p.read_batch(5);
    ASSERT_TRUE(rec.ok());
    EXPECT_EQ(rec.value().records.size(), 5u);
    EXPECT_EQ(p.metrics().reconnection_attempts, 2u);

    p.set_failure_mode(MockFailureMode::MalformedResponse, 1);
    auto mal = p.read_batch(5);
    ASSERT_TRUE(mal.ok());
    EXPECT_EQ(mal.value().rejected_records.size(), 1u);
    EXPECT_EQ(mal.value().records.size(), 5u);
}

} // namespace
