#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "ingestion/event_normalization/normalized_event.hpp"
#include "replay/dispatch/event_dispatch_config.hpp"
#include "replay/dispatch/event_dispatch_interfaces.hpp"
#include "replay/dispatch/event_handler_registry.hpp"
#include "replay/dispatch/event_router.hpp"

namespace lob::replay::dispatch {
namespace {

using lob::ingestion::event_normalization::AddOrderEvent;
using lob::ingestion::event_normalization::CancelOrderEvent;
using lob::ingestion::event_normalization::CanonicalEventType;
using lob::ingestion::event_normalization::DepthSnapshotEvent;
using lob::ingestion::event_normalization::ModifyOrderEvent;
using lob::ingestion::event_normalization::NormalizedMarketEvent;
using lob::ingestion::event_normalization::TradeEvent;

class DummyHandler final : public IEventHandler {
public:
    DummyHandler(std::string id, std::string name)
        : id_(std::move(id)), name_(std::move(name)) {}

    [[nodiscard]] std::string handler_id() const override { return id_; }
    [[nodiscard]] std::string handler_name() const override { return name_; }

    [[nodiscard]] HandlerResult handle_event(
        const NormalizedMarketEvent& /*event*/,
        const EventContext& /*context*/) override {
        return HandlerResult::success();
    }

private:
    std::string id_;
    std::string name_;
};

NormalizedMarketEvent make_event(CanonicalEventType type) {
    NormalizedMarketEvent ev;
    ev.event_id = "evt-1";
    ev.instrument_id = "INST-1";
    ev.event_type = type;
    switch (type) {
        case CanonicalEventType::AddOrder:
            ev.payload = AddOrderEvent{};
            break;
        case CanonicalEventType::CancelOrder:
            ev.payload = CancelOrderEvent{};
            break;
        case CanonicalEventType::ModifyOrder:
            ev.payload = ModifyOrderEvent{};
            break;
        case CanonicalEventType::Trade:
            ev.payload = TradeEvent{};
            break;
        case CanonicalEventType::DepthSnapshot:
            ev.payload = DepthSnapshotEvent{};
            break;
        case CanonicalEventType::Unknown:
            ev.payload = AddOrderEvent{};
            break;
    }
    return ev;
}

TEST(EventDispatchConfigTest, DefaultConfigIsValidAndRoundTripsJson) {
    EventDispatchConfig cfg;
    EXPECT_TRUE(cfg.validate().ok());

    const std::string json_str = cfg.to_json();
    const auto loaded = EventDispatchConfig::load_from_json_string(json_str);
    ASSERT_TRUE(loaded.ok());
    EXPECT_EQ(loaded.value().error_policy, cfg.error_policy);
    EXPECT_EQ(loaded.value().back_pressure_policy, cfg.back_pressure_policy);
    EXPECT_EQ(loaded.value().execution_mode, cfg.execution_mode);
    EXPECT_EQ(loaded.value().high_watermark_queue_depth, cfg.high_watermark_queue_depth);
    EXPECT_EQ(loaded.value().low_watermark_queue_depth, cfg.low_watermark_queue_depth);
    EXPECT_EQ(loaded.value().max_handler_execution_ns, cfg.max_handler_execution_ns);
    EXPECT_EQ(loaded.value().allow_unhandled_events, cfg.allow_unhandled_events);
    EXPECT_EQ(loaded.value().enable_validation, cfg.enable_validation);
    EXPECT_EQ(loaded.value().quarantine_directory, cfg.quarantine_directory);
    EXPECT_EQ(loaded.value().run_id, cfg.run_id);
    EXPECT_EQ(loaded.value().fail_on_duplicate_handler_id, cfg.fail_on_duplicate_handler_id);
}

TEST(EventDispatchConfigTest, LoadsFromFileAndRejectsMissingFile) {
    const auto temp_path = std::filesystem::temp_directory_path() / "test_event_dispatch_config.json";
    {
        std::ofstream ofs(temp_path);
        ofs << R"({
            "error_policy": "FailFast",
            "back_pressure_policy": "SlowDown",
            "high_watermark_queue_depth": 500,
            "low_watermark_queue_depth": 100,
            "max_handler_execution_ns": 10000000,
            "allow_unhandled_events": false,
            "enable_validation": true,
            "quarantine_directory": "tmp/q",
            "run_id": "run-42",
            "fail_on_duplicate_handler_id": false
        })";
    }

    const auto loaded = EventDispatchConfig::load_from_json(temp_path.string());
    ASSERT_TRUE(loaded.ok());
    EXPECT_EQ(loaded.value().error_policy, ErrorPolicy::FailFast);
    EXPECT_EQ(loaded.value().back_pressure_policy, BackPressurePolicy::SlowDown);
    EXPECT_EQ(loaded.value().high_watermark_queue_depth, 500U);
    EXPECT_EQ(loaded.value().low_watermark_queue_depth, 100U);
    EXPECT_FALSE(loaded.value().allow_unhandled_events);
    EXPECT_EQ(loaded.value().run_id, "run-42");
    EXPECT_FALSE(loaded.value().fail_on_duplicate_handler_id);

    std::filesystem::remove(temp_path);

    const auto missing = EventDispatchConfig::load_from_json((temp_path.string() + ".missing"));
    EXPECT_FALSE(missing.ok());
}

TEST(EventDispatchConfigTest, ValidationRejectsInvalidParameters) {
    EventDispatchConfig bad_watermarks;
    bad_watermarks.high_watermark_queue_depth = 100;
    bad_watermarks.low_watermark_queue_depth = 100;
    EXPECT_FALSE(bad_watermarks.validate().ok());

    EventDispatchConfig bad_quarantine;
    bad_quarantine.error_policy = ErrorPolicy::QuarantineAndContinue;
    bad_quarantine.quarantine_directory.clear();
    EXPECT_FALSE(bad_quarantine.validate().ok());

    EventDispatchConfig bad_run_id;
    bad_run_id.run_id.clear();
    EXPECT_FALSE(bad_run_id.validate().ok());

    EXPECT_FALSE(EventDispatchConfig::load_from_json_string("{invalid json").ok());
    EXPECT_FALSE(EventDispatchConfig::load_from_json_string(R"({"error_policy":"Bogus"})").ok());
}

TEST(EventHandlerRegistryTest, DeterministicOrderingByPriorityAndHandlerId) {
    EventHandlerRegistry registry(true);

    auto register_one = [&](const std::string& id, std::int32_t priority) {
        HandlerRegistration reg;
        reg.handler_id = id;
        reg.handler_name = "Name_" + id;
        reg.subscribed_types = {CanonicalEventType::AddOrder, CanonicalEventType::Trade};
        reg.priority = priority;
        reg.enabled = true;
        reg.handler = std::make_shared<DummyHandler>(id, reg.handler_name);
        ASSERT_TRUE(registry.register_handler(std::move(reg)).ok());
    };

    register_one("h_zeta", 10);
    register_one("h_alpha", 10);
    register_one("h_first", 1);
    register_one("h_beta", 10);
    register_one("h_last", 50);

    const auto& add_handlers = registry.handlers_for_type(CanonicalEventType::AddOrder);
    ASSERT_EQ(add_handlers.size(), 5U);
    EXPECT_EQ(add_handlers[0].handler_id, "h_first");
    EXPECT_EQ(add_handlers[1].handler_id, "h_alpha");
    EXPECT_EQ(add_handlers[2].handler_id, "h_beta");
    EXPECT_EQ(add_handlers[3].handler_id, "h_zeta");
    EXPECT_EQ(add_handlers[4].handler_id, "h_last");
}

TEST(EventHandlerRegistryTest, DuplicateRejectionEnableDisableAndUnregister) {
    EventHandlerRegistry strict_registry(true);

    HandlerRegistration reg;
    reg.handler_id = "h1";
    reg.handler_name = "Handler 1";
    reg.subscribed_types = {CanonicalEventType::Trade};
    reg.priority = 5;
    reg.handler = std::make_shared<DummyHandler>("h1", "Handler 1");

    ASSERT_TRUE(strict_registry.register_handler(reg).ok());
    const auto dup = strict_registry.register_handler(reg);
    EXPECT_FALSE(dup.ok());
    EXPECT_EQ(dup.error().code, "DUPLICATE_HANDLER_ID");

    ASSERT_TRUE(strict_registry.set_handler_enabled("h1", false).ok());
    EXPECT_TRUE(strict_registry.handlers_for_type(CanonicalEventType::Trade).empty());
    EXPECT_EQ(strict_registry.list_handlers().size(), 1U);

    ASSERT_TRUE(strict_registry.set_handler_enabled("h1", true).ok());
    EXPECT_EQ(strict_registry.handlers_for_type(CanonicalEventType::Trade).size(), 1U);

    ASSERT_TRUE(strict_registry.unregister_handler("h1").ok());
    EXPECT_FALSE(strict_registry.has_handler("h1"));
    EXPECT_EQ(strict_registry.size(), 0U);
    EXPECT_FALSE(strict_registry.unregister_handler("h1").ok());
}

TEST(EventRouterTest, RoutesTypedEventsAndTracksUnhandled) {
    EventHandlerRegistry registry(true);

    HandlerRegistration add_reg;
    add_reg.handler_id = "add_h";
    add_reg.subscribed_types = {CanonicalEventType::AddOrder};
    add_reg.priority = 1;
    add_reg.handler = std::make_shared<DummyHandler>("add_h", "Add Handler");
    ASSERT_TRUE(registry.register_handler(std::move(add_reg)).ok());

    EventRouter router(registry, true);

    const auto add_route = router.route(make_event(CanonicalEventType::AddOrder));
    EXPECT_TRUE(add_route.valid);
    EXPECT_FALSE(add_route.unhandled);
    ASSERT_EQ(add_route.handlers.size(), 1U);
    EXPECT_EQ(add_route.handlers[0].handler_id, "add_h");

    const auto trade_route = router.route(make_event(CanonicalEventType::Trade));
    EXPECT_TRUE(trade_route.valid);
    EXPECT_TRUE(trade_route.unhandled);
    EXPECT_TRUE(trade_route.handlers.empty());
    EXPECT_EQ(router.total_unhandled(), 1U);
    EXPECT_EQ(router.unhandled_counts().at(CanonicalEventType::Trade), 1U);
}

TEST(EventRouterTest, DetectsPayloadTypeMismatch) {
    EventHandlerRegistry registry(true);
    EventRouter router(registry, true);

    NormalizedMarketEvent mismatched;
    mismatched.event_id = "bad-1";
    mismatched.event_type = CanonicalEventType::Trade;
    mismatched.payload = AddOrderEvent{};

    EXPECT_FALSE(EventRouter::payload_matches_event_type(mismatched));

    const auto res = router.route(mismatched);
    EXPECT_FALSE(res.valid);
    EXPECT_EQ(res.error_code, "PAYLOAD_TYPE_MISMATCH");

    const auto unknown_res = router.route(make_event(CanonicalEventType::Unknown));
    EXPECT_FALSE(unknown_res.valid);
    EXPECT_EQ(unknown_res.error_code, "PAYLOAD_TYPE_MISMATCH");
}

} // namespace
} // namespace lob::replay::dispatch
