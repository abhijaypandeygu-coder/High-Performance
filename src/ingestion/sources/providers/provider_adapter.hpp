#pragma once

#include <cstdint>
#include <cstdlib>
#include <string>
#include <vector>

#include "ingestion/sources/common/raw_market_record.hpp"
#include "ingestion/sources/common/source_error.hpp"
#include "ingestion/sources/interfaces/imarket_data_source.hpp"

namespace lob::ingestion::sources {

struct ProviderCapabilities {
    std::string provider_name;
    std::vector<std::string> supported_asset_classes;
    std::vector<std::string> supported_instruments;
    bool supports_historical{false};
    bool supports_streaming{false};
    bool supports_market_by_price{false};
    bool supports_order_by_order{false};
    std::vector<std::string> available_event_types;
    TimestampPrecision timestamp_precision{TimestampPrecision::Nanoseconds};
    std::uint32_t rate_limit_per_sec{10};
};

struct ProviderCredentials {
    std::string api_key;
    std::string api_secret;
    std::string access_token;

    static ProviderCredentials from_env(const std::string& key_env, const std::string& secret_env) {
        ProviderCredentials creds;
        if (!key_env.empty()) {
            if (const char* val = std::getenv(key_env.c_str())) {
                creds.api_key = val;
            }
        }
        if (!secret_env.empty()) {
            if (const char* val = std::getenv(secret_env.c_str())) {
                creds.api_secret = val;
            }
        }
        return creds;
    }

    [[nodiscard]] bool has_api_key() const noexcept { return !api_key.empty(); }
};

class IProviderAdapter : public IMarketDataSource {
public:
    ~IProviderAdapter() override = default;

    [[nodiscard]] SourceType type() const noexcept override { return SourceType::ExternalProvider; }

    [[nodiscard]] virtual ProviderCapabilities capabilities() const = 0;
    virtual Result<void> authenticate() = 0;
    virtual Result<void> connect() = 0;
    virtual Result<void> disconnect() = 0;
};

} // namespace lob::ingestion::sources
