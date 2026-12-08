#pragma once

#include <string>

#include <nlohmann/json.hpp>

namespace lob::ingestion::data_quality {

struct EnvironmentMetadata {
    std::string application_version{"0.1.0"};
    std::string cpp_standard{"C++20"};
    std::string compiler;
    std::string operating_system;
    std::string architecture{"x86_64"};
};

struct IngestionConfigurationManifest {
    std::string configuration_schema_version{"1.0"};
    std::string configuration_fingerprint;
    nlohmann::json effective_configuration;
    std::string instrument_metadata_version{"1.0"};
    EnvironmentMetadata environment;
};

class ConfigurationSnapshotManager {
public:
    static nlohmann::json redact_secrets(const nlohmann::json& j);
    static std::string compute_fingerprint(const nlohmann::json& j);
    static EnvironmentMetadata capture_environment(std::string app_version = "0.1.0");
    static IngestionConfigurationManifest create_snapshot(
        const nlohmann::json& raw_config,
        std::string instrument_metadata_version = "1.0",
        std::string app_version = "0.1.0");
};

} // namespace lob::ingestion::data_quality
