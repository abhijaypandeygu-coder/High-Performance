#include "ingestion/data_quality/configuration_manifest.hpp"

#include <algorithm>
#include <cctype>

#include "ingestion/data_quality/sha256.hpp"

namespace lob::ingestion::data_quality {

namespace {

bool is_secret_key(const std::string& key) {
    std::string lower = key;
    for (char& c : lower) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return lower.find("secret") != std::string::npos ||
           lower.find("password") != std::string::npos ||
           lower.find("token") != std::string::npos ||
           lower == "api_key" ||
           lower == "private_key";
}

} // namespace

nlohmann::json ConfigurationSnapshotManager::redact_secrets(const nlohmann::json& j) {
    if (j.is_object()) {
        nlohmann::json out = nlohmann::json::object();
        for (auto it = j.begin(); it != j.end(); ++it) {
            if (is_secret_key(it.key())) {
                out[it.key()] = "[REDACTED]";
            } else {
                out[it.key()] = redact_secrets(it.value());
            }
        }
        return out;
    }
    if (j.is_array()) {
        nlohmann::json out = nlohmann::json::array();
        for (const auto& item : j) {
            out.push_back(redact_secrets(item));
        }
        return out;
    }
    return j;
}

std::string ConfigurationSnapshotManager::compute_fingerprint(const nlohmann::json& j) {
    // nlohmann::json::dump() serializes object keys in deterministic sorted std::map order
    const nlohmann::json sanitized = redact_secrets(j);
    return Sha256::hash_string(sanitized.dump());
}

EnvironmentMetadata ConfigurationSnapshotManager::capture_environment(std::string app_version) {
    EnvironmentMetadata env;
    env.application_version = std::move(app_version);
#if defined(__GNUC__)
    env.compiler = "GCC " + std::to_string(__GNUC__) + "." + std::to_string(__GNUC_MINOR__);
#elif defined(_MSC_VER)
    env.compiler = "MSVC " + std::to_string(_MSC_VER);
#else
    env.compiler = "Unknown";
#endif
#if defined(_WIN32)
    env.operating_system = "Windows";
#elif defined(__linux__)
    env.operating_system = "Linux";
#else
    env.operating_system = "Unknown";
#endif
    return env;
}

IngestionConfigurationManifest ConfigurationSnapshotManager::create_snapshot(
    const nlohmann::json& raw_config,
    std::string instrument_metadata_version,
    std::string app_version) {
    IngestionConfigurationManifest manifest;
    manifest.effective_configuration = redact_secrets(raw_config);
    manifest.configuration_fingerprint = compute_fingerprint(manifest.effective_configuration);
    manifest.instrument_metadata_version = std::move(instrument_metadata_version);
    manifest.environment = capture_environment(std::move(app_version));
    return manifest;
}

} // namespace lob::ingestion::data_quality
