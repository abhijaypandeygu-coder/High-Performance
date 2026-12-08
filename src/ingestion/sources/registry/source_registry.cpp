#include "ingestion/sources/registry/source_registry.hpp"

#include <algorithm>

namespace lob::ingestion::sources {

SourceRegistry::~SourceRegistry() {
    (void)close_all();
}

void SourceRegistry::register_factory(SourceType type, SourceFactory factory) {
    factories_[type] = std::move(factory);
}

Result<void> SourceRegistry::register_source(std::unique_ptr<IMarketDataSource> source, SourceConfig config) {
    if (!source) {
        return Result<void>::failure(SourceError{
            "REGISTRY_NULL_SOURCE",
            ErrorCategory::Configuration,
            ErrorSeverity::ConfigurationIntervention,
            config.source_id,
            "register_source",
            std::nullopt,
            std::nullopt,
            "Cannot register a null source pointer"
        });
    }

    auto validation = SourceConfigLoader::validate_source(config);
    if (!validation.ok()) {
        return validation;
    }

    if (index_by_id_.contains(config.source_id)) {
        return Result<void>::failure(SourceError{
            "REGISTRY_DUPLICATE_SOURCE",
            ErrorCategory::Configuration,
            ErrorSeverity::ConfigurationIntervention,
            config.source_id,
            "register_source",
            std::nullopt,
            std::nullopt,
            "Source already registered: " + config.source_id
        });
    }

    const std::size_t idx = sources_.size();
    index_by_id_[config.source_id] = idx;
    sources_.push_back(RegisteredSource{
        std::move(config),
        std::move(source),
        idx
    });
    return Result<void>::success();
}

Result<void> SourceRegistry::register_from_config(const MultiSourceConfig& multi_config) {
    auto validation = SourceConfigLoader::validate_multi_source(multi_config);
    if (!validation.ok()) {
        return validation;
    }

    for (const auto& cfg : multi_config.sources) {
        if (!cfg.enabled) {
            continue;
        }
        auto it = factories_.find(cfg.type);
        if (it == factories_.end()) {
            return Result<void>::failure(SourceError{
                "REGISTRY_MISSING_FACTORY",
                ErrorCategory::Configuration,
                ErrorSeverity::ConfigurationIntervention,
                cfg.source_id,
                to_string(cfg.type),
                std::nullopt,
                std::nullopt,
                "No factory registered for source type: " + to_string(cfg.type)
            });
        }
        auto instance = it->second(cfg);
        auto reg_res = register_source(std::move(instance), cfg);
        if (!reg_res.ok()) {
            return reg_res;
        }
    }
    return Result<void>::success();
}

Result<void> SourceRegistry::initialize_all() {
    std::vector<std::size_t> order(sources_.size());
    for (std::size_t i = 0; i < sources_.size(); ++i) {
        order[i] = i;
    }
    std::stable_sort(order.begin(), order.end(), [this](std::size_t a, std::size_t b) {
        if (sources_[a].config.priority != sources_[b].config.priority) {
            return sources_[a].config.priority < sources_[b].config.priority;
        }
        return sources_[a].registration_order < sources_[b].registration_order;
    });

    for (std::size_t idx : order) {
        auto& entry = sources_[idx];
        if (!entry.config.enabled) {
            continue;
        }
        auto res = entry.instance->initialize(entry.config);
        if (!res.ok()) {
            session_errors_.push_back(res.error());
            if (entry.config.error_policy == ErrorHandlingPolicy::FailFast) {
                return res;
            }
        }
    }
    return Result<void>::success();
}

Result<void> SourceRegistry::close_all() {
    for (auto& entry : sources_) {
        if (entry.instance) {
            auto res = entry.instance->close();
            if (!res.ok()) {
                session_errors_.push_back(res.error());
            }
        }
    }
    return Result<void>::success();
}

Result<void> SourceRegistry::run_sequential(const BatchConsumer& consumer) {
    std::vector<std::size_t> order(sources_.size());
    for (std::size_t i = 0; i < sources_.size(); ++i) {
        order[i] = i;
    }
    std::stable_sort(order.begin(), order.end(), [this](std::size_t a, std::size_t b) {
        if (sources_[a].config.priority != sources_[b].config.priority) {
            return sources_[a].config.priority < sources_[b].config.priority;
        }
        return sources_[a].registration_order < sources_[b].registration_order;
    });

    for (std::size_t idx : order) {
        auto& entry = sources_[idx];
        if (!entry.config.enabled) {
            continue;
        }
        if (entry.instance->status().state == SourceState::Failed) {
            continue;
        }

        while (entry.instance->has_more()) {
            auto batch_res = entry.instance->read_batch(entry.config.batch_size);
            if (!batch_res.ok()) {
                session_errors_.push_back(batch_res.error());
                if (entry.config.error_policy == ErrorHandlingPolicy::FailFast) {
                    return Result<void>::failure(batch_res.error());
                }
                break;
            }
            if (!batch_res.value().records.empty() || !batch_res.value().rejected_records.empty()) {
                if (consumer && !consumer(entry.config.source_id, batch_res.value())) {
                    entry.instance->request_stop();
                    break;
                }
            }
            if (batch_res.value().end_of_stream) {
                break;
            }
        }
    }
    return Result<void>::success();
}

bool SourceRegistry::has_source(const std::string& source_id) const {
    return index_by_id_.contains(source_id);
}

std::vector<std::string> SourceRegistry::source_ids() const {
    std::vector<std::string> ids;
    ids.reserve(sources_.size());
    for (const auto& entry : sources_) {
        ids.push_back(entry.config.source_id);
    }
    return ids;
}

Result<SourceStatus> SourceRegistry::status(const std::string& source_id) const {
    auto it = index_by_id_.find(source_id);
    if (it == index_by_id_.end()) {
        return Result<SourceStatus>::failure(SourceError{
            "REGISTRY_UNKNOWN_SOURCE",
            ErrorCategory::Configuration,
            ErrorSeverity::ConfigurationIntervention,
            source_id,
            "status",
            std::nullopt,
            std::nullopt,
            "Unknown source_id: " + source_id
        });
    }
    return Result<SourceStatus>::success(sources_[it->second].instance->status());
}

Result<SourceMetrics> SourceRegistry::metrics(const std::string& source_id) const {
    auto it = index_by_id_.find(source_id);
    if (it == index_by_id_.end()) {
        return Result<SourceMetrics>::failure(SourceError{
            "REGISTRY_UNKNOWN_SOURCE",
            ErrorCategory::Configuration,
            ErrorSeverity::ConfigurationIntervention,
            source_id,
            "metrics",
            std::nullopt,
            std::nullopt,
            "Unknown source_id: " + source_id
        });
    }
    return Result<SourceMetrics>::success(sources_[it->second].instance->metrics());
}

std::vector<SourceMetrics> SourceRegistry::all_metrics() const {
    std::vector<SourceMetrics> result;
    result.reserve(sources_.size());
    for (const auto& entry : sources_) {
        result.push_back(entry.instance->metrics());
    }
    return result;
}

const std::vector<SourceError>& SourceRegistry::session_errors() const noexcept {
    return session_errors_;
}

} // namespace lob::ingestion::sources
