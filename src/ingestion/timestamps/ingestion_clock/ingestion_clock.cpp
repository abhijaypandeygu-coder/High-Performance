#include "ingestion/timestamps/ingestion_clock/ingestion_clock.hpp"

#include <chrono>

namespace lob::ingestion::timestamps {

std::int64_t IngestionClock::now_wall_ns() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

std::int64_t IngestionClock::now_monotonic_ns() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

IngestionCapture IngestionClock::capture(std::string component, std::string capture_point_id) {
    IngestionCapture cap;
    cap.wall_epoch_ns = now_wall_ns();
    cap.monotonic_ns = now_monotonic_ns();
    cap.capture_component = std::move(component);
    cap.capture_point_id = std::move(capture_point_id);
    return cap;
}

} // namespace lob::ingestion::timestamps
