#pragma once

#include <cstdint>
#include <string>

namespace lob::ingestion::timestamps {

struct IngestionCapture {
    std::int64_t wall_epoch_ns{0};
    std::int64_t monotonic_ns{0};
    std::string capture_component;
    std::string capture_point_id;
    std::string clock_type{"system_clock_utc+steady_clock"};
};

class IngestionClock {
public:
    static IngestionCapture capture(std::string component = "M01.03",
                                    std::string capture_point_id = "ingestion_boundary");

    [[nodiscard]] static std::int64_t now_wall_ns() noexcept;
    [[nodiscard]] static std::int64_t now_monotonic_ns() noexcept;
};

} // namespace lob::ingestion::timestamps
