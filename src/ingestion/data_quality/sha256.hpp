#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace lob::ingestion::data_quality {

class Sha256 {
public:
    static std::string hash_string(std::string_view data);
    static std::string hash_file(const std::string& file_path, bool& ok_out);
};

} // namespace lob::ingestion::data_quality
