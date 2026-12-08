#pragma once

#include <cstdint>

namespace lob::order_book::core {

/// Integer price tick representation used as the canonical price key in M03.
/// External prices are converted to integer ticks upstream by M01.05.
using PriceTick = std::int64_t;

} // namespace lob::order_book::core
