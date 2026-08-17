#pragma once

#include <optional>
#include <string>
#include <string_view>

#include "event_engine/event.hpp"

namespace event_engine {

struct ParseResult {
    std::optional<Event> event;
    std::string error;

    [[nodiscard]] bool ok() const noexcept { return event.has_value(); }
};

class EventParser {
public:
    static constexpr std::size_t max_id_length = 128;
    static constexpr std::size_t max_type_length = 64;

    [[nodiscard]] static ParseResult parse(std::string_view input);
};

}  // namespace event_engine
