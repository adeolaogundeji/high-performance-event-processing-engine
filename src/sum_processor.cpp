#include "event_engine/processor.hpp"

#include <cmath>
#include <exception>
#include <optional>
#include <string>

namespace event_engine {

std::optional<std::string> SumProcessor::validate(const Event& event) const {
    if (!event.payload.contains("value") || !event.payload["value"].is_number()) {
        return "payload.value must be a finite number";
    }

    try {
        if (!std::isfinite(event.payload["value"].get<double>())) {
            return "payload.value must be a finite number";
        }
    } catch (const std::exception&) {
        return "payload.value must be a finite number";
    }
    return std::nullopt;
}

ProcessingResult SumProcessor::process(const Event& event) {
    return {.value = event.payload["value"].get<double>()};
}

}  // namespace event_engine
