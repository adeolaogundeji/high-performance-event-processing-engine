#pragma once

#include <optional>
#include <string>

#include "event_engine/event.hpp"

namespace event_engine {

struct ProcessingResult {
    double value{0.0};
};

class IEventProcessor {
public:
    virtual ~IEventProcessor() = default;

    // Called before admission. Implementations must be safe for concurrent calls.
    [[nodiscard]] virtual std::optional<std::string> validate(const Event& event) const = 0;

    // Called by worker threads. Implementations must be safe for concurrent calls.
    [[nodiscard]] virtual ProcessingResult process(const Event& event) = 0;
};

class SumProcessor final : public IEventProcessor {
public:
    [[nodiscard]] std::optional<std::string> validate(const Event& event) const override;
    [[nodiscard]] ProcessingResult process(const Event& event) override;
};

}  // namespace event_engine
